// Portions adapted from @sanity-labs/pi-mcp-events (https://github.com/sanity-labs/pi-mcp-events),
// Copyright (c) Sanity.io, MIT License.

import {createHash} from 'node:crypto';
import {existsSync, readFileSync} from 'node:fs';
import {dirname, join, resolve} from 'node:path';
import {
  createTransport, EventsClient, EventsClientError, EventsClientErrorCode, EventsWire, readConfig, SessionState,
  WebhookReceiver, selectDeliveryMode, type EventsConfig, type Observation, type WatchOptions,
} from './core/index.js';
import {ConsumerError} from '@mcp-events/core';
import {resolveSessionStateDir} from './state-dir.js';
import {canonical, eventTime} from './canonical.js';
import {recordDelivery, rungDirForStateDir} from './delivery-log.js';
import type {z} from 'zod';
import {INBOX_LIMITS} from './delivery.js';
import {Delivery, type Clock, type DeliveryRoute} from './delivery.js';
import {failureDiagnostic, webhookDiagnostic} from '@mcp-events/core';
import type {WatchLifecycleMsg, WatchPhase, WatchStatus} from '@mcp-events/core';
import type {ClientModel, ObservationDescriptor, TransportRunner} from '@mcp-events/core';
import {WebhookHub} from './webhook-hub.js';

type Phase = 'active' | 'catching-up' | 'stopped' | 'expired';
type DeliveryKind = WatchOptions['mode'];
export type WatchDefinition = {
  id: string; server: string; name: string; arguments: Record<string, z.JSONType>; mode: DeliveryKind; phase: Phase;
  replaces?: string | undefined; configuredId?: string | undefined; maxEvents?: number | undefined; maxAgeMs?: number | undefined; ttlMs?: number | null | undefined; expiresAt?: number | undefined; warning?: string | undefined;
};
type Configured = WatchOptions & {id: string; server: string; arguments: Record<string, z.JSONType>};
type Failure = 'connection failed' | 'could not start' | 'unsupported schema' | 'failed';
type SessionWatch = {
  id: string; server: string; name: string; mode: DeliveryKind; options: Configured; definition?: WatchDefinition | undefined;
  accepting?: boolean | undefined; stopped?: boolean | undefined; warning?: string | undefined;
  runner?: TransportRunner | undefined; start: () => Promise<void>; starting?: Promise<void> | undefined;
  failure?: Failure | undefined; diagnostic?: string | undefined; sourceDiagnostic?: string | undefined; webhookDiagnostic?: string | undefined;
};
type Connection = {client: EventsClient; ready: Promise<void>; catalogFailed?: boolean};
type WatchView = ReturnType<WatchManager['view']>;
export type CreatedWatch = {existing?: true; watch: WatchView; continuity?: string};
export type WatchInput = {server: string; name: string; arguments: Record<string, z.JSONType>; mode?: DeliveryKind | undefined; expiresAt?: number | undefined; durationMs?: number | undefined};
export type ManagerServices = {
  readonly clock: Clock;
  readonly newId: () => string;
};
export type ManagerOptions = {
  configPath: string;
  sessionId?: string | undefined;
  stateRoot: string;
  route: DeliveryRoute;
  services: ManagerServices;
  log?: (text: string) => void;
};

/** The answer to a watch request: its value, or why it was refused. Faults that are not the caller's still throw. */
export type Outcome<T> = {readonly ok: true; readonly value: T} | {readonly ok: false; readonly error: string};
const accepted = <T>(value: T): Outcome<T> => ({ok: true, value});
const refused = (error: string): {readonly ok: false; readonly error: string} => ({ok: false, error});

/** Thrown from Watch callbacks: the events client treats a throw as a rejected delivery or failed checkpoint and keeps the cursor where it was. */
class WatchClosed extends Error {}

const hash = (value: string) => createHash('sha256').update(value).digest('hex');
const HISTORY_LIMIT = 512;
/** Bounded catch-up: at most this many pages, this long (mirrors the old client default backstop). */
const CATCH_UP_MAX_PAGES = 100;
const CATCH_UP_MAX_MS = 5000;

function definitionOf({replaces, configuredId, maxEvents, maxAgeMs, ttlMs, expiresAt, warning, ...required}: WatchDefinition): WatchDefinition {
  return {
    ...required,
    ...(replaces === undefined ? {} : {replaces}), ...(configuredId === undefined ? {} : {configuredId}),
    ...(maxEvents === undefined ? {} : {maxEvents}), ...(maxAgeMs === undefined ? {} : {maxAgeMs}), ...(ttlMs === undefined ? {} : {ttlMs}),
    ...(expiresAt === undefined ? {} : {expiresAt}), ...(warning === undefined ? {} : {warning}),
  };
}

/**
 * One Claude Code session's MCP Events watches: configured defaults, conversational
 * watches, their saved state, and the inbox that delivery drains.
 */
export class WatchManager {
  readonly delivery: Delivery;
  readonly state: SessionState;
  readonly statePath?: string;
  private readonly config: EventsConfig;
  private readonly clients = new Map<string, Connection>();
  readonly watches = new Map<string, SessionWatch>();
  private receiver?: WebhookReceiver | undefined;
  private hub?: WebhookHub | undefined;
  private stopping?: Promise<void> | undefined;
  closed = false;

  static exists(configPath: string) { return existsSync(configPath); }

  private initPromise?: Promise<void>;

  constructor(private readonly options: ManagerOptions) {
    this.config = readConfig(options.configPath);
    if (options.sessionId) {
      this.statePath = resolveSessionStateDir(this.config.stateDir, options.configPath, options.stateRoot);
    }
    this.state = new SessionState(this.statePath, {inbox: INBOX_LIMITS, onWarning: warning => this.delivery?.notice(`${warning.message} Event state: ${this.statePath}`)});
    const {clock} = options.services;
    this.delivery = new Delivery({state: this.state, route: options.route, clock,
      watch: {
        onClientStart: id => this.openWatch(id),
        onClientStop: id => this.stopClientWatch(id),
        onPersistPhase: (id, phase, status) => this.persistWatchPhase(id, phase, status),
        onDeliverObservation: observation => this.deliverObservation(observation),
        onCheckpointWrite: (watchId, cursor) => this.checkpointWrite(watchId, cursor),
        onNotifyStatus: (watchId, status) => this.notifyClientStatus(watchId, status),
      },
      onActivity: () => {
        void this.flushAllPending();
      },
    });
    this.receiver = this.webhookReceiver();
  }

  private async ensureInitialized(): Promise<void> {
    if (!this.initPromise) this.initPromise = this.state.initialize().then(() => {
      if (this.state.warning) this.delivery.notice(`${this.state.warning.message} Event state: ${this.statePath}`);
    });
    return this.initPromise;
  }

  private webhookReceiver(): WebhookReceiver | undefined {
    const settings = this.config.webhook;
    if (!settings) return undefined;
    const {keyFile, certFile, host, port, ...options} = settings;
    const base = dirname(this.options.configPath);
    const receiver = new WebhookReceiver({...options, host: '127.0.0.1', port: 0});
    const hub = new WebhookHub({
      host, port, maxBodyBytes: options.maxBodyBytes, ...(this.options.log === undefined ? {} : {log: this.options.log}),
      ...(keyFile && certFile ? {tls: {key: readFileSync(resolve(base, keyFile), 'utf8'), cert: readFileSync(resolve(base, certFile), 'utf8')}} : {}),
      registry: join(this.options.stateRoot, 'webhooks', hash(`${host}:${port}`).slice(0, 16)),
    });
    this.hub = hub;
    void receiver.start().then(() => {
      const address = receiver.address();
      if (address && typeof address === 'object') hub.start(address.port);
    }).catch(error => {
      if (!this.closed) this.report(`MCP Events webhook receiver could not start. ${failureDiagnostic(error)}`);
    });
    return receiver;
  }

  get persistence() { return this.state.mode; }

  private report(text: string) {
    this.options.log?.(text);
    this.delivery.notice(text);
  }

  private identity(watch: Configured) {
    return canonical([
      watch.id, watch.server, hash(canonical(this.config.servers[watch.server] ?? null)), watch.mode, watch.name, watch.arguments,
      watch.mode === 'webhook' ? this.config.webhook?.publicUrl : null,
    ]);
  }

  private connection(server: string): Outcome<Connection> {
    if (this.closed) return refused('The event session has closed.');
    const settings = Object.hasOwn(this.config.servers, server) ? this.config.servers[server] : undefined;
    if (!settings) return refused('Unknown configured event server. Discover servers first.');
    const existing = this.clients.get(server);
    if (existing) return accepted(existing);
    const receiver = this.receiver ?? this.webhookReceiver();
    this.receiver = receiver;
    const baseDirectory = dirname(this.options.configPath);
    const {randomSource, ...clientRest} = this.config.client;
    const client = new EventsClient(new EventsWire(() => createTransport(settings, baseDirectory)), {
      ...clientRest,
      // Only the channel route puts an event in front of the session.
      push: this.options.route.kind === 'channel',
      ...(receiver === undefined ? {} : {webhookReceiver: receiver}),
      ...(randomSource === undefined ? {} : {randomSource}),
    });
    const ready = client.connect().then(() => {
      void client.catalogUpdates?.closed.catch(() => {
        const connection = this.clients.get(server);
        if (this.closed || connection?.client !== client) return;
        connection.catalogFailed = true;
        this.report(`MCP Events catalog updates stopped for ${server}. Watch definitions may be outdated. Run /mcp-events reload to reconnect.`);
      });
    }).catch(async error => {
      if (this.clients.get(server)?.client === client) this.clients.delete(server);
      await client.close().catch(() => {});
      if (!this.closed) this.report(`MCP Events could not connect to ${server}. ${failureDiagnostic(error)}`);
      throw error;
    });
    const created = {client, ready};
    this.clients.set(server, created);
    return accepted(created);
  }

  private subscriptionKey(value: WatchOptions & {server: string}) { return canonical([value.server, value.name, value.arguments, value.mode]); }
  private isRunning(entry: SessionWatch) { return Boolean(entry.starting || (entry.runner && entry.runner.status !== 'stopped')); }
  private duplicate(value: WatchOptions & {server: string}) {
    return [...this.watches].find(([, entry]) => this.isRunning(entry) && this.subscriptionKey({...entry.options, server: entry.server}) === this.subscriptionKey(value));
  }
  private historyCapacity() { return HISTORY_LIMIT - [...this.watches.values()].filter(entry => !entry.definition).length; }
  private async retainKeys() {
    const keys = [...this.watches].map(([id, entry]) => this.identity({...entry.options, id, server: entry.server}));
    await this.state.retainCursors(keys);
    await this.state.retainWebhookIdentities(keys);
  }
  private async pruneHistory() {
    const retained = new Set(this.state.watches.map(watch => watch.id));
    let removed = false;
    for (const [id, entry] of this.watches) {
      if (entry.definition && !retained.has(entry.definition.id) && !this.isRunning(entry)) {
        this.watches.delete(id);
        removed = true;
      }
    }
    if (removed) await this.retainKeys();
  }
  private async save(entry: SessionWatch, override = false) {
    if (entry.definition) await this.state.saveWatch(definitionOf(entry.definition), override ? entry.definition.configuredId : undefined, this.historyCapacity());
    await this.pruneHistory();
  }
  private define(id: string, entry: SessionWatch) {
    const {name, arguments: args, mode, maxEvents, maxAgeMs, ttlMs} = entry.options;
    entry.definition ??= definitionOf({id, server: entry.server, name, arguments: args, mode, maxEvents, maxAgeMs, ttlMs, configuredId: id, phase: 'active'});
    return entry.definition;
  }
  private currentOverride(entry?: SessionWatch) {
    const id = entry?.definition?.configuredId;
    const overrides = this.state.configuredOverrides;
    return id !== undefined && Object.hasOwn(overrides, id) ? overrides[id] : undefined;
  }
  private async warn(entry: SessionWatch, text: string) {
    entry.warning = text;
    if (entry.definition) { entry.definition.warning = text; await this.save(entry); }
    this.report(text);
  }

  /**
   * Watch lifecycle supervision: the shared interpreter runs one
   * WatchLifecycleFold per watch id. The fold decides every transition
   * and retry; the methods below run the host effects (open/stop/persist).
   */
  private async supervisor() {
    return this.delivery.supervisor();
  }

  private async dispatchWatch(id: string, msg: WatchLifecycleMsg): Promise<void> {
    const interp = await this.supervisor();
    if (!interp) return;
    await interp.dispatchWatch(id, msg);
  }

  /** Arm the fold expiry timer when a watch with a deadline (re)starts. */
  private armExpiryFold(entry: SessionWatch, id: string): void {
    const atMs = entry.definition?.expiresAt;
    const nowMs = this.options.services.clock.now();
    if (atMs === undefined || entry.definition?.phase !== 'active') return;
    void (async () => {
      const interp = await this.supervisor();
      if (!interp) return;
      await interp.dispatchWatch(id, {type: 'expiry.armed', atMs, nowMs});
    })().catch(() => {});
  }

  /** Whether an open failure should retry with fold backoff (transient) or
   *  stop terminally (configuration the host must fix). */
  private isRetryableStartError(error: unknown): boolean {
    return !(error instanceof Error && error.message.startsWith('Unknown configured event server'))
      && !(error instanceof EventsClientError && (
        error.code === EventsClientErrorCode.UnsupportedEventSchema ||
        error.code === EventsClientErrorCode.InvalidOptions
      ));
  }

  /** Persist a fold phase transition onto the watch definition. Failed stays
   *  out of the definition (mirrors carry it); a restart resumes from active. */
  private async persistWatchPhase(id: string, phase: WatchPhase, _status: WatchStatus): Promise<void> {
    const entry = this.watches.get(id);
    if (!entry?.definition) return;
    if (phase !== 'failed' && entry.definition.phase !== phase) {
      entry.definition.phase = phase;
      await this.save(entry);
    }
  }

  /** Stop the live client for a fold client.stop command. */
  private readonly pendingRedelivery = new Map<string, Observation[]>();
  private readonly flushing = new Set<string>();

  /** Stop the live runner for a fold client.stop command. */
  private async stopClientWatch(id: string): Promise<void> {
    const entry = this.watches.get(id);
    if (!entry) return;
    const runner = entry.runner;
    entry.runner = undefined;
    this.pendingRedelivery.delete(id);
    const interp = await this.supervisor();
    if (interp) interp.detachTransport(id);
    if (runner) await runner.close().catch(() => {});
  }

  /** Deliver one fold-ordered observation (replaces the client.watch callback). */
  private async deliverObservation(obs: ObservationDescriptor): Promise<void> {
    const entry = this.watches.get(obs.watch);
    if (!entry?.definition) return;
    if (this.closed || !entry.accepting) return;
    const catchingUp = entry.definition.phase === 'catching-up';
    if (obs.kind === 'status') {
      const detail = (obs.detail ?? {}) as {status?: string; error?: unknown; deliveryStatus?: unknown};
      if (detail.status === 'source-error' || detail.status === 'webhook-delivery') {
        await this.deliverWithRetry(entry, catchingUp, {type: 'status', ...detail} as Observation);
      }
      return;
    }
    if (obs.kind === 'gap') {
      await this.deliverWithRetry(entry, catchingUp, {type: 'gap', cursor: obs.cursor ?? null});
      return;
    }
    await this.deliverWithRetry(entry, catchingUp, {
      type: 'event',
      event: {
        eventId: obs.eventId ?? '',
        name: obs.name ?? entry.name,
        timestamp: obs.timestampMs !== undefined ? new Date(obs.timestampMs).toISOString() : new Date().toISOString(),
        data: (obs.data ?? {}) as Record<string, z.JSONType>,
        cursor: obs.cursor ?? null,
      },
    });
  }

  /** Redeliver parked observations in order; keeps what still does not fit. */
  private async deliverWithRetry(entry: SessionWatch, catchingUp: boolean, observation: Observation): Promise<void> {
    const pending = this.pendingRedelivery.get(entry.id);
    if (pending !== undefined && pending.length > 0) {
      pending.push(observation);
      await this.flushPending(entry, catchingUp);
      return;
    }
    try {
      await this.acceptFor(entry, catchingUp)(observation);
    } catch (error) {
      if (error instanceof ConsumerError && error.retryable && !this.closed && entry.accepting) {
        const queue = this.pendingRedelivery.get(entry.id) ?? [];
        queue.push(observation);
        this.pendingRedelivery.set(entry.id, queue);
        await this.flushPending(entry, catchingUp);
        return;
      }
      throw error;
    }
  }

  private async flushPending(entry: SessionWatch, catchingUp?: boolean): Promise<void> {
    if (this.flushing.has(entry.id)) return;
    this.flushing.add(entry.id);
    try {
      const pending = this.pendingRedelivery.get(entry.id);
      if (!pending || pending.length === 0) return;
      const resuming = catchingUp ?? entry.definition?.phase === 'catching-up';
      while (pending.length > 0) {
        if (this.closed || !entry.accepting) return;
        try {
          await this.acceptFor(entry, resuming)(pending[0]!);
          pending.shift();
        } catch (error) {
          if (error instanceof ConsumerError && error.retryable) return;
          throw error;
        }
      }
    } finally {
      this.flushing.delete(entry.id);
    }
  }

  private async flushAllPending(): Promise<void> {
    for (const entry of this.watches.values()) {
      if ((this.pendingRedelivery.get(entry.id)?.length ?? 0) === 0) continue;
      await this.flushPending(entry);
    }
  }

  /** Persist a stream-position checkpoint for a watch. Holds the cursor while
   * redeliveries are parked so a crash still replays them. */
  private async checkpointWrite(watchId: string, cursor: string | null): Promise<void> {
    const entry = this.watches.get(watchId);
    if (!entry || this.closed || !entry.accepting) return;
    await this.flushPending(entry);
    if ((this.pendingRedelivery.get(watchId)?.length ?? 0) > 0) return;
    await this.state.setCursor(this.identity({id: entry.id, server: entry.server, mode: entry.mode, name: entry.name, arguments: entry.options.arguments}), cursor);
  }

  /** Finish a live start when the client fold goes active. Catch-up completion
   * flows through the runner's closed handler instead. Fold-level dedupe
   * makes repeat notifications safe. */
  private async notifyClientStatus(watchId: string, status: ClientModel['status']): Promise<void> {
    if (status.state !== 'active') return;
    const entry = this.watches.get(watchId);
    if (!entry?.definition || this.closed || entry.stopped) return;
    if (entry.definition.phase === 'catching-up') return;
    const interp = await this.supervisor();
    if (!interp || this.closed) return;
    if (!this.closed && !entry.stopped && entry.definition?.replaces) {
      if (this.watches.has(entry.definition.replaces)) await this.stopWatch(entry.definition.replaces, false);
      delete entry.definition.replaces;
      this.save(entry, true);
    }
    entry.failure = undefined;
    entry.diagnostic = undefined;
    await interp.dispatchWatch(watchId, {type: 'client.connected', nowMs: this.options.services.clock.now()});
  }

  private acceptFor(entry: SessionWatch, catchingUp: boolean): (observation: Observation) => Promise<void> {
    const configured = entry.options;
    const key = this.identity(configured);
    return async (observation: Observation) => {
      if (this.closed || !entry.accepting) throw new WatchClosed('Watch stopped');
      if (observation.type === 'status') {
        if (observation.status === 'source-error') {
          entry.sourceDiagnostic = failureDiagnostic(observation.error);
          this.report(`MCP Events watch "${configured.id}": ${entry.sourceDiagnostic}`);
        }
        if (observation.status === 'webhook-delivery') {
          const diagnostic = webhookDiagnostic(observation.deliveryStatus);
          if (diagnostic && diagnostic !== entry.webhookDiagnostic) this.report(`MCP Events watch "${configured.id}": ${diagnostic}`);
          entry.webhookDiagnostic = diagnostic;
        }
        return;
      }
      if (observation.type === 'event' && entry.definition?.expiresAt !== undefined && eventTime(observation.event.timestamp) > entry.definition.expiresAt) {
        if (!catchingUp && !entry.warning) await this.warn(entry, `MCP Events watch "${configured.id}" ignored an event timestamped after expiry. Out-of-order events may leave replay incomplete.`);
        return;
      }
      if (observation.type === 'gap') await this.warn(entry, `MCP Events watch "${configured.id}" reported a replay gap. Events may have been missed; delivery continues.`);
      await this.state.accept({server: configured.server, watch: configured.id, observation});
      if (observation.type === 'event') {
        const mailId = (observation.event.data as {mailId?: unknown} | undefined)?.mailId;
        recordDelivery({
          ts: observation.event.timestamp,
          watch: configured.id,
          name: observation.event.name,
          event_id: observation.event.eventId,
          cursor: observation.event.cursor ?? null,
          mail_id: typeof mailId === 'string' ? mailId : null,
          rungDir: this.statePath ? rungDirForStateDir(this.statePath) : undefined,
        });
      }
      if (observation.type === 'event') entry.sourceDiagnostic = undefined;
      this.delivery.accepted();
    };
  }

  /**
   * Open-watch effect for a fold client.start command. The fold
   * serializes attempts and owns retries; this runs one attempt.
   */
  private async openWatch(id: string): Promise<void> {
    const entry = this.watches.get(id);
    if (!entry) return;
    // Configured watches register without a saved definition; define one
    // in-memory (active) so the fold has a phase to transition and persist.
    const definition = entry.definition = this.define(id, entry);
    const configured = entry.options;
    const key = this.identity(configured);
      const interp = await this.supervisor();
      if (!interp || this.closed || entry.stopped) return;
      const failed = async (reason: string, failure: Failure, retryable: boolean): Promise<void> => {
        entry.failure = failure;
        entry.diagnostic = reason;
        const model = interp.watchModel(id);
        if (!model || model.state !== 'failed') {
          this.report(reason);
        }
        await interp.dispatchWatch(id, {type: 'client.failed', reason, retryable, nowMs: this.options.services.clock.now(), jitter01: Math.random()});
      };
      const prev = entry.runner;
      entry.runner = undefined;
      interp.detachTransport(id);
      if (prev) await prev.close().catch(() => {});
      await this.stopping;
      if (this.closed) return;
      try {
        const expired = entry.definition.expiresAt !== undefined && this.options.services.clock.now() >= entry.definition.expiresAt;
        const resuming = entry.definition.phase === 'catching-up';
        const catchingUp = (expired && entry.definition.phase !== 'stopped') || resuming;
        const conflict = this.duplicate(configured);
        if (conflict && conflict[1] !== entry) {
          entry.failure = 'could not start';
          await this.warn(entry, `MCP Events watch "${configured.id}" conflicts with running watch "${conflict[0]}". Only the existing watch is running.`);
          return;
        }
        if (resuming) await this.warn(entry, `MCP Events watch "${configured.id}" is resuming interrupted catch-up. Events may have been missed or repeated.`);
        if (catchingUp) {
          if (this.state.getCursor(key) === null) {
            await this.warn(entry, `MCP Events watch "${configured.id}" expired. Replay is unavailable without a saved cursor; events may have been missed.`);
            await interp.dispatchWatch(id, {type: 'expiry.fired', nowMs: this.options.services.clock.now()});
            return;
          }
          entry.definition.phase = 'catching-up';
          await this.save(entry);
          await interp.dispatchWatch(id, {type: 'catchup.needed', untilMs: entry.definition.expiresAt! });
        }
        entry.failure = undefined;
        entry.diagnostic = undefined;
        entry.sourceDiagnostic = undefined;
        entry.webhookDiagnostic = undefined;
        let client: EventsClient;
        try {
          const connected = this.connection(configured.server);
          if (!connected.ok) throw new Error(connected.error);
          await connected.value.ready;
          client = connected.value.client;
          if ((entry.runner !== undefined || entry.failure !== undefined) && !this.closed) await client.refresh();
        } catch (error) {
          await failed(`MCP Events could not restore or start watch "${configured.id}". ${failureDiagnostic(error)}${catchingUp ? ' Catch-up is incomplete; events may have been missed.' : ''}`, 'connection failed', true);
          return;
        }
        if (this.closed || entry.stopped || entry.definition?.phase === 'stopped') {
          await interp.dispatchWatch(id, {type: 'stop.requested'});
          return;
        }
        entry.accepting = true;
        if (client.catalogIssues.some(issue => issue.name === configured.name)) {
          await failed(`MCP Events could not start watch "${configured.id}" because its event schemas are unsupported or invalid. Check the server's event schemas.`, 'unsupported schema', false);
          return;
        }
        const supported = client.list().find(event => event.name === configured.name)?.delivery ?? [];
        const replayMode: DeliveryKind = catchingUp
          ? (supported.includes('poll') ? 'poll' : supported.includes('push') ? 'push' : 'webhook')
          : configured.mode;
        const cursor = this.state.getCursor(key);
        if (catchingUp) {
          await interp.dispatchClient(id, {type: 'catchup.started', untilMs: entry.definition.expiresAt!, maxPages: CATCH_UP_MAX_PAGES, nowMs: this.options.services.clock.now()});
        }
        const runner = client.createRunner(
          {
            watchId: id,
            mode: replayMode,
            name: entry.name,
            args: entry.options.arguments,
            cursor,
            maxEvents: entry.options.maxEvents ?? 50,
            ...(entry.options.maxAgeMs === undefined ? {} : {maxAgeMs: entry.options.maxAgeMs}),
            ...(this.state.mode !== 'persistent' && entry.options.ttlMs === null ? {} : {ttlMs: entry.options.ttlMs}),
            catchUp: catchingUp && entry.definition.expiresAt !== undefined
              ? {untilMs: entry.definition.expiresAt, maxPages: CATCH_UP_MAX_PAGES, maxMs: CATCH_UP_MAX_MS}
              : undefined,
            webhook: replayMode === 'webhook'
              ? {identity: this.state.webhookIdentity(key)}
              : undefined,
          },
          msg => interp.dispatchClient(id, msg),
        );
        entry.runner = runner;
        interp.attachTransport(id, runner);
        runner.start();
        void runner.closed.then(
          async ({replayComplete}) => {
            if (this.closed || entry.runner !== runner || !catchingUp) return;
            definition.phase = 'expired';
            if (!replayComplete) {
              await this.warn(entry, `MCP Events watch "${configured.id}" expired. Bounded catch-up ended; completeness is unknown and events may have been missed.`);
            } else {
              await this.save(entry);
              this.report(`MCP Events watch "${configured.id}" expired. Available polling pages have been drained; accepted events remain queued for delivery.`);
            }
            await interp.dispatchWatch(id, {type: 'catchup.done', nowMs: this.options.services.clock.now()});
            await interp.dispatchWatch(id, {type: 'expiry.fired', nowMs: this.options.services.clock.now()});
          },
          error => {
            if (this.closed || entry.stopped || entry.runner !== runner) return;
            const reason = error instanceof Error ? error.message : failureDiagnostic(error);
            void failed(reason, 'failed', false);
          },
        );
        return;
      } catch (error) {
        if (this.closed || entry.stopped) return;
        const retryable = this.isRetryableStartError(error);
        const failure = error instanceof EventsClientError && error.code === EventsClientErrorCode.UnsupportedEventSchema
          ? 'unsupported schema'
          : retryable ? 'failed' as const : 'could not start' as const;
        entry.failure = failure;
        entry.diagnostic = error instanceof Error ? error.message : failureDiagnostic(error);
        this.report(`MCP Events could not restore or start watch "${configured.id}". ${entry.diagnostic}`);
        await interp.dispatchWatch(id, {type: 'client.failed', reason: entry.diagnostic, retryable, nowMs: this.options.services.clock.now(), jitter01: Math.random()});
      }
  }

  lifetime(entry: SessionWatch) {
    if (!entry.definition) return 'project default; session changes override it';
    const lifetime = this.state.mode === 'persistent' ? 'saved with this Claude Code session; restores on resume' : 'memory only; ends when the session ends';
    return entry.definition.expiresAt === undefined ? lifetime : `${lifetime}; expires ${new Date(entry.definition.expiresAt).toISOString()}`;
  }

  describe(id: string) {
    const entry = this.watches.get(id);
    return entry ? accepted(this.view(id, entry)) : refused('Unknown watch ID. List watches first.');
  }

  private view(id: string, entry: SessionWatch) {
    return {
      id, server: entry.server, name: entry.name, arguments: entry.options.arguments, mode: entry.mode,
      source: entry.definition ? 'conversation' : 'config', configuredId: entry.definition?.configuredId, lifetime: this.lifetime(entry),
      expiresAt: entry.definition?.expiresAt, phase: entry.definition?.phase,
      status: entry.starting ? 'starting' : entry.failure ?? entry.runner?.status ?? 'stopped',
      pending: this.state.snapshot().filter(item => item.watch === id).length,
      warnings: [entry.warning, entry.diagnostic, entry.sourceDiagnostic, entry.webhookDiagnostic].filter((w): w is string => Boolean(w)),
    };
  }

  list() {
    return {persistence: this.state.mode, delivery: this.delivery.mode, warning: this.state.warning?.message, watches: [...this.watches].map(([id, entry]) => this.view(id, entry))};
  }

  async stopWatch(id: string, persistOverride = true): Promise<Outcome<void>> {
    const entry = this.watches.get(id);
    if (!entry) return refused('Unknown watch ID. List watches first.');
    entry.accepting = false;
    entry.stopped = true;
    // The fold stops the client and persists the stopped phase; the lines
    // below finish the host-side teardown the same way as before.
    await this.dispatchWatch(id, {type: 'stop.requested'});
    this.define(id, entry).phase = 'stopped';
    const current = this.currentOverride(entry);
    this.save(entry, persistOverride && (current === undefined || current === id));
    const runner = entry.runner;
    entry.runner = undefined;
    this.pendingRedelivery.delete(id);
    const interp = await this.supervisor();
    if (interp) interp.detachTransport(id);
    if (runner) await runner.close().catch(() => {});
    await entry.starting;
    const late = this.watches.get(id)?.runner;
    entry.runner = undefined;
    if (late) await late.close().catch(() => {});
    entry.failure = undefined;
    return accepted(undefined);
  }

  private register(configured: Configured, definition?: WatchDefinition): SessionWatch {
    const key = this.identity(configured);
    const entry: SessionWatch = {id: configured.id, server: configured.server, name: configured.name, mode: configured.mode, options: configured, definition, warning: definition?.warning, start: async () => {}};
    this.watches.set(configured.id, entry);
    entry.start = () => {
      if (entry.starting) return entry.starting;
      if (entry.runner && entry.runner.status !== 'stopped') return Promise.resolve();
      if (entry.definition?.phase === 'stopped' || entry.definition?.phase === 'expired') return Promise.resolve();
      entry.stopped = false;
      entry.starting = (async () => {
        try {
          const interp = await this.supervisor();
          if (!interp || this.closed) return;
          // The interpreter serializes dispatches and runs the arm to
          // completion first, so after this await the fold has settled the
          // attempt (or another attempt did while this one queued).
          await interp.dispatchWatch(configured.id, {type: 'start.requested', nowMs: this.options.services.clock.now()});
          this.armExpiryFold(entry, configured.id);
          // A concurrent retry may still be opening: the interpreter
          // resolves when the fold leaves starting (or on timeout/close).
          await interp.watchSettled(configured.id, {timeoutMs: 2000});
        } catch (error) {
          // Defects only: openWatch reports its own failures.
          entry.failure = entry.failure ?? 'could not start';
          entry.diagnostic = entry.diagnostic ?? (error instanceof Error ? error.message : failureDiagnostic(error));
          this.report(`MCP Events could not start watch "${configured.id}". ${entry.diagnostic}`);
        } finally {
          entry.starting = undefined;
        }
      })();
      return entry.starting;
    };
    this.armExpiryFold(entry, configured.id);
    return entry;
  }

  async discover(server?: string) {
    const names = server ? [server] : Object.keys(this.config.servers);
    return Promise.all(names.map(async name => {
      const connected = this.connection(name);
      if (!connected.ok) return {server: name, error: connected.error};
      const {client, ready} = connected.value;
      try {
        await ready;
        const events = await client.refresh();
        return {server: name, events, unavailable: client.catalogIssues.map(issue => issue.name), webhookReceiver: Boolean(this.config.webhook)};
      } catch (error) {
        return {server: name, error: failureDiagnostic(error)};
      }
    }));
  }

  async create({durationMs, ...input}: WatchInput, replacing?: string): Promise<Outcome<CreatedWatch>> {
    if (durationMs !== undefined) {
      if (input.expiresAt !== undefined || !Number.isSafeInteger(durationMs) || durationMs <= 0) return refused('Provide a positive durationMs or an absolute expiresAt, not both.');
      input.expiresAt = this.options.services.clock.now() + durationMs;
    }
    const old = replacing ? this.watches.get(replacing) : undefined;
    if (replacing && !old) return refused('Unknown watch to replace. List watches first.');
    const current = this.currentOverride(old);
    if (current && current !== replacing) return refused('This watch has been replaced. List watches and update the current replacement.');
    if (input.expiresAt !== undefined && (!Number.isSafeInteger(input.expiresAt) || input.expiresAt <= this.options.services.clock.now() || input.expiresAt > 8.64e15)) return refused('expiresAt must be a future Unix time in milliseconds.');
    const connected = this.connection(input.server);
    if (!connected.ok) return connected;
    try { await connected.value.ready; }
    catch (error) { return refused(failureDiagnostic(error)); }
    if (this.closed) return refused('The event session has closed.');
    const descriptor = connected.value.client.list().find(event => event.name === input.name);
    if (!descriptor) return refused('Event is not in the server catalog. Discover events first.');
    let mode: DeliveryKind;
    try {
      mode = selectDeliveryMode(descriptor.delivery, {webhookConfigured: Boolean(this.config.webhook)}, input.mode);
    } catch (error) {
      return refused(error instanceof Error ? error.message : 'No delivery mode fits this client.');
    }
    if (mode === 'webhook' && !this.config.webhook) return refused('Webhook delivery requires a configured receiver.');
    const options = {...input, mode};
    const existing = this.duplicate(options);
    if (existing) {
      if (old && existing[1] !== old) return refused(`Replacement duplicates watch "${existing[0]}". The original watch is unchanged.`);
      if (!old && input.expiresAt !== undefined && input.expiresAt !== existing[1].definition?.expiresAt) {
        return refused(`Watch "${existing[0]}" is already running with a different expiry. Use update_watch with its ID to change the expiry.`);
      }
      if (old) {
        const definition = this.define(existing[0], old);
        if (input.expiresAt === undefined) delete definition.expiresAt;
        else definition.expiresAt = input.expiresAt;
        this.save(old, true);
        this.armExpiryFold(old, existing[0]);
      }
      return accepted({existing: true, watch: this.view(existing[0], existing[1])});
    }
    const configuredId = old?.definition?.configuredId ?? (old && !old.definition ? replacing : undefined);
    const definition = definitionOf({
      ...(old ? {maxEvents: old.options.maxEvents, maxAgeMs: old.options.maxAgeMs, ttlMs: old.options.ttlMs} : {}),
      server: options.server, name: options.name, arguments: options.arguments, mode, expiresAt: options.expiresAt,
      id: this.options.services.newId(), phase: 'active', configuredId, replaces: replacing,
    });
    await this.state.saveWatch(definition, undefined, this.historyCapacity());
    this.pruneHistory();
    if (old && old.server === input.server && old.name === input.name && canonical(old.options.arguments) === canonical(input.arguments)) {
      await this.state.setCursor(this.identity(this.configuredFrom(definition)), old.runner?.position ?? null);
    }
    const entry = this.register(this.configuredFrom(definition), definition);
    await entry.start();
    if (entry.failure || entry.runner?.status !== 'active') {
      await this.stopWatch(definition.id, false);
      await this.state.removeWatch(definition.id);
      await this.pruneHistory();
      return refused(`${entry.diagnostic ?? 'Subscription did not become ready.'} The original watch, if any, is unchanged.`);
    }
    return accepted({watch: this.view(definition.id, entry), ...(old ? {continuity: 'Replacement is active. Continuity between subscription scopes is not guaranteed.'} : {})});
  }

  private configuredFrom(definition: WatchDefinition): Configured {
    const {id, server, name, arguments: args, mode, maxEvents, maxAgeMs, ttlMs} = definition;
    return {id, server, name, arguments: args, mode, maxEvents, maxAgeMs, ttlMs};
  }

  /** Registers configured defaults and saved watches, then starts every active one. */
  async start() {
    await this.ensureInitialized();
    const overrides = this.state.configuredOverrides;
    const defaults: Configured[] = this.config.watches.filter(watch => !Object.hasOwn(overrides, watch.id)) as Configured[];
    const registered = defaults.map(configured => this.register(configured));
    for (const saved of this.state.watches) {
      if (this.watches.has(saved.id)) {
        this.report(`MCP Events saved watch "${saved.id}" conflicts with a configured watch ID. Only the configured watch will start.`);
        continue;
      }
      this.register(this.configuredFrom(saved), saved);
    }
    await this.retainKeys();
    await Promise.all(registered.map(entry => entry.start()));
    await Promise.all([...this.watches].map(async ([id, entry]) => {
      if (!entry.definition || ['stopped', 'expired'].includes(entry.definition.phase)) return;
      // The defaults themselves just started above; only saved watches can
      // conflict with them (in-memory definitions make defaults match too).
      if (defaults.some(configured => configured.id === id)) return;
      if (defaults.some(configured => this.subscriptionKey(configured) === this.subscriptionKey({...entry.options, server: entry.server}))) {
        entry.failure = 'could not start';
        await this.warn(entry, `MCP Events saved watch "${id}" conflicts with a configured subscription. Only the configured watch will start.`);
      } else await entry.start();
    }));
  }

  async restart(id: string): Promise<string> {
    const entry = this.watches.get(id);
    if (!entry) return `MCP Events watch "${id}" was not found. Run /mcp-events status to list watches.`;
    if (entry.runner && entry.runner.status !== 'stopped') return `MCP Events watch "${id}" is already running.`;
    if (entry.definition) {
      const current = this.currentOverride(entry);
      if (current && current !== id) return `MCP Events watch "${id}" was replaced. Run /mcp-events status to find the current watch.`;
      if (entry.definition.expiresAt !== undefined && entry.definition.expiresAt <= this.options.services.clock.now()) return `MCP Events watch "${id}" has expired. Start a new watch with a future expiry.`;
      entry.definition.phase = 'active';
      await this.state.saveWatch(definitionOf(entry.definition), entry.definition.configuredId);
    }
    await entry.start();
    if (entry.failure) return `MCP Events watch "${id}" could not start. ${entry.diagnostic ?? ''}`.trim();
    return `MCP Events watch "${id}" is ${entry.runner?.status === 'active' ? 'active' : 'starting'}.`;
  }

  async stopAll() {
    await Promise.all([...this.watches.keys()].map(id => this.stopWatch(id)));
    await this.closeConnections();
  }

  status(): string {
    const running = [...this.watches.values()].filter(entry => this.isRunning(entry)).length;
    const lines = [...this.watches].map(([id, entry]) => [
      `${id}: ${entry.starting ? 'starting' : entry.failure ?? entry.runner?.status ?? 'stopped'} — ${entry.server} / ${entry.name} (${entry.mode})`,
      ...[this.lifetime(entry), entry.warning, entry.diagnostic, entry.sourceDiagnostic, entry.webhookDiagnostic].filter(Boolean).map(text => `  ${text}`),
    ].join('\n'));
    const catalogWarnings = [...this.clients].filter(([, connection]) => connection.catalogFailed)
      .map(([server]) => `Catalog updates stopped for ${server}. Watch definitions may be outdated. Run /mcp-events reload to reconnect.`);
    const schemaWarnings = [...this.clients].flatMap(([server, {client}]) => client.catalogIssues.map(({name}) => `Unavailable event: ${server} / ${name} (unsupported or invalid schema).`));
    return [
      `MCP Events: ${this.state.mode} state, ${this.delivery.mode} delivery; ${running} running watch(es); ${this.state.size} pending observation(s).`,
      `Config: ${this.options.configPath}`, `Event state: ${this.statePath ?? 'memory only'}`,
      this.hub && `Webhook port ${this.hub.address}: ${this.hub.holding ? 'held by this session' : 'relayed through another session'}`,
      ...lines, ...catalogWarnings, ...schemaWarnings, this.state.warning?.message,
    ].filter(Boolean).join('\n');
  }

  summary() {
    const running = [...this.watches.values()].filter(entry => this.isRunning(entry)).length;
    const failing = [...this.watches.values()].filter(entry => entry.failure).length;
    return {running, failing, pending: this.state.size};
  }

  private closeConnections(): Promise<void> {
    if (this.stopping) return this.stopping;
    const clients = [...this.clients.values()];
    this.clients.clear();
    const receiver = this.receiver;
    const hub = this.hub;
    this.receiver = undefined;
    this.hub = undefined;
    this.stopping = (async () => {
      await Promise.allSettled(clients.map(({client}) => client.close()));
      try { await receiver?.close(); }
      catch { /* Finite webhook grants expire if eager cleanup cannot complete. */ }
      await hub?.close();
    })().finally(() => { this.stopping = undefined; });
    return this.stopping;
  }

  async close() {
    if (this.closed) return;
    this.closed = true;
    for (const entry of this.watches.values()) { entry.accepting = false; }
    this.delivery.close();
    await this.closeConnections();
  }
}
