// Portions adapted from @sanity-labs/pi-mcp-events (https://github.com/sanity-labs/pi-mcp-events),
// Copyright (c) Sanity.io, MIT License.

import {createHash, randomUUID} from 'node:crypto';
import {closeSync, existsSync, mkdirSync, openSync, readFileSync, realpathSync, renameSync, unlinkSync, writeFileSync} from 'node:fs';
import {homedir} from 'node:os';
import {dirname, join, resolve} from 'node:path';
import {
  createReceiver,
  createTransport,
  ConsumerError,
  EventsClient,
  EventsClientError,
  EventsClientErrorCode,
  EventsWire,
  readConfig,
  retryable,
  selectDeliveryMode,
  type ClientModel,
  type DeliveryMode,
  type EventsConfig,
  type Observation,
  type ObservationDescriptor,
  type PayloadMode,
  type TransportRunner,
  type WatchConfig,
  type WatchLifecycleMsg,
  type WatchPhase,
  type WatchStatus,
} from '@mcp-events/core';
import {
  canonical,
  eventTime,
  SessionState,
  WebhookHub,
  type WatchDefinition,
} from '../state/index.js';
import {recordDelivery, rungDirForStateDir} from '../delivery-log.js';
import {Delivery, INBOX_LIMITS, type Batch} from './delivery.js';
import {failureDiagnostic, webhookDiagnostic} from './diagnostics.js';
import {sanitizeText} from './render.js';

export type WatchInput = {
  server: string;
  name: string;
  arguments: Record<string, unknown>;
  mode?: DeliveryMode;
  expiresAt?: number;
  durationMs?: number;
  payload?: PayloadMode;
};

export type ConversationManagerOptions = {
  conversationId: string;
  configPath: string;
  stateRoot: string;
  log?: (text: string) => void;
  onChange?: () => void;
  /** Inbox bounds override (tests use a tiny queue to force burst overflow). */
  inboxLimits?: {maxItems?: number; maxBytes?: number};
};

export type StatusSnapshot = {
  version: 1;
  updatedAt: number;
  pid: number;
  watching: number;
  queued: number;
  failing: number;
  degraded: boolean;
  conversations: Record<string, {
    watching: number;
    queued: number;
    failing: number;
    parkedWaiters: number;
    persistence: 'persistent' | 'memory' | 'degraded';
  }>;
};

type Failure = 'connection failed' | 'could not start' | 'unsupported schema' | 'failed';
type ConfiguredWatch = Omit<WatchConfig, 'mode'> & {mode?: DeliveryMode | undefined};

type SessionWatch = {
  id: string;
  server: string;
  name: string;
  mode?: DeliveryMode;
  options: ConfiguredWatch;
  definition?: WatchDefinition | undefined;
  lifecycle: Promise<void>;
  accepting?: boolean;
  stopped?: boolean;
  checkpointCursor?: (string | null) | undefined;
  warning?: string | undefined;
  runner?: TransportRunner | undefined;
  start?: () => Promise<void>;
  starting?: Promise<void> | undefined;
  failure?: Failure | undefined;
  diagnostic?: string | undefined;
  sourceDiagnostic?: string | undefined;
  webhookDiagnostic?: string | undefined;
};

type Connection = {
  client: EventsClient;
  ready: Promise<void>;
  catalogFailed?: boolean;
};

type ScoredStateCandidate = {
  base: string;
  subscriptionSig?: string;
  progress: number;
  mtimeMs: number;
};

export class WatchRequestError extends Error {}

const HISTORY_LIMIT = 512;
const CATCH_UP_MAX_PAGES = 100;
const CATCH_UP_MAX_MS = 5000;
export const MAX_POST_INVOCATION_CONTINUATIONS = 3;

const sha256 = (value: string) => createHash('sha256').update(value).digest('hex');

function compactObject<T extends Record<string, unknown>>(value: T): T {
  return Object.fromEntries(Object.entries(value).filter(([, item]) => item !== undefined)) as T;
}

function canonicalExistingPath(path: string): string {
  try {
    return realpathSync(path);
  } catch {
    return resolve(path);
  }
}

function walkUpwardForConfig(startDir: string): string | undefined {
  let current = resolve(startDir);
  while (true) {
    const candidate = join(current, '.agents', 'mcp-events.json');
    if (existsSync(candidate)) return canonicalExistingPath(candidate);
    const parent = dirname(current);
    if (parent === current) return undefined;
    current = parent;
  }
}

export function resolveConfigPath(options: {
  envConfig?: string;
  workspacePaths?: readonly string[];
  cwd?: string;
  homeDir?: string;
} = {}): {path: string; exists: boolean} {
  const envConfig = options.envConfig ?? process.env.MCP_EVENTS_CONFIG;
  if (envConfig && envConfig.trim()) {
    const resolved = resolve(envConfig.trim());
    const exists = existsSync(resolved);
    return {path: exists ? canonicalExistingPath(resolved) : resolved, exists};
  }

  const searchRoots: string[] = [];
  for (const ws of options.workspacePaths ?? []) {
    if (ws && ws.trim()) searchRoots.push(resolve(ws));
  }
  if (options.cwd && options.cwd.trim()) searchRoots.push(resolve(options.cwd));
  if (!searchRoots.length) searchRoots.push(process.cwd());

  for (const root of searchRoots) {
    const found = walkUpwardForConfig(root);
    if (found) return {path: found, exists: true};
  }

  const home = options.homeDir ?? homedir();
  const globalPath = join(home, '.gemini', 'config', 'mcp-events.json');
  if (existsSync(globalPath)) return {path: canonicalExistingPath(globalPath), exists: true};

  return {
    path: join(searchRoots[0]!, '.agents', 'mcp-events.json'),
    exists: false,
  };
}

export function resolveStateRoot(dataDir?: string, envStateDir = process.env.MCP_EVENTS_STATE_DIR, homeDir = homedir()): string {
  if (envStateDir && envStateDir.trim()) return resolve(envStateDir.trim());
  if (dataDir && dataDir.trim()) return join(resolve(dataDir.trim()), 'state');
  return join(homeDir, '.gemini', 'config', 'mcp-events-state');
}

/**
 * Single conversation's MCP Events watches, durable SessionState, Delivery queue,
 * upstream EventsClients, and multi-session WebhookHub/WebhookReceiver.
 */
export class ConversationWatchManager {
  readonly delivery: Delivery;
  readonly state: SessionState;
  readonly stateDir: string;
  readonly configPath: string;
  readonly conversationId: string;
  private readonly config: EventsConfig;
  private readonly clients = new Map<string, Connection>();
  readonly watches = new Map<string, SessionWatch>();
  private receiver: ReturnType<typeof createReceiver> | undefined;
  private receiverPromise: Promise<void> | undefined;
  private hub: WebhookHub | undefined;
  private stopping: Promise<void> | undefined;
  closed = false;

  static exists(configPath: string): boolean {
    return existsSync(configPath);
  }

  constructor(private readonly options: ConversationManagerOptions) {
    this.conversationId = options.conversationId;
    this.configPath = options.configPath;
    this.config = readConfig(options.configPath);
    // The configured stateDir IS the store (flat layout): no hash or
    // per-conversation segment is appended. Restarts resume in place.
    this.stateDir = this.config.stateDir
      ? resolve(dirname(options.configPath), this.config.stateDir)
      : options.stateRoot;
    this.state = new SessionState(this.stateDir, {
      inbox: {...INBOX_LIMITS, ...options.inboxLimits},
      onWarning: warning => {
        this.delivery?.notice(`${warning.message} Event state: ${this.stateDir}`);
        this.options.onChange?.();
      },
    });
    this.delivery = new Delivery(this.state, {
      scope: `${options.configPath}\0${options.conversationId}`,
      resolvePayload: item => this.payloadModeFor(item.watch),
      onChange: () => {
        void this.flushAllPending();
        this.options.onChange?.();
      },
      watch: {
        onClientStart: id => this.openWatch(id),
        onClientStop: id => this.stopClientWatch(id),
        onPersistPhase: (id, phase, status) => this.persistWatchPhase(id, phase, status),
        onDeliverObservation: observation => this.deliverObservation(observation),
        onCheckpointWrite: (watchId, cursor) => this.checkpointWrite(watchId, cursor),
        onNotifyStatus: (watchId, status) => this.notifyClientStatus(watchId, status),
      },
    });
    if (this.state.warning) {
      this.delivery.notice(`${this.state.warning.message} Event state: ${this.stateDir}`);
    }
    this.receiver = this.ensureWebhookReceiver();
  }

  get persistence() {
    return this.state.mode;
  }

  get webhookHubStatus(): {address: string; holding: boolean} | undefined {
    return this.hub ? {address: this.hub.address, holding: this.hub.holding} : undefined;
  }

  private payloadModeFor(watchId: string): PayloadMode {
    const entry = this.watches.get(watchId);
    return entry?.definition?.payload ?? entry?.options.payload ?? this.config.payload;
  }

  private ensureWebhookReceiver() {
    if (this.receiver) return this.receiver;
    const settings = this.config.webhook;
    if (!settings) return undefined;
    const receiver = createReceiver(this.config, this.options.configPath, {
      host: '127.0.0.1',
      port: 0,
      tls: false,
    });
    if (!receiver) return undefined;
    const base = dirname(this.options.configPath);
    const tls = settings.keyFile && settings.certFile
      ? {
          key: readFileSync(resolve(base, settings.keyFile), 'utf8'),
          cert: readFileSync(resolve(base, settings.certFile), 'utf8'),
        }
      : undefined;
    const hub = new WebhookHub({
      host: settings.host,
      port: settings.port,
      maxBodyBytes: settings.maxBodyBytes,
      ...(tls !== undefined ? {tls} : {}),
      registry: join(this.options.stateRoot, 'webhooks', sha256(`${settings.host}:${settings.port}`).slice(0, 16)),
      ...(this.options.log !== undefined ? {log: this.options.log} : {}),
    });
    this.hub = hub;
    this.receiver = receiver;
    this.receiverPromise = receiver.start().then(async () => {
      if (this.closed) return;
      const address = receiver.address();
      if (address && typeof address === 'object') {
        await hub.start(address.port);
      }
    }).catch(error => {
      if (!this.closed) {
        this.report(`MCP Events webhook receiver could not start. ${failureDiagnostic(error)}`);
      }
    });
    return receiver;
  }

  private report(text: string) {
    this.options.log?.(text);
    this.delivery.notice(text);
  }

  private serializeEntry<T>(entry: SessionWatch, task: () => Promise<T>): Promise<T> {
    const run = entry.lifecycle.then(task, task);
    entry.lifecycle = run.then(() => undefined, () => undefined);
    return run;
  }

  private identity(watch: {
    id: string;
    server: string;
    mode?: DeliveryMode | undefined;
    name: string;
    arguments: Record<string, unknown>;
  }) {
    return canonical([
      watch.id,
      watch.server,
      sha256(canonical(this.config.servers[watch.server] ?? null)),
      watch.mode ?? null,
      watch.name,
      watch.arguments,
      watch.mode === 'webhook' ? this.config.webhook?.publicUrl : null,
    ]);
  }

  private connection(server: string): Connection {
    if (this.closed) throw new WatchRequestError('The event session has closed.');
    if (!Object.hasOwn(this.config.servers, server)) {
      throw new WatchRequestError('Unknown configured event server. Discover events first.');
    }
    const existing = this.clients.get(server);
    if (existing) return existing;
    this.ensureWebhookReceiver();
    const baseDirectory = dirname(this.options.configPath);
    const receiver = this.receiver;
    const {randomSource, ...clientRest} = this.config.client;
    const client = new EventsClient(
      new EventsWire(() => createTransport(this.config.servers[server]!, baseDirectory)),
      {
        ...clientRest,
        ...(randomSource !== undefined ? {randomSource} : {}),
        ...(receiver !== undefined ? {webhookReceiver: receiver} : {}),
      },
    );
    const ready = client.connect().then(() => {
      void client.catalogUpdates?.closed.catch(() => {
        const connection = this.clients.get(server);
        if (this.closed || connection?.client !== client) return;
        connection.catalogFailed = true;
        this.report(`MCP Events catalog updates stopped for ${server}. Watch definitions may be outdated. Run reload_config to reconnect.`);
      });
    }).catch(async error => {
      if (this.clients.get(server)?.client === client) this.clients.delete(server);
      await client.close().catch(() => {});
      if (!this.closed) this.report(`MCP Events could not connect to ${server}. ${failureDiagnostic(error)}`);
      throw error;
    });
    const created: Connection = {client, ready};
    this.clients.set(server, created);
    return created;
  }

  private subscriptionKey(value: {server: string; name: string; arguments: Record<string, unknown>; mode?: DeliveryMode}) {
    return canonical([value.server, value.name, value.arguments, value.mode ?? null]);
  }

  private isRunning(entry: SessionWatch): boolean {
    return Boolean(entry.starting || (entry.runner && entry.runner.status !== 'stopped'));
  }

  private duplicate(value: {server: string; name: string; arguments: Record<string, unknown>; mode: DeliveryMode}) {
    const targetKey = this.subscriptionKey(value);
    return [...this.watches].find(([, entry]) => {
      if (!this.isRunning(entry)) return false;
      const mode = entry.mode ?? entry.options.mode;
      return this.subscriptionKey({server: entry.server, name: entry.name, arguments: entry.options.arguments, ...(mode !== undefined ? {mode} : {})}) === targetKey;
    });
  }

  /**
   * Watch lifecycle supervision: the shared interpreter runs one
   * WatchLifecycleFold per watch id. The fold decides every transition and
   * retry; the arms below run the host effects (open/stop/persist/notify).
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
  private armExpiryFold(entry: SessionWatch): void {
    const atMs = entry.definition?.expiresAt;
    if (atMs === undefined || entry.definition?.phase !== 'active') return;
    void (async () => {
      const interp = await this.supervisor();
      if (!interp) return;
      await interp.dispatchWatch(entry.id, {type: 'expiry.armed', atMs, nowMs: Date.now()});
    })().catch(() => {});
  }

  /** Whether an open failure should retry with fold backoff (transient) or
   *  stop terminally (configuration the host must fix). */
  private isRetryableStartError(error: unknown): boolean {
    return !(error instanceof WatchRequestError)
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
    this.options.onChange?.();
  }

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

  /**
   * Finish a live start when the client fold goes active (replaces handling
   * plus the watch client.connected). Catch-up completion flows through the
   * runner's closed handler instead. Fold-level dedupe makes repeats safe.
   */
  private async notifyClientStatus(watchId: string, status: ClientModel['status']): Promise<void> {
    if (status.state !== 'active') return;
    const entry = this.watches.get(watchId);
    if (!entry?.definition || this.closed || entry.stopped) return;
    if (entry.definition.phase === 'catching-up') return;
    const interp = await this.supervisor();
    if (!interp || this.closed || entry.stopped) return;
    if (!this.closed && !entry.stopped && entry.definition?.replaces) {
      if (this.watches.has(entry.definition.replaces)) await this.stopWatch(entry.definition.replaces, false);
      delete entry.definition.replaces;
      await this.save(entry, true);
    }
    entry.failure = undefined;
    entry.diagnostic = undefined;
    this.options.onChange?.();
    await interp.dispatchWatch(watchId, {type: 'client.connected', nowMs: Date.now()});
  }

  /** Deliver without loss on retryable store refusals (full inbox): the fold
   *  has already ordered deliver-before-checkpoint and moved on, so throwing
   *  back would drop the event. Park it and redeliver from the parked queue
   *  instead; the checkpoint arm holds the cursor while anything is parked. */
  private readonly pendingRedelivery = new Map<string, Observation[]>();

  private async deliverWithRetry(entry: SessionWatch, catchingUp: boolean, observation: Observation): Promise<void> {
    const pending = this.pendingRedelivery.get(entry.id);
    if (pending !== undefined && pending.length > 0) {
      pending.push(observation);
      await this.flushPending(entry);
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

  /** Redeliver parked observations in order; keeps what still does not fit.
   * Delivery activity (drains freeing inbox room) pumps this via onChange,
   * heartbeats via checkpointWrite; concurrent flushes for one watch collapse
   * into the in-flight one since the store dedupes by event id. */
  private readonly flushing = new Set<string>();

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
        data: (obs.data ?? {}) as Record<string, unknown>,
        cursor: obs.cursor ?? null,
      },
    });
  }

  /** Persist a stream-position checkpoint for a watch. Holds the cursor while
   *  redeliveries are parked (so a crash still replays them) and flushes the
   *  parked queue first, since heartbeats keep arriving while the inbox is full. */
  private async checkpointWrite(watchId: string, cursor: string | null): Promise<void> {
    const entry = this.watches.get(watchId);
    if (!entry || this.closed || !entry.accepting) return;
    await this.flushPending(entry);
    if ((this.pendingRedelivery.get(watchId)?.length ?? 0) > 0) return;
    const mode = entry.mode ?? entry.options.mode;
    const key = this.identity({
      id: entry.id,
      server: entry.server,
      ...(mode !== undefined ? {mode} : {}),
      name: entry.name,
      arguments: entry.options.arguments,
    });
    await this.checkpointCursor(entry, key, cursor);
  }

  private acceptFor(entry: SessionWatch, catchingUp: boolean): (observation: Observation) => void {
    return observation => {
      if (this.closed || !entry.accepting) throw new WatchRequestError('Watch stopped');
      if (observation.type === 'status') {
        if (observation.status === 'source-error') {
          entry.sourceDiagnostic = failureDiagnostic(observation.error);
          this.report(`MCP Events watch "${entry.id}": ${entry.sourceDiagnostic}`);
        }
        if (observation.status === 'webhook-delivery') {
          const diagnostic = webhookDiagnostic(observation.deliveryStatus);
          if (diagnostic && diagnostic !== entry.webhookDiagnostic) {
            this.report(`MCP Events watch "${entry.id}": ${diagnostic}`);
          }
          entry.webhookDiagnostic = diagnostic;
        }
        this.options.onChange?.();
        return;
      }
      if (observation.type === 'event' && entry.definition?.expiresAt !== undefined && eventTime(observation.event.timestamp) > entry.definition.expiresAt) {
        if (!catchingUp && !entry.warning) {
          this.warn(entry, `MCP Events watch "${entry.id}" ignored an event timestamped after expiry. Out-of-order events may leave replay incomplete.`);
        }
        return;
      }
      if (observation.type === 'gap') {
        this.warn(entry, `MCP Events watch "${entry.id}" reported a replay gap. Events may have been missed; delivery continues.`);
      }
      // Core storeBeforeAck persists seen+pending under one lock and drops duplicates by
      // event id, so the seat-wide dedup the lockCheckpoints dance used to do is atomic here.
      // The client awaits the returned promise (backpressure); do not fire-and-forget it.
      return (async () => {
        try {
          if (this.closed || !entry.accepting) return;
          await this.state.accept({server: entry.server, watch: entry.id, observation});
          if (observation.type === 'event') {
            const mailId = (observation.event.data as {mailId?: unknown} | undefined)?.mailId;
            recordDelivery({
              ts: observation.event.timestamp,
              watch: entry.id,
              name: observation.event.name,
              event_id: observation.event.eventId,
              cursor: observation.event.cursor ?? null,
              mail_id: typeof mailId === 'string' ? mailId : null,
              rungDir: rungDirForStateDir(this.stateDir),
            });
          }
          if (observation.type === 'event') entry.sourceDiagnostic = undefined;
          this.delivery.schedule();
        } catch (error) {
          // A retryable store refusal (full inbox) must not drop the event:
          // rethrow so the client backs off and the observation redelivers.
          if (retryable(error)) {
            throw new ConsumerError('MCP Events inbox is full; backing off delivery', {retryable: true, cause: error});
          }
          this.report(`MCP Events could not save an event for watch "${entry.id}". ${failureDiagnostic(error)}`);
        }
      })();
    };
  }

  /**
   * The fold client.start effect: open the client watch (resuming an
   * interrupted catch-up when a replay is due), then report back with
   * client.connected or client.failed. At most one runs at a time per
   * watch: the fold never arms a second serve while one is in flight.
   */
  private async openWatch(id: string): Promise<void> {
    const entry = this.watches.get(id);
    if (!entry) return;
    // Configured watches register without a saved definition; define one
    // in-memory (active) so the fold has a phase to transition and persist.
    entry.definition = this.define(id, entry);
    const definition = entry.definition;
    const interp = await this.supervisor();
    if (!interp || this.closed || entry.stopped) return;
    // A retry starts clean: drop the previous runner (if any) before the
    // fold routes new transport commands at the replacement.
    const prev = entry.runner;
    entry.runner = undefined;
    interp.detachTransport(id);
    if (prev) await prev.close().catch(() => {});
    const failed = async (reason: string, failure: 'connection failed' | 'could not start' | 'unsupported schema' | 'failed', retryable: boolean): Promise<void> => {
      entry.failure = failure;
      entry.diagnostic = reason;
      const model = interp.watchModel(id);
      if (!model || model.state !== 'failed') {
        this.report(reason);
      }
      this.options.onChange?.();
      await interp.dispatchWatch(id, {type: 'client.failed', reason, retryable, nowMs: Date.now(), jitter01: Math.random()});
    };
    try {
      entry.failure = undefined;
      entry.diagnostic = undefined;
      entry.sourceDiagnostic = undefined;
      entry.webhookDiagnostic = undefined;
      const expired = entry.definition.expiresAt !== undefined && Date.now() >= entry.definition.expiresAt;
      const resuming = entry.definition.phase === 'catching-up';
      const catchingUp = (expired && entry.definition.phase !== 'stopped') || resuming;
      if (resuming) {
        this.warn(entry, `MCP Events watch "${entry.id}" is resuming interrupted catch-up. Events may have been missed or repeated.`);
      }
      if (catchingUp) {
        const replayKey = this.identity({id: entry.id, server: entry.server, ...(entry.mode !== undefined ? {mode: entry.mode} : {}), name: entry.name, arguments: entry.options.arguments});
        if (this.state.getCursor(replayKey) === null) {
          this.warn(entry, `MCP Events watch "${entry.id}" expired. Replay is unavailable without a saved cursor; events may have been missed.`);
          await interp.dispatchWatch(id, {type: 'expiry.fired', nowMs: Date.now()});
          return;
        }
        entry.definition.phase = 'catching-up';
        await this.save(entry);
        await interp.dispatchWatch(id, {type: 'catchup.needed', untilMs: entry.definition.expiresAt! });
      }
      const connected = this.connection(entry.server);
      await connected.ready;
      if (this.closed || entry.stopped) {
        await interp.dispatchWatch(id, {type: 'stop.requested'});
        return;
      }
      const client = connected.client;
      if (this.closed || entry.stopped) {
        await interp.dispatchWatch(id, {type: 'stop.requested'});
        return;
      }
      await this.state.reloadCheckpoints().catch(() => {});
      let resolvedMode = entry.mode ?? entry.options.mode;
      if (!resolvedMode) {
        const desc = client.list().find(event => event.name === entry.name);
        if (!desc) {
          await failed(`MCP Events could not start watch "${entry.id}". The event is not in the current server catalog. Check its name and refresh the catalog.`, 'could not start', false);
          return;
        }
        try {
          resolvedMode = selectDeliveryMode(desc.delivery, {webhookConfigured: Boolean(this.config.webhook)});
        } catch (error) {
          await failed(error instanceof Error ? error.message : failureDiagnostic(error), 'could not start', false);
          return;
        }
        entry.mode = resolvedMode;
        entry.options = {...entry.options, mode: resolvedMode};
      }
      const key = this.identity({id: entry.id, server: entry.server, ...(resolvedMode !== undefined ? {mode: resolvedMode} : {}), name: entry.name, arguments: entry.options.arguments});
      const supported = client.list().find(event => event.name === entry.name)?.delivery ?? [];
      const replayMode: DeliveryMode = catchingUp
        ? (supported.includes('poll') ? 'poll' : supported.includes('push') ? 'push' : 'webhook')
        : resolvedMode;
      entry.accepting = true;
      if (client.catalogIssues.some(issue => issue.name === entry.name)) {
        await failed(`MCP Events could not start watch "${entry.id}" because its event schemas are unsupported or invalid. Check the server's event schemas.`, 'unsupported schema', false);
        return;
      }
      const cursor = this.state.getCursor(key);
      if (catchingUp) {
        await interp.dispatchClient(id, {type: 'catchup.started', untilMs: entry.definition.expiresAt!, maxPages: CATCH_UP_MAX_PAGES, nowMs: Date.now()});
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
            ? {
                identity: this.state.webhookIdentity(key),
                rotateSecretOnRefresh: true,
                onSecretRotated: rotated => {
                  this.state.setWebhookIdentity(key, rotated);
                },
              }
            : undefined,
        },
        msg => interp.dispatchClient(id, msg),
      );
      entry.runner = runner;
      interp.attachTransport(id, runner);
      runner.start();
      // Continuations run in arms, never by awaiting here: this arm executes
      // inside the interpreter's dispatch queue, so awaiting fold progress
      // would deadlock the very dispatches it waits for.
      void runner.closed.then(
        async ({replayComplete}) => {
          if (this.closed || entry.stopped || entry.runner !== runner || !catchingUp) return;
          if (resolvedMode === 'webhook' && replayMode !== 'webhook') {
            await client.cleanupWebhook(entry.options, this.state.webhookIdentity(key)).catch(() => {});
          }
          definition.phase = 'expired';
          if (!replayComplete) {
            this.warn(entry, `MCP Events watch "${entry.id}" expired. Bounded catch-up ended; completeness is unknown and events may have been missed.`);
          } else {
            await this.save(entry);
            this.report(`MCP Events watch "${entry.id}" expired. Available polling pages have been drained; accepted events remain queued for delivery.`);
          }
          await interp.dispatchWatch(id, {type: 'catchup.done', nowMs: Date.now()});
          await interp.dispatchWatch(id, {type: 'expiry.fired', nowMs: Date.now()});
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
      this.report(`MCP Events could not restore or start watch "${entry.id}". ${entry.diagnostic}`);
      this.options.onChange?.();
      await interp.dispatchWatch(id, {type: 'client.failed', reason: entry.diagnostic, retryable, nowMs: Date.now(), jitter01: Math.random()});
    }
  }

  private historyCapacity() {
    return HISTORY_LIMIT - [...this.watches.values()].filter(entry => !entry.definition).length;
  }

  private async retainKeys(): Promise<void> {
    const keys = [...this.watches].map(([id, entry]) => {
      const mode = entry.mode ?? entry.options.mode;
      return this.identity({
        id,
        server: entry.server,
        ...(mode !== undefined ? {mode} : {}),
        name: entry.name,
        arguments: entry.options.arguments,
      });
    });
    await this.state.retainCursors(keys);
    await this.state.retainWebhookIdentities(keys);
  }

  private async pruneHistory(): Promise<void> {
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

  /**
   * Persist a stream-position checkpoint, best effort. Heartbeats arrive every
   * poll interval; persisting every one would serialize the client's notification
   * queue behind file IO until the wire backlog trips and the stream disconnects,
   * so unchanged cursors are skipped (setCursor writes through; the next accept
   * reloads checkpoints anyway). The cache is set only after a successful write
   * and dropped on failure, so a failed write is retried next time.
   */
  async checkpointCursor(entry: SessionWatch, key: string, cursor: string | null): Promise<void> {
    if (entry.checkpointCursor === cursor) return;
    try {
      await this.state.setCursor(key, cursor);
      entry.checkpointCursor = cursor;
    } catch {
      entry.checkpointCursor = undefined;
    }
  }

  private async save(entry: SessionWatch, override = false): Promise<void> {
    if (entry.definition) {
      await this.state.saveWatch(
        compactObject(entry.definition),
        override ? entry.definition.configuredId : undefined,
        this.historyCapacity(),
      );
    }
    await this.pruneHistory();
  }

  private define(id: string, entry: SessionWatch): WatchDefinition {
    const {name, arguments: args, maxEvents, maxAgeMs, ttlMs, payload} = entry.options;
    const mode = entry.mode ?? entry.options.mode ?? 'push';
    entry.definition ??= compactObject({
      id,
      server: entry.server,
      name,
      arguments: args,
      mode,
      payload,
      maxEvents,
      maxAgeMs,
      ttlMs,
      configuredId: id,
      phase: 'active' as const,
    });
    return entry.definition;
  }

  private currentOverride(entry?: SessionWatch): string | undefined {
    const id = entry?.definition?.configuredId;
    const overrides = this.state.configuredOverrides;
    return id !== undefined && Object.hasOwn(overrides, id) ? overrides[id] : undefined;
  }

  private warn(entry: SessionWatch, text: string) {
    entry.warning = text;
    if (entry.definition) {
      entry.definition.warning = text;
      void this.save(entry).catch(error => {
        this.report(`MCP Events could not save watch "${entry.definition?.id}". ${failureDiagnostic(error)}`);
      });
    }
    this.report(text);
  }

  lifetime(entry: SessionWatch): string {
    if (!entry.definition) return 'project default; conversation changes override it';
    const base = this.state.mode === 'persistent'
      ? 'saved with this conversation; restores on resume'
      : 'memory only; ends when the session ends';
    return entry.definition.expiresAt === undefined
      ? base
      : `${base}; expires ${new Date(entry.definition.expiresAt).toISOString()}`;
  }

  describe(id: string) {
    const entry = this.watches.get(id);
    if (!entry) throw new WatchRequestError('Unknown watch ID. List watches first.');
    const warnings = [entry.warning, entry.diagnostic, entry.sourceDiagnostic, entry.webhookDiagnostic]
      .filter((item): item is string => Boolean(item));
    const diagnostics = compactObject({
      diagnostic: entry.diagnostic,
      sourceDiagnostic: entry.sourceDiagnostic,
      webhookDiagnostic: entry.webhookDiagnostic,
    });
    return {
      id,
      server: entry.server,
      name: entry.name,
      arguments: entry.options.arguments,
      mode: entry.mode ?? entry.options.mode ?? 'push',
      payload: this.payloadModeFor(id),
      source: entry.definition ? 'conversation' : 'config',
      configuredId: entry.definition?.configuredId,
      lifetime: this.lifetime(entry),
      expiresAt: entry.definition?.expiresAt,
      phase: entry.definition?.phase,
      status: entry.starting ? 'starting' : entry.failure ?? entry.runner?.status ?? 'stopped',
      pending: this.state.snapshot().filter(item => item.watch === id).length,
      warnings,
      diagnostics,
    };
  }

  list() {
    const catalogIssues = [...this.clients].flatMap(([server, {client}]) =>
      client.catalogIssues.map(({name, error}) => ({server, name, error: failureDiagnostic(error)})),
    );
    const catalogWarnings = [...this.clients]
      .filter(([, connection]) => connection.catalogFailed)
      .map(([server]) => `Catalog updates stopped for ${server}. Run reload_config to reconnect.`);
    return {
      conversationId: this.conversationId,
      configPath: this.configPath,
      persistence: this.state.mode,
      warning: this.state.warning?.message,
      delivery: {
        pending: this.delivery.pending,
        offeredCount: this.delivery.offeredCount,
        parkedWaiters: this.delivery.parkedWaiterCount,
      },
      webhookHub: this.webhookHubStatus,
      watches: [...this.watches.keys()].map(id => this.describe(id)),
      catalogIssues,
      ...(catalogWarnings.length ? {catalogWarnings} : {}),
    };
  }

  private async stopWatchInternal(id: string, persistOverride = true): Promise<void> {
    const entry = this.watches.get(id);
    if (!entry) throw new WatchRequestError('Unknown watch ID. List watches first.');
    entry.accepting = false;
    entry.stopped = true;
    // The fold stops the client and persists the stopped phase; the lines
    // below finish the host-side teardown the same way as before.
    await this.dispatchWatch(id, {type: 'stop.requested'});
    const def = this.define(id, entry);
    if (def.phase !== 'expired') def.phase = 'stopped';
    const current = this.currentOverride(entry);
    await this.save(entry, persistOverride && (current === undefined || current === id));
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
    this.options.onChange?.();
  }

  async stopWatch(id: string, persistOverride = true): Promise<void> {
    const entry = this.watches.get(id);
    if (!entry) throw new WatchRequestError('Unknown watch ID. List watches first.');
    await this.serializeEntry(entry, () => this.stopWatchInternal(id, persistOverride));
  }

  async stopAll(): Promise<string[]> {
    const ids = [...this.watches.keys()];
    await Promise.all(ids.map(id => this.stopWatch(id)));
    await this.closeConnections();
    this.options.onChange?.();
    return ids;
  }

  private register(configured: ConfiguredWatch, definition?: WatchDefinition): SessionWatch {
    const entry: SessionWatch = {
      id: configured.id,
      server: configured.server,
      name: configured.name,
      ...(configured.mode !== undefined ? {mode: configured.mode} : {}),
      options: configured,
      definition,
      lifecycle: Promise.resolve(),
      warning: definition?.warning,
    };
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
          await interp.dispatchWatch(entry.id, {type: 'start.requested', nowMs: Date.now()});
          this.armExpiryFold(entry);
          // A concurrent retry may still be opening: the interpreter
          // resolves when the fold leaves starting (or on timeout/close).
          await interp.watchSettled(entry.id, {timeoutMs: 2000});
        } catch (error) {
          // Defects only: openWatch reports its own failures.
          entry.failure = entry.failure ?? 'could not start';
          entry.diagnostic = entry.diagnostic ?? (error instanceof Error ? error.message : failureDiagnostic(error));
          this.report(`MCP Events could not start watch "${entry.id}". ${entry.diagnostic}`);
        } finally {
          entry.starting = undefined;
        }
      })();
      return entry.starting;
    };

    return entry;
  }

  async discover(server?: string) {
    const names = server ? [server] : Object.keys(this.config.servers);
    return Promise.all(names.map(async name => {
      try {
        const connected = this.connection(name);
        await connected.ready;
        const events = await connected.client.refresh();
        return {
          server: name,
          events,
          unavailable: connected.client.catalogIssues.map(issue => issue.name),
          webhookReceiver: Boolean(this.config.webhook),
        };
      } catch (error) {
        return {
          server: name,
          error: error instanceof WatchRequestError ? error.message : failureDiagnostic(error),
        };
      }
    }));
  }

  async create(rawInput: WatchInput, replacing?: string) {
    const {durationMs, ...input} = rawInput;
    if (durationMs !== undefined) {
      if (input.expiresAt !== undefined || !Number.isSafeInteger(durationMs) || durationMs <= 0) {
        throw new WatchRequestError('Provide a positive durationMs or an absolute expiresAt, not both.');
      }
      input.expiresAt = Date.now() + durationMs;
    }
    if (input.expiresAt !== undefined && (!Number.isSafeInteger(input.expiresAt) || input.expiresAt <= Date.now() || input.expiresAt > 8.64e15)) {
      throw new WatchRequestError('expiresAt must be a future Unix time in milliseconds.');
    }

    const old = replacing ? this.watches.get(replacing) : undefined;
    if (replacing && !old) throw new WatchRequestError('Unknown watch to replace. List watches first.');

    const runCreate = async () => {
      const current = this.currentOverride(old);
      if (current && current !== replacing) {
        throw new WatchRequestError('This watch has been replaced. List watches and update the current replacement.');
      }

      const connected = this.connection(input.server);
      await connected.ready;
      if (this.closed) throw new WatchRequestError('The event session has closed.');
      const descriptor = connected.client.list().find(event => event.name === input.name);
      if (!descriptor) throw new WatchRequestError('Event is not in the server catalog. Discover events first.');

      const mode = selectDeliveryMode(descriptor.delivery, {webhookConfigured: Boolean(this.config.webhook)}, input.mode);
      if (mode === 'webhook' && !this.config.webhook) {
        throw new WatchRequestError('Webhook delivery requires a configured receiver.');
      }

      const options = {...input, mode};
      const existing = this.duplicate(options);
      if (existing) {
        if (old && existing[1] !== old) {
          throw new WatchRequestError(`Replacement duplicates watch "${existing[0]}". The original watch is unchanged.`);
        }
        if (!old && input.expiresAt !== undefined && input.expiresAt !== existing[1].definition?.expiresAt) {
          throw new WatchRequestError(`Watch "${existing[0]}" is already running with a different expiry. Use update_watch with its ID to change the expiry.`);
        }
        if (old) {
          const definition = this.define(existing[0], old);
          if (input.expiresAt === undefined) delete definition.expiresAt;
          else definition.expiresAt = input.expiresAt;
          if (input.payload !== undefined) definition.payload = input.payload;
          await this.save(old, true);
          this.armExpiryFold(old);
          this.options.onChange?.();
        }
        return {existing: true, watch: this.describe(existing[0])};
      }

      const configuredId = old?.definition?.configuredId ?? (old && !old.definition ? replacing : undefined);
      const definition = compactObject<WatchDefinition>({
        ...(old ? {
          maxEvents: old.options.maxEvents,
          maxAgeMs: old.options.maxAgeMs,
          ttlMs: old.options.ttlMs,
        } : {}),
        server: options.server,
        name: options.name,
        arguments: options.arguments as Record<string, never>,
        mode,
        payload: options.payload ?? old?.definition?.payload ?? old?.options.payload,
        expiresAt: options.expiresAt,
        id: randomUUID(),
        phase: 'active',
        configuredId,
        replaces: replacing,
      });

      await this.state.saveWatch(definition, undefined, this.historyCapacity());
      await this.pruneHistory();

      if (
        old
        && old.server === input.server
        && old.name === input.name
        && canonical(old.options.arguments) === canonical(input.arguments)
      ) {
        const oldKey = this.identity({
          id: old.id,
          server: old.server,
          ...((old.mode ?? old.options.mode) !== undefined ? {mode: (old.mode ?? old.options.mode) as DeliveryMode} : {}),
          name: old.name,
          arguments: old.options.arguments,
        });
        const oldCursor = old.runner?.position ?? this.state.getCursor(oldKey);
        await this.state.setCursor(this.identity(this.configuredFrom(definition)), oldCursor);
      }

      const entry = this.register(this.configuredFrom(definition), definition);
      await entry.start!();
      if (entry.failure || entry.runner?.status !== 'active') {
        await this.stopWatchInternal(definition.id, false);
        await this.state.removeWatch(definition.id);
        this.watches.delete(definition.id);
        await this.pruneHistory();
        throw new WatchRequestError(`${entry.diagnostic ?? 'Subscription did not become ready.'} The original watch, if any, is unchanged.`);
      }

      if (old && replacing) {
        await this.stopWatchInternal(replacing, false);
        delete definition.replaces;
        await this.save(entry, true);
      }
      this.options.onChange?.();
      return {
        watch: this.describe(definition.id),
        ...(old ? {continuity: 'Replacement is active. Continuity between subscription scopes is not guaranteed.'} : {}),
      };
    };

    return old ? this.serializeEntry(old, runCreate) : runCreate();
  }

  private configuredFrom(definition: WatchDefinition): ConfiguredWatch {
    return {
      id: definition.id,
      server: definition.server,
      name: definition.name,
      arguments: definition.arguments,
      ...(definition.mode !== undefined ? {mode: definition.mode} : {}),
      ...(definition.payload !== undefined ? {payload: definition.payload} : {}),
      maxEvents: definition.maxEvents ?? 50,
      ...(definition.maxAgeMs !== undefined ? {maxAgeMs: definition.maxAgeMs} : {}),
      ...(definition.ttlMs !== undefined ? {ttlMs: definition.ttlMs} : {}),
    };
  }

  /** Registers configured defaults and saved watches, then starts every active one. */
  private prepared = false;

  /**
   * Register configured defaults and restored watches without starting anything.
   * Awaited by openRecord before the manager is published, so list_watches sees
   * restored watches immediately after a restart.
   */
  async prepare(): Promise<void> {
    if (this.prepared) return;
    this.prepared = true;
    // StateStore initializes asynchronously; sync reads (watches/overrides) below
    // would see an empty store if we did not wait for it here.
    await this.state.initialize();
    if (this.state.warning) {
      this.delivery.notice(`${this.state.warning.message} Event state: ${this.stateDir}`);
    }
    const overrides = this.state.configuredOverrides;
    const defaults = this.config.watches.filter(watch => !Object.hasOwn(overrides, watch.id));
    for (const configured of defaults) this.register(configured);
    for (const saved of this.state.watches) {
      if (this.watches.has(saved.id)) {
        this.report(`MCP Events saved watch "${saved.id}" conflicts with a configured watch ID. Only the configured watch will start.`);
        continue;
      }
      this.register(this.configuredFrom(saved), saved);
    }
  }

  async start(): Promise<void> {
    await this.prepare();
    await this.retainKeys();

    const defaults = this.config.watches.filter(watch => !Object.hasOwn(this.state.configuredOverrides, watch.id));
    await Promise.all(defaults.map(({id}) => this.watches.get(id)!.start!()));
    await Promise.all([...this.watches].map(async ([id, entry]) => {
      if (!entry.definition || entry.definition.phase === 'stopped' || entry.definition.phase === 'expired') return;
      // The defaults themselves just started above; only saved watches can
      // conflict with them (in-memory definitions make defaults match too).
      if (defaults.some(configured => configured.id === id)) return;
      const entryKey = this.subscriptionKey({
        server: entry.server,
        name: entry.name,
        arguments: entry.options.arguments,
        ...((entry.mode ?? entry.options.mode) !== undefined ? {mode: (entry.mode ?? entry.options.mode) as DeliveryMode} : {}),
      });
      if (defaults.some(configured => {
        const defaultEntry = this.watches.get(configured.id);
        return this.subscriptionKey({
          server: configured.server,
          name: configured.name,
          arguments: configured.arguments,
          ...((defaultEntry?.mode ?? configured.mode) !== undefined ? {mode: (defaultEntry?.mode ?? configured.mode) as DeliveryMode} : {}),
        }) === entryKey;
      })) {
        entry.failure = 'could not start';
        this.warn(entry, `MCP Events saved watch "${id}" conflicts with a configured subscription. Only the configured watch will start.`);
      } else {
        await entry.start!();
        // Finish any interrupted replacement from a prior crash.
        if (!this.closed && !entry.stopped && entry.runner?.status === 'active' && entry.definition.replaces) {
          const oldId = entry.definition.replaces;
          if (this.watches.has(oldId)) await this.stopWatch(oldId, false);
          delete entry.definition.replaces;
          await this.save(entry, true);
        }
      }
    }));
    this.options.onChange?.();
  }

  async restart(id: string) {
    const entry = this.watches.get(id);
    if (!entry?.start) throw new WatchRequestError(`Unknown watch ID "${id}". List watches first.`);
    return this.serializeEntry(entry, async () => {
      if (this.isRunning(entry)) {
        throw new WatchRequestError(`Watch "${id}" is already running.`);
      }
      if (entry.definition) {
        const current = this.currentOverride(entry);
        if (current && current !== id) {
          throw new WatchRequestError(`Watch "${id}" has been replaced. List watches to find the current watch.`);
        }
        if (entry.definition.expiresAt !== undefined && entry.definition.expiresAt <= Date.now()) {
          throw new WatchRequestError(`Watch "${id}" has expired. Start a new watch with a future expiry.`);
        }
        entry.definition.phase = 'active';
        await this.save(entry, entry.definition.configuredId !== undefined);
      }
      // Force catalog refresh on restart even if entry was previously stopped cleanly.
      entry.failure = entry.failure ?? 'failed';
      await entry.start!();
      if (entry.failure || entry.runner?.status !== 'active') {
        throw new WatchRequestError(`Watch "${id}" could not restart. ${entry.diagnostic ?? ''}`.trim());
      }
      this.options.onChange?.();
      return {watch: this.describe(id)};
    });
  }

  summary() {
    let watching = 0;
    let failing = 0;
    for (const entry of this.watches.values()) {
      if (this.isRunning(entry)) watching++;
      if (entry.failure) failing++;
    }
    return {
      watching,
      failing,
      queued: this.state.size,
      parkedWaiters: this.delivery.parkedWaiterCount,
      persistence: this.state.mode,
    };
  }

  private closeConnections(): Promise<void> {
    if (this.stopping) return this.stopping;
    const clients = [...this.clients.values()];
    this.clients.clear();
    const receiver = this.receiver;
    const receiverPromise = this.receiverPromise;
    const hub = this.hub;
    this.receiver = undefined;
    this.receiverPromise = undefined;
    this.hub = undefined;
    this.stopping = (async () => {
      await Promise.allSettled(clients.map(({client}) => client.close()));
      await receiverPromise?.catch(() => {});
      try {
        await receiver?.close();
      } catch {
        // Finite webhook grants expire if eager cleanup cannot complete.
      }
      await hub?.close();
    })().finally(() => {
      this.stopping = undefined;
    });
    return this.stopping;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    const lifecycles: Promise<void>[] = [];
    for (const entry of this.watches.values()) {
      entry.accepting = false;
      lifecycles.push(entry.lifecycle);
      if (entry.starting) lifecycles.push(entry.starting);
    }
    this.delivery.close();
    await this.closeConnections();
    await Promise.allSettled(lifecycles);
    this.options.onChange?.();
  }
}

export type BridgeManagerOptions = {
  dataDir: string;
  stateRoot?: string;
  envConfig?: string;
  homeDir?: string;
  relayDeferCooldownMs?: number;
  log?: (text: string) => void;
  /** Inbox bounds override, threaded to each conversation (tests only). */
  inboxLimits?: {maxItems?: number; maxBytes?: number};
};

type ConversationRecord = {
  conversationId: string;
  workspacePaths: string[];
  cwd?: string;
  configPath?: string;
  manager?: ConversationWatchManager | undefined;
  failure?: string | undefined;
  opened: boolean;
  opening: Promise<void>;
  postInvocationContinuations: number;
  /** Relay backoff after a refused batch: set on a failed relay ack, cleared
   * by its own cooldown timer (which re-wakes the relay loop). Boolean
   * state, not a timestamp, so the scan loop never reads the clock. */
  relayDeferred: boolean;
  relayDeferTimer: NodeJS.Timeout | undefined;
};

const DEFAULT_RELAY_DEFER_COOLDOWN_MS = 1500;

/**
 * Multi-conversation manager partitioning watches, SessionState, and Delivery queues
 * by Antigravity `conversationId`, while maintaining an atomic sanitized `status.json` snapshot.
 */
export class BridgeManager {
  readonly dataDir: string;
  readonly stateRoot: string;
  readonly statusPath: string;
  private readonly relayDeferCooldownMs: number;
  private readonly conversations = new Map<string, ConversationRecord>();
  private readonly relayWaiters = new Set<() => void>();
  private readonly deferTimers = new Set<NodeJS.Timeout>();
  private relayRoundRobinIndex = 0;
  private closed = false;

  constructor(private readonly options: BridgeManagerOptions) {
    this.dataDir = resolve(options.dataDir);
    this.stateRoot = options.stateRoot ?? resolveStateRoot(this.dataDir, undefined, options.homeDir);
    this.statusPath = join(this.dataDir, 'status.json');
    this.relayDeferCooldownMs = options.relayDeferCooldownMs ?? DEFAULT_RELAY_DEFER_COOLDOWN_MS;
  }

  private recordFor(conversationId: string): ConversationRecord {
    const seatMode = Boolean(process.env.MCP_EVENTS_STATE_DIR?.trim());
    const id = seatMode ? '__seat__' : (conversationId.trim() || 'default');
    let record = this.conversations.get(id);
    if (!record) {
      record = {
        conversationId: id,
        workspacePaths: [],
        opened: false,
        opening: Promise.resolve(),
        postInvocationContinuations: 0,
        relayDeferred: false,
        relayDeferTimer: undefined,
      };
      this.conversations.set(id, record);
    }
    return record;
  }

  private notifyChange() {
    for (const wake of this.relayWaiters) wake();
    this.relayWaiters.clear();
    this.writeStatusSnapshot();
  }

  private resolveFor(record: ConversationRecord) {
    return resolveConfigPath({
      ...(this.options.envConfig !== undefined ? {envConfig: this.options.envConfig} : {}),
      workspacePaths: record.workspacePaths,
      ...(record.cwd !== undefined ? {cwd: record.cwd} : {}),
      ...(this.options.homeDir !== undefined ? {homeDir: this.options.homeDir} : {}),
    });
  }

  private reopenRecord(record: ConversationRecord): Promise<void> {
    const run = record.opening.then(() => this.openRecord(record));
    record.opening = run.catch(() => {});
    return run;
  }

  private async openRecord(record: ConversationRecord): Promise<void> {
    if (this.closed) return;
    const previous = record.manager;
    record.manager = undefined;
    record.failure = undefined;
    await previous?.close();

    const resolved = this.resolveFor(record);
    record.configPath = resolved.path;
    record.opened = true;
    if (!resolved.exists) {
      this.notifyChange();
      return;
    }

    let manager: ConversationWatchManager;
    try {
      manager = new ConversationWatchManager({
        conversationId: record.conversationId,
        configPath: resolved.path,
        stateRoot: this.stateRoot,
        ...(this.options.log !== undefined ? {log: this.options.log} : {}),
        onChange: () => this.notifyChange(),
        ...(this.options.inboxLimits !== undefined ? {inboxLimits: this.options.inboxLimits} : {}),
      });
    } catch (error) {
      record.failure = `MCP Events could not start. ${failureDiagnostic(error)} Config: ${resolved.path}`;
      this.options.log?.(record.failure);
      this.notifyChange();
      return;
    }

    if (this.closed) {
      await manager.close();
      return;
    }

    try {
      // Register saved watches before publishing so the first list_watches
      // after a restart already shows them; launching continues in start().
      await manager.prepare();
    } catch (error) {
      record.failure = `MCP Events could not restore saved watches. ${failureDiagnostic(error)}`;
      this.options.log?.(record.failure);
      this.notifyChange();
    }

    record.manager = manager;
    this.notifyChange();
    void manager.start().catch(error => {
      if (!manager.closed) {
        this.options.log?.(`Starting watches failed for ${record.conversationId}: ${failureDiagnostic(error)}`);
      }
    });
  }

  async ensureOpen(conversationId: string): Promise<ConversationWatchManager | undefined> {
    const record = this.recordFor(conversationId);
    if (!record.opened) {
      await this.reopenRecord(record);
    } else {
      await record.opening;
    }
    return record.manager && !record.manager.closed ? record.manager : undefined;
  }

  unavailableMessage(conversationId: string): string {
    const record = this.recordFor(conversationId);
    if (record.failure) return record.failure;
    const resolved = record.configPath ?? this.resolveFor(record).path;
    return `No MCP Events configuration found (checked ${resolved} and ~/.gemini/config/mcp-events.json). Create one, then call reload_config.`;
  }

  async requireManager(conversationId: string): Promise<ConversationWatchManager> {
    const manager = await this.ensureOpen(conversationId);
    if (!manager) throw new WatchRequestError(this.unavailableMessage(conversationId));
    return manager;
  }

  async discover(conversationId: string, args: {server?: string} = {}) {
    const manager = await this.requireManager(conversationId);
    return manager.discover(args.server);
  }

  async start(conversationId: string, input: WatchInput) {
    const manager = await this.requireManager(conversationId);
    return manager.create(input);
  }

  async list(conversationId: string) {
    const manager = await this.requireManager(conversationId);
    return manager.list();
  }

  async update(conversationId: string, input: WatchInput & {id: string}) {
    const manager = await this.requireManager(conversationId);
    const {id, ...watchInput} = input;
    return manager.create(watchInput, id);
  }

  async stop(conversationId: string, args: {id?: string} = {}) {
    const manager = await this.requireManager(conversationId);
    if (args.id !== undefined) {
      await manager.stopWatch(args.id);
      return {watch: manager.describe(args.id)};
    }
    const stopped = await manager.stopAll();
    return {stopped, watches: [...manager.watches.keys()].map(id => manager.describe(id))};
  }

  async restart(conversationId: string, args: {id: string}) {
    const manager = await this.requireManager(conversationId);
    return manager.restart(args.id);
  }

  async reload(conversationId?: string): Promise<unknown> {
    if (conversationId) {
      const record = this.recordFor(conversationId);
      await this.reopenRecord(record);
      if (record.manager) return record.manager.list();
      return {reloaded: true, unavailable: this.unavailableMessage(conversationId)};
    }
    const records = [...this.conversations.values()];
    if (!records.length) {
      return this.reload('default');
    }
    await Promise.all(records.map(record => this.reopenRecord(record)));
    return this.statusSnapshot();
  }

  async registerSession(
    conversationId: string,
    info: {workspacePaths?: string[]; cwd?: string; resetContinuations?: boolean} = {},
  ) {
    const record = this.recordFor(conversationId);
    const paths = (info.workspacePaths ?? []).filter((p): p is string => typeof p === 'string' && p.trim().length > 0);
    const cwd = typeof info.cwd === 'string' && info.cwd.trim().length > 0 ? info.cwd : undefined;
    const changed = JSON.stringify(paths) !== JSON.stringify(record.workspacePaths) || cwd !== record.cwd;
    if (paths.length) record.workspacePaths = paths;
    if (cwd) record.cwd = cwd;
    if (info.resetContinuations === true) {
      record.postInvocationContinuations = 0;
    }

    if (!record.opened || (!record.manager && changed)) {
      await this.reopenRecord(record);
    } else if (changed && record.manager) {
      const next = this.resolveFor(record);
      if (next.exists && next.path !== record.configPath) {
        await this.reopenRecord(record);
      }
    }

    const summary = record.manager?.summary() ?? {
      watching: 0,
      failing: 0,
      queued: 0,
      parkedWaiters: 0,
      persistence: 'memory' as const,
    };
    return {
      ok: true,
      conversationId: record.conversationId,
      configured: Boolean(record.manager),
      ...summary,
      warning: record.manager?.state.warning?.message ?? record.failure,
    };
  }

  async hookDrain(
    conversationId: string,
    params: {
      hookEvent?: string;
      continuationActive?: boolean;
      workspacePaths?: string[];
      cwd?: string;
    } = {},
  ): Promise<{
    batch: {batchId: string; count: number; text: string} | null;
    notices: string[];
    continuationsRemaining: number;
  }> {
    const record = this.recordFor(conversationId);
    if (params.workspacePaths?.length || params.cwd) {
      await this.registerSession(conversationId, {
        ...(params.workspacePaths !== undefined ? {workspacePaths: params.workspacePaths} : {}),
        ...(params.cwd !== undefined ? {cwd: params.cwd} : {}),
        resetContinuations: false,
      });
    }
    const manager = await this.ensureOpen(conversationId);
    if (params.hookEvent === 'pre-invocation' || params.hookEvent === 'session-start') {
      record.postInvocationContinuations = 0;
    }
    if (!manager) {
      return {batch: null, notices: [], continuationsRemaining: MAX_POST_INVOCATION_CONTINUATIONS - record.postInvocationContinuations};
    }
    if (params.hookEvent === 'stop' && params.continuationActive === true) {
      return {batch: null, notices: [], continuationsRemaining: 0};
    }
    if (params.hookEvent === 'post-invocation' && record.postInvocationContinuations >= MAX_POST_INVOCATION_CONTINUATIONS) {
      return {batch: null, notices: [], continuationsRemaining: 0};
    }
    const batch = await manager.delivery.claimForHook();
    const notices = manager.delivery.takeNotices();
    if (batch && params.hookEvent === 'post-invocation') {
      record.postInvocationContinuations++;
    }
    this.notifyChange();
    const result = {
      batch: batch ? {batchId: batch.batchId, count: batch.events.length, text: batch.text} : null,
      notices,
      continuationsRemaining: Math.max(0, MAX_POST_INVOCATION_CONTINUATIONS - record.postInvocationContinuations),
    };
    // Ack only after the response is fully built: a failure above leaves the
    // claim live so the batch redelivers instead of dropping events. The IPC
    // socket write that follows is outside our control, same as MCP transport.
    if (batch) {
      try {
        await manager.delivery.ack(batch.batchId);
      } catch (error) {
        manager.delivery.release(batch.batchId);
        throw error;
      }
    }
    return result;
  }

  async relayNext(
    params: {conversationId?: string; waitMs?: number} = {},
    signal?: AbortSignal,
  ): Promise<{
    conversationId?: string;
    batch: {batchId: string; count: number; text: string} | null;
    notices: string[];
  }> {
    const waitMs = Math.max(0, Math.min(25_000, Number.isSafeInteger(params.waitMs) ? params.waitMs! : 20_000));
    if (params.conversationId) {
      const manager = await this.ensureOpen(params.conversationId);
      if (!manager) return {conversationId: params.conversationId, batch: null, notices: []};
      const {batch, notices} = await manager.delivery.nextForRelay(waitMs, signal);
      return {
        conversationId: params.conversationId,
        batch: batch ? {batchId: batch.batchId, count: batch.events.length, text: batch.text} : null,
        notices,
      };
    }

    // The deadline is a one-shot timer, not clock arithmetic: arm once, exit
    // when it fires. Deferral is per-record boolean state cleared by its own
    // cooldown timer; arrivals wake the parked gate via notifyChange. The
    // gate parks before each scan so a wake landing mid-scan is never lost.
    // The host never reads the clock here.
    let deadlineFired = false;
    const deadlineTimer = setTimeout(() => {
      deadlineFired = true;
      for (const wake of this.relayWaiters) wake();
      this.relayWaiters.clear();
    }, waitMs);
    try {
      while (!this.closed && !signal?.aborted) {
        const gate = this.parkRelayWaiter(signal);
        try {
          const candidates = [...this.conversations.values()].filter(
            record => record.conversationId !== 'default' && record.manager && !record.manager.closed,
          );
          const eligible = candidates.filter(record => !record.relayDeferred);

          if (eligible.length > 0) {
            const start = this.relayRoundRobinIndex % eligible.length;
            for (let offset = 0; offset < eligible.length; offset++) {
              const idx = (start + offset) % eligible.length;
              const record = eligible[idx]!;
              const manager = record.manager!;
              const batch: Batch | undefined = await manager.delivery.offerForRelay();
              if (batch) {
                this.relayRoundRobinIndex = (idx + 1) % eligible.length;
                return {
                  conversationId: record.conversationId,
                  batch: {batchId: batch.batchId, count: batch.events.length, text: batch.text},
                  notices: manager.delivery.takeNotices(),
                };
              }
            }
          }

          if (deadlineFired || this.closed || signal?.aborted) break;
          await gate.waited;
        } catch {
          // Lost the race with close; the head re-checks and exits.
        } finally {
          gate.release();
        }
      }
    } finally {
      clearTimeout(deadlineTimer);
    }
    return {batch: null, notices: []};
  }

  async relayAck(params: {conversationId: string; batchId: string; delivered: boolean}): Promise<{ok: boolean}> {
    const record = this.conversations.get(params.conversationId);
    const manager = record?.manager;
    if (!record || !manager || manager.closed) return {ok: false};
    const ok = params.delivered
      ? await manager.delivery.ack(params.batchId)
      : manager.delivery.release(params.batchId);
    if (params.delivered) {
      record.relayDeferred = false;
      if (record.relayDeferTimer !== undefined) {
        clearTimeout(record.relayDeferTimer);
        this.deferTimers.delete(record.relayDeferTimer);
        record.relayDeferTimer = undefined;
      }
    } else if (ok && this.relayDeferCooldownMs > 0) {
      record.relayDeferred = true;
      if (record.relayDeferTimer !== undefined) {
        clearTimeout(record.relayDeferTimer);
        this.deferTimers.delete(record.relayDeferTimer);
      }
      const timer = setTimeout(() => {
        this.deferTimers.delete(timer);
        if (record.relayDeferTimer !== timer) return;
        record.relayDeferTimer = undefined;
        record.relayDeferred = false;
        if (!this.closed) this.notifyChange();
      }, this.relayDeferCooldownMs);
      timer.unref();
      record.relayDeferTimer = timer;
      this.deferTimers.add(timer);
    }
    this.notifyChange();
    return {ok};
  }

  /**
   * Park until an arrival, deferral change, deadline, or abort wakes the
   * shared relay waiter set. Register here BEFORE scanning, so a wake
   * landing mid-scan resolves an already-parked waiter instead of being
   * lost. The fold owns per-conversation deadlines; this only holds the
   * multi-scan wait.
   */
  private parkRelayWaiter(signal?: AbortSignal): {waited: Promise<void>; release(): void} {
    let resolveWaited!: () => void;
    const waited = new Promise<void>(resolve => {
      resolveWaited = resolve;
    });
    let settled = false;
    const done = () => {
      if (settled) return;
      settled = true;
      signal?.removeEventListener('abort', done);
      this.relayWaiters.delete(done);
      resolveWaited();
    };
    this.relayWaiters.add(done);
    signal?.addEventListener('abort', done, {once: true});
    if (this.closed || signal?.aborted) done();
    return {
      waited,
      release: () => {
        done();
      },
    };
  }

  statusSnapshot(): StatusSnapshot {
    let watching = 0;
    let queued = 0;
    let failing = 0;
    let degraded = false;
    const conversations: StatusSnapshot['conversations'] = {};
    for (const [id, record] of this.conversations) {
      if (!record.manager || record.manager.closed) continue;
      const summary = record.manager.summary();
      watching += summary.watching;
      queued += summary.queued;
      failing += summary.failing;
      if (summary.persistence === 'degraded') degraded = true;
      conversations[sanitizeText(id)] = summary;
    }
    return {
      version: 1,
      updatedAt: Date.now(),
      pid: process.pid,
      watching,
      queued,
      failing,
      degraded,
      conversations,
    };
  }

  writeStatusSnapshot() {
    try {
      mkdirSync(this.dataDir, {recursive: true, mode: 0o700});
      const snapshot = this.statusSnapshot();
      const tmp = `${this.statusPath}.${process.pid}.${randomUUID()}.tmp`;
      writeFileSync(tmp, `${JSON.stringify(snapshot)}\n`, {mode: 0o600});
      renameSync(tmp, this.statusPath);
    } catch {
      // Status snapshot is best-effort and must never crash the bridge.
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    for (const timer of this.deferTimers) clearTimeout(timer);
    this.deferTimers.clear();
    for (const wake of this.relayWaiters) wake();
    this.relayWaiters.clear();
    const records = [...this.conversations.values()];
    await Promise.allSettled(records.map(async record => {
      await record.opening.catch(() => {});
      await record.manager?.close();
    }));
    this.writeStatusSnapshot();
  }
}
