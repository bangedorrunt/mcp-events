// Portions adapted from @sanity-labs/pi-mcp-events (https://github.com/sanity-labs/pi-mcp-events),
// Copyright (c) Sanity.io, MIT License.

import {createHash} from 'node:crypto';
import {existsSync, readFileSync} from 'node:fs';
import {dirname, join, resolve} from 'node:path';
import {
  createTransport, EventsClient, EventsClientError, EventsClientErrorCode, EventsWire, SessionState,
  WebhookReceiver, type EventDescriptor, type EventsConfig, type Observation, type Watch, type WatchOptions,
} from './core/index.js';
import {readLocalConfig} from './config.js';
import {canonical, eventTime} from './canonical.js';
import {recordDelivery} from './delivery-log.js';
import type {z} from 'zod';
import {INBOX_LIMITS, type BatchId} from './delivery-core.js';
import {Delivery, type Clock, type DeliveryRoute, type TraceObservation} from './delivery.js';
import {failureDiagnostic, webhookDiagnostic} from '@mcp-events/core';
import {pluginLoadMarker, pluginStateDirectory, writeLoadMarker} from './load-marker.js';
import {WebhookHub} from './webhook-hub.js';

type Phase = 'active' | 'catching-up' | 'stopped' | 'expired';
type DeliveryKind = WatchOptions['mode'];
export type WatchDefinition = {
  id: string; server: string; name: string; arguments: Record<string, z.JSONType>; mode: DeliveryKind; phase: Phase;
  replaces?: string; configuredId?: string; maxEvents?: number; maxAgeMs?: number; ttlMs?: number | null; expiresAt?: number; warning?: string;
};
type Configured = WatchOptions & {id: string; server: string; arguments: Record<string, z.JSONType>};
type Failure = 'connection failed' | 'could not start' | 'unsupported schema' | 'failed';
type SessionWatch = {
  server: string; name: string; mode: DeliveryKind; options: Configured; definition?: WatchDefinition;
  armExpiry?: () => void; cancelExpiry?: () => void; accepting?: boolean; stopped?: boolean; warning?: string;
  watch?: Watch; start: () => Promise<void>; starting?: Promise<void>;
  failure?: Failure; diagnostic?: string; sourceDiagnostic?: string; webhookDiagnostic?: string;
};
type Connection = {client: EventsClient; ready: Promise<void>; catalogFailed?: boolean};
type WatchView = ReturnType<WatchManager['view']>;
export type CreatedWatch = {existing?: true; watch: WatchView; continuity?: string};
export type WatchInput = {server: string; name: string; arguments: Record<string, z.JSONType>; mode?: DeliveryKind; expiresAt?: number; durationMs?: number};
export type ManagerServices = {
  readonly clock: Clock;
  readonly newId: () => string;
  readonly newBatchId: () => BatchId;
  readonly trace?: (observation: TraceObservation) => void;
};
export type ManagerOptions = {
  configPath: string;
  sessionId?: string;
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

function definitionOf({replaces, configuredId, maxEvents, maxAgeMs, ttlMs, expiresAt, warning, ...required}: WatchDefinition): WatchDefinition {
  return {
    ...required,
    ...(replaces === undefined ? {} : {replaces}), ...(configuredId === undefined ? {} : {configuredId}),
    ...(maxEvents === undefined ? {} : {maxEvents}), ...(maxAgeMs === undefined ? {} : {maxAgeMs}), ...(ttlMs === undefined ? {} : {ttlMs}),
    ...(expiresAt === undefined ? {} : {expiresAt}), ...(warning === undefined ? {} : {warning}),
  };
}

function preferredMode(event: EventDescriptor, webhook: boolean): DeliveryKind | undefined {
  if (event.delivery.includes('push')) return 'push';
  if (event.delivery.includes('poll')) return 'poll';
  if (webhook && event.delivery.includes('webhook')) return 'webhook';
  return undefined;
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
  private readonly markerDir: string;
  private readonly clients = new Map<string, Connection>();
  readonly watches = new Map<string, SessionWatch>();
  private receiver?: WebhookReceiver;
  private hub?: WebhookHub;
  private stopping?: Promise<void>;
  closed = false;

  static exists(configPath: string) { return existsSync(configPath); }

  private initPromise?: Promise<void>;

  constructor(private readonly options: ManagerOptions) {
    this.config = readLocalConfig(options.configPath);
    this.markerDir = pluginStateDirectory(options.configPath, options.stateRoot);
    if (options.sessionId) {
      const directory = this.config.stateDir ? resolve(dirname(options.configPath), this.config.stateDir) : options.stateRoot;
      this.statePath = join(directory, hash(`${options.configPath}\0${options.sessionId}`));
    }
    this.state = this.stampOnWrite(new SessionState(this.statePath, {inbox: INBOX_LIMITS, onWarning: warning => this.delivery?.notice(`${warning.message} Event state: ${this.statePath}`)}));
    const {clock, newBatchId, trace} = options.services;
    this.delivery = new Delivery({state: this.state, route: options.route, clock, newBatchId, limits: INBOX_LIMITS, trace});
    this.receiver = this.webhookReceiver();
  }

  private async ensureInitialized(): Promise<void> {
    if (!this.initPromise) this.initPromise = this.state.initialize().then(() => {
      if (this.state.warning) this.delivery.notice(`${this.state.warning.message} Event state: ${this.statePath}`);
    });
    return this.initPromise;
  }

  private stampMarker() {
    try { writeLoadMarker(this.markerDir, pluginLoadMarker()); }
    catch { /* best-effort: delivery state was already written */ }
  }

  private stampOnWrite(state: SessionState): SessionState {
    const stamp = () => this.stampMarker();
    for (const method of ['setCursor', 'saveWatch', 'removeWatch', 'accept', 'acknowledge', 'retainCursors', 'retainWebhookIdentities', 'webhookIdentity'] as const) {
      const orig = (state as any)[method].bind(state);
      (state as any)[method] = (...args: unknown[]) => {
        const result = orig(...args);
        if (result && typeof (result as any).then === 'function') return (result as Promise<unknown>).then(v => { stamp(); return v; });
        stamp();
        return result;
      };
    }
    return state;
  }

  private webhookReceiver(): WebhookReceiver | undefined {
    const settings = this.config.webhook;
    if (!settings) return undefined;
    const {keyFile, certFile, host, port, ...options} = settings;
    const base = dirname(this.options.configPath);
    const receiver = new WebhookReceiver({...options, host: '127.0.0.1', port: 0});
    const hub = new WebhookHub({
      host, port, maxBodyBytes: options.maxBodyBytes, log: this.options.log,
      tls: keyFile && certFile ? {key: readFileSync(resolve(base, keyFile), 'utf8'), cert: readFileSync(resolve(base, certFile), 'utf8')} : undefined,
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
    this.receiver ??= this.webhookReceiver();
    const baseDirectory = dirname(this.options.configPath);
    const client = new EventsClient(new EventsWire(() => createTransport(settings, baseDirectory)), {...this.config.client, webhookReceiver: this.receiver});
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
  private isRunning(entry: SessionWatch) { return Boolean(entry.starting || (entry.watch && entry.watch.status !== 'stopped')); }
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
        entry.cancelExpiry?.();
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
      status: entry.starting ? 'starting' : entry.failure ?? entry.watch?.status ?? 'stopped',
      pending: this.state.snapshot().filter(item => item.watch === id).length,
      warnings: [entry.warning, entry.diagnostic, entry.sourceDiagnostic, entry.webhookDiagnostic].filter(Boolean),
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
    entry.cancelExpiry?.();
    this.define(id, entry).phase = 'stopped';
    const current = this.currentOverride(entry);
    this.save(entry, persistOverride && (current === undefined || current === id));
    await entry.watch?.stop();
    await entry.starting;
    await entry.watch?.stop();
    entry.failure = undefined;
    return accepted(undefined);
  }

  private register(configured: Configured, definition?: WatchDefinition): SessionWatch {
    const key = this.identity(configured);
    const entry: SessionWatch = {server: configured.server, name: configured.name, mode: configured.mode, options: configured, definition, warning: definition?.warning, start: async () => {}};
    this.watches.set(configured.id, entry);
    const expired = () => entry.definition?.expiresAt !== undefined && this.options.services.clock.now() >= entry.definition.expiresAt;
    const expire = async () => {
      if (this.closed || entry.definition?.phase !== 'active') return;
      entry.accepting = false;
      await entry.watch?.stop();
      if (this.closed || entry.definition.phase !== 'active') return;
      await entry.start();
    };
    const armExpiry = () => {
      entry.cancelExpiry?.();
      if (entry.definition?.expiresAt === undefined || entry.definition.phase !== 'active') return;
      const remaining = entry.definition.expiresAt - this.options.services.clock.now();
      entry.cancelExpiry = this.options.services.clock.after(Math.max(1, Math.min(remaining, 2 ** 31 - 1)), () => {
        if (expired()) void expire().catch(async () => { await this.warn(entry, `MCP Events watch "${configured.id}" could not finish expiry catch-up. Events may have been missed.`); });
        else armExpiry();
      });
    };
    const accept = (catchingUp: boolean) => async (observation: Observation) => {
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
      if (observation.type === 'event') recordDelivery({
        ts: observation.event.timestamp,
        watch: configured.id,
        name: observation.event.name,
        event_id: observation.event.eventId,
        cursor: observation.event.cursor ?? null,
      });
      if (observation.type === 'event') entry.sourceDiagnostic = undefined;
      this.delivery.accepted();
    };
    const launch = async () => {
      await entry.watch?.closed.catch(() => {});
      await this.stopping;
      if (this.closed) return;
      const conflict = this.duplicate(configured);
      if (conflict && conflict[1] !== entry) {
        entry.failure = 'could not start';
        await this.warn(entry, `MCP Events watch "${configured.id}" conflicts with running watch "${conflict[0]}". Only the existing watch is running.`);
        return;
      }
      const catchingUp = expired() && entry.definition?.phase !== 'stopped';
      if (entry.definition?.phase === 'catching-up') await this.warn(entry, `MCP Events watch "${configured.id}" is resuming interrupted catch-up. Events may have been missed or repeated.`);
      if (catchingUp && entry.definition) { entry.definition.phase = 'catching-up'; await this.save(entry); }
      const restarting = entry.watch !== undefined || entry.failure !== undefined;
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
        if (restarting && !this.closed) await client.refresh();
      } catch (error) {
        entry.failure = 'connection failed';
        entry.diagnostic = failureDiagnostic(error);
        this.report(`MCP Events could not restore or start watch "${configured.id}". ${entry.diagnostic}${catchingUp ? ' Catch-up is incomplete; events may have been missed.' : ''}`);
        return;
      }
      if (this.closed || entry.stopped || entry.definition?.phase === 'stopped') return;
      if (catchingUp && this.state.getCursor(key) === null) {
        let cleanup = '';
        if (configured.mode === 'webhook') {
          try { await client.cleanupWebhook(configured, this.state.webhookIdentity(key)); }
          catch (error) { cleanup = ` Webhook cleanup could not be confirmed. ${failureDiagnostic(error)}`; }
        }
        if (this.closed || entry.stopped) return;
        if (entry.definition) entry.definition.phase = 'expired';
        await this.warn(entry, `MCP Events watch "${configured.id}" expired. Replay is unavailable without a saved cursor; events may have been missed.${cleanup}`);
        return;
      }
      try {
        entry.accepting = true;
        const webhookIdentity = configured.mode === 'webhook' ? this.state.webhookIdentity(key) : undefined;
        const supported = client.list().find(event => event.name === configured.name)?.delivery ?? [];
        let replayMode = configured.mode;
        if (catchingUp && (configured.mode !== 'webhook' || !supported.includes('webhook'))) {
          if (supported.includes('poll')) replayMode = 'poll';
          else if (supported.includes('push')) replayMode = 'push';
        }
        const watch = client.watch({
          ...configured, mode: replayMode, webhookIdentity, cursor: this.state.getCursor(key),
          ttlMs: this.state.mode !== 'persistent' && configured.ttlMs === null ? undefined : configured.ttlMs,
        }, accept(catchingUp), async cursor => {
          if (this.closed) throw new WatchClosed('The event session has closed.');
          await this.state.setCursor(key, cursor);
        }, catchingUp && entry.definition?.expiresAt !== undefined ? {until: entry.definition.expiresAt} : undefined);
        entry.watch = watch;
        armExpiry();
        void watch.closed.catch(error => {
          if (this.closed || entry.watch !== watch) return;
          entry.diagnostic = failureDiagnostic(error);
          if (error instanceof EventsClientError && error.code === EventsClientErrorCode.UnsupportedEventSchema) {
            entry.failure = 'unsupported schema';
            this.report(`MCP Events watch "${configured.id}" stopped because its event schemas are unsupported or invalid. Check the server's event schemas.`);
            return;
          }
          entry.failure = 'failed';
          this.report(`MCP Events watch "${configured.id}" stopped. ${entry.diagnostic}`);
        });
        if (catchingUp) {
          await watch.closed;
          if (!this.closed && entry.definition?.phase === 'catching-up') {
            entry.definition.phase = 'expired';
            if (!watch.replayComplete) await this.warn(entry, `MCP Events watch "${configured.id}" expired. Bounded catch-up ended; completeness is unknown and events may have been missed.`);
            else { await this.save(entry); this.report(`MCP Events watch "${configured.id}" expired. Available polling pages have been drained; accepted events remain queued for delivery.`); }
          }
        } else {
          await watch.ready;
          if (!this.closed && !entry.stopped && entry.definition?.replaces) {
            if (this.watches.has(entry.definition.replaces)) await this.stopWatch(entry.definition.replaces, false);
            delete entry.definition.replaces;
            this.save(entry, true);
          }
        }
      } catch (error) {
        entry.failure = 'could not start';
        entry.diagnostic = failureDiagnostic(error);
        if (error instanceof EventsClientError && error.code === EventsClientErrorCode.UnsupportedEventSchema) {
          entry.failure = 'unsupported schema';
          this.report(`MCP Events could not start watch "${configured.id}" because its event schemas are unsupported or invalid. Check the server's event schemas.`);
        } else this.report(`MCP Events could not start watch "${configured.id}". ${entry.diagnostic}`);
        if (catchingUp) await this.warn(entry, `MCP Events watch "${configured.id}" catch-up failed. Events may have been missed; catch-up will be retried on resume.`);
      }
    };
    entry.start = () => {
      if (entry.starting) return entry.starting;
      if (entry.watch && entry.watch.status !== 'stopped') return Promise.resolve();
      if (entry.definition?.phase === 'stopped' || entry.definition?.phase === 'expired') return Promise.resolve();
      entry.stopped = false;
      entry.starting = launch().finally(() => { entry.starting = undefined; });
      return entry.starting;
    };
    entry.armExpiry = armExpiry;
    armExpiry();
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
    const mode = input.mode ?? preferredMode(descriptor, Boolean(this.config.webhook));
    if (!mode) return refused('This event requires a configured webhook receiver.');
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
        old.armExpiry?.();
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
      await this.state.setCursor(this.identity(this.configuredFrom(definition)), old.watch?.cursor ?? null);
    }
    const entry = this.register(this.configuredFrom(definition), definition);
    await entry.start();
    if (entry.failure || entry.watch?.status !== 'active') {
      await this.stopWatch(definition.id, false);
      await this.state.removeWatch(definition.id);
      await this.pruneHistory();
      return refused(`${entry.diagnostic ?? 'Subscription did not become ready.'} The original watch, if any, is unchanged.`);
    }
    return accepted({watch: this.view(definition.id, entry), continuity: old ? 'Replacement is active. Continuity between subscription scopes is not guaranteed.' : undefined});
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
      if (defaults.some(configured => this.subscriptionKey(configured) === this.subscriptionKey({...entry.options, server: entry.server}))) {
        entry.failure = 'could not start';
        await this.warn(entry, `MCP Events saved watch "${id}" conflicts with a configured subscription. Only the configured watch will start.`);
      } else await entry.start();
    }));
  }

  async restart(id: string): Promise<string> {
    const entry = this.watches.get(id);
    if (!entry) return `MCP Events watch "${id}" was not found. Run /mcp-events status to list watches.`;
    if (entry.watch && entry.watch.status !== 'stopped') return `MCP Events watch "${id}" is already running.`;
    if (entry.definition) {
      const current = this.currentOverride(entry);
      if (current && current !== id) return `MCP Events watch "${id}" was replaced. Run /mcp-events status to find the current watch.`;
      if (entry.definition.expiresAt !== undefined && entry.definition.expiresAt <= this.options.services.clock.now()) return `MCP Events watch "${id}" has expired. Start a new watch with a future expiry.`;
      entry.definition.phase = 'active';
      await this.state.saveWatch(definitionOf(entry.definition), entry.definition.configuredId);
    }
    await entry.start();
    if (entry.failure) return `MCP Events watch "${id}" could not start. ${entry.diagnostic ?? ''}`.trim();
    return `MCP Events watch "${id}" is ${entry.watch?.status === 'active' ? 'active' : 'starting'}.`;
  }

  async stopAll() {
    await Promise.all([...this.watches.keys()].map(id => this.stopWatch(id)));
    await this.closeConnections();
  }

  status(): string {
    const running = [...this.watches.values()].filter(entry => this.isRunning(entry)).length;
    const lines = [...this.watches].map(([id, entry]) => [
      `${id}: ${entry.starting ? 'starting' : entry.failure ?? entry.watch?.status ?? 'stopped'} — ${entry.server} / ${entry.name} (${entry.mode})`,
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
    for (const entry of this.watches.values()) { entry.accepting = false; entry.cancelExpiry?.(); }
    this.delivery.close();
    await this.closeConnections();
  }
}
