// Portions adapted from @sanity-labs/pi-mcp-events (https://github.com/sanity-labs/pi-mcp-events),
// Copyright (c) Sanity.io, MIT License.

import {createHash, randomUUID} from 'node:crypto';
import {closeSync, existsSync, mkdirSync, openSync, readdirSync, readFileSync, realpathSync, renameSync, statSync, unlinkSync, writeFileSync} from 'node:fs';
import {homedir} from 'node:os';
import {dirname, join, resolve} from 'node:path';
import {z} from 'zod';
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
  statePaths,
  storeDirForSeat,
  type DeliveryMode,
  type EventsConfig,
  type Observation,
  type PayloadMode,
  type Watch,
  type WatchConfig,
} from '@mcp-events/core';
import {
  canonical,
  eventTime,
  SessionState,
  WebhookHub,
  type WatchDefinition,
} from '../state/index.js';
import {recordDelivery} from '../delivery-log.js';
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
  protectedStateBases?: ReadonlySet<string>;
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
  armExpiry?: () => void;
  timer?: NodeJS.Timeout;
  accepting?: boolean;
  stopped?: boolean;
  checkpointCursor?: (string | null) | undefined;
  warning?: string | undefined;
  watch?: Watch;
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
  private seatMode = false;
  closed = false;

  static exists(configPath: string): boolean {
    return existsSync(configPath);
  }

  constructor(private readonly options: ConversationManagerOptions) {
    this.conversationId = options.conversationId;
    this.configPath = options.configPath;
    this.config = readConfig(options.configPath);
    const directory = this.config.stateDir
      ? resolve(dirname(options.configPath), this.config.stateDir)
      : options.stateRoot;
    this.seatMode = Boolean(process.env.MCP_EVENTS_STATE_DIR?.trim());
    if (this.seatMode) {
      const sig = this.configSubscriptionSignature();
      this.stateDir = join(directory, `${sha256(`${options.configPath}\0seat\0${sig}`)}.seat`);
    } else {
      this.stateDir = join(directory, `${sha256(`${options.configPath}\0${options.conversationId}`)}.seat`);
    }
      this.adoptPriorSeat(directory, this.stateDir, options.protectedStateBases ?? new Set<string>());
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
      onChange: () => this.options.onChange?.(),
    });
    if (this.state.warning) {
      this.delivery.notice(`${this.state.warning.message} Event state: ${this.stateDir}`);
    }
    this.receiver = this.ensureWebhookReceiver();
  }

  private configSubscriptionSignature(): string {
    const ids = (this.config.watches ?? []).map(w => canonical([w.server, w.name, w.arguments, w.mode ?? null])).sort();
    return ids.length ? canonical(ids) : 'none';
  }

  /**
   * Adopt a prior conversation's v1 seat dir with the same subscription signature,
   * so a new conversation resumes cursors instead of replaying history. The winner
   * (highest cursor progress, then newest) is renamed to this conversation's dir;
   * same-signature losers are tombstoned. Live siblings stay protected.
   */
  private adoptPriorSeat(directory: string, mine: string, protectedBases: ReadonlySet<string>): void {
    if (existsSync(mine)) return;
    let entries: string[];
    try { entries = readdirSync(directory); } catch { return; }
    const scored: Array<{dir: string; sig: string | undefined; progress: number; mtimeMs: number}> = [];
    for (const name of entries) {
      if (!name.endsWith('.seat') || name.endsWith('.adopted')) continue;
      const full = join(directory, name);
      if (full === mine || protectedBases.has(full)) continue;
      let st;
      try { st = statSync(full); } catch { continue; }
      if (!st.isDirectory()) continue;
      const candidate = this.scoreSeatDir(full);
      if (candidate) scored.push(candidate);
    }
    if (scored.length === 0) return;
    const sigs = new Set(scored.map(c => c.sig).filter((v): v is string => v !== undefined));
    const related = sigs.size === 1 ? scored.filter(c => c.sig === [...sigs][0]) : [];
    if (related.length === 0) return;
    related.sort((a, b) => b.progress - a.progress || b.mtimeMs - a.mtimeMs);
    const winner = related[0]!;
    const losers = related.slice(1);
    try { renameSync(winner.dir, mine); } catch { return; }
    for (const loser of losers) {
      if (protectedBases.has(loser.dir)) continue;
      try { renameSync(loser.dir, loser.dir + '.adopted'); } catch { /* best effort */ }
    }
  }

  private seatStoreFile(dir: string, name: 'watches.json' | 'cursors.json'): string | undefined {
    // Canonical v1 paths from core (new layout keeps the store under state/);
    // tolerate a flat pre-layout seat.
    const paths = statePaths(storeDirForSeat(dir));
    const primary = name === 'watches.json' ? paths.watches : paths.cursors;
    for (const p of [primary, join(dir, name)]) {
      try {
        if (statSync(p).isFile()) return p;
      } catch { /* ignore */ }
    }
    return undefined;
  }

  private seatMtimeMs(dir: string): number {
    let mtimeMs = 0;
    const scan = (d: string, descend: boolean) => {
      let entries: string[];
      try {
        entries = readdirSync(d);
      } catch {
        return;
      }
      for (const name of entries) {
        if (name === 'locks' || name.endsWith('.adopted')) continue;
        const full = join(d, name);
        let st;
        try {
          st = statSync(full);
        } catch {
          continue;
        }
        if (st.isFile()) mtimeMs = Math.max(mtimeMs, st.mtimeMs);
        else if (st.isDirectory() && descend && name === 'state') scan(full, false);
      }
    };
    scan(dir, true);
    return mtimeMs;
  }

  private static readonly seatWatchesSchema = z.strictObject({
    watches: z.array(z.strictObject({
      server: z.unknown(),
      name: z.unknown(),
      arguments: z.unknown(),
      mode: z.unknown(),
    }).catchall(z.unknown())).optional(),
  }).catchall(z.unknown());

  private static readonly seatCursorsSchema = z.strictObject({
    cursors: z.record(z.string(), z.unknown()).optional(),
  }).catchall(z.unknown());

  private scoreSeatDir(dir: string): {dir: string; sig: string | undefined; progress: number; mtimeMs: number} | null {
    const watchesPath = this.seatStoreFile(dir, 'watches.json');
    if (!watchesPath) return null;
    let watchList: Array<{server?: unknown; name?: unknown; arguments?: unknown; mode?: unknown}>;
    try {
      const parsed = ConversationWatchManager.seatWatchesSchema.safeParse(
        JSON.parse(readFileSync(watchesPath, 'utf8')));
      if (!parsed.success) return null;
      watchList = parsed.data.watches ?? [];
    } catch {
      return null;
    }
    const ids = watchList.map(w => canonical([w.server, w.name, w.arguments, w.mode ?? null])).sort();
    const sig = ids.length ? canonical(ids) : undefined;
    let progress = 0;
    const mtimeMs = this.seatMtimeMs(dir);
    const cursorsPath = this.seatStoreFile(dir, 'cursors.json');
    if (cursorsPath) {
      try {
        const parsed = ConversationWatchManager.seatCursorsSchema.safeParse(
          JSON.parse(readFileSync(cursorsPath, 'utf8')));
        if (parsed.success) {
          for (const value of Object.values(parsed.data.cursors ?? {})) {
            const seq = typeof value === 'object' && value !== null ? (value as {seq?: unknown}).seq : Number(value);
            if (typeof seq === 'number' && Number.isFinite(seq)) progress = Math.max(progress, seq);
          }
        }
      } catch { /* ignore */ }
    }
    if (!sig && progress === 0) return null;
    return {dir, sig, progress, mtimeMs};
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
    return Boolean(entry.starting || (entry.watch && entry.watch.status !== 'stopped'));
  }

  private duplicate(value: {server: string; name: string; arguments: Record<string, unknown>; mode: DeliveryMode}) {
    const targetKey = this.subscriptionKey(value);
    return [...this.watches].find(([, entry]) => {
      if (!this.isRunning(entry)) return false;
      const mode = entry.mode ?? entry.options.mode;
      return this.subscriptionKey({server: entry.server, name: entry.name, arguments: entry.options.arguments, ...(mode !== undefined ? {mode} : {})}) === targetKey;
    });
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
        clearTimeout(entry.timer);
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
      status: entry.starting ? 'starting' : entry.failure ?? entry.watch?.status ?? 'stopped',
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
    clearTimeout(entry.timer);
    const def = this.define(id, entry);
    if (def.phase !== 'expired') def.phase = 'stopped';
    const current = this.currentOverride(entry);
    await this.save(entry, persistOverride && (current === undefined || current === id));
    await entry.watch?.stop();
    await entry.starting;
    await entry.watch?.stop();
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

    const expired = () => entry.definition?.expiresAt !== undefined && Date.now() >= entry.definition.expiresAt;

    const expire = async () => {
      await this.serializeEntry(entry, async () => {
        if (this.closed || entry.definition?.phase !== 'active') return;
        entry.accepting = false;
        await entry.watch?.stop();
        if (this.closed || entry.definition.phase !== 'active') return;
        await entry.start!();
      });
    };

    const armExpiry = () => {
      clearTimeout(entry.timer);
      if (entry.definition?.expiresAt === undefined || entry.definition.phase !== 'active') return;
      const remaining = entry.definition.expiresAt - Date.now();
      entry.timer = setTimeout(() => {
        if (expired()) {
          void expire().catch(() => this.warn(entry, `MCP Events watch "${configured.id}" could not finish expiry catch-up. Events may have been missed.`));
        } else {
          armExpiry();
        }
      }, Math.max(1, Math.min(remaining, 2 ** 31 - 1)));
      entry.timer.unref?.();
    };

    const accept = (catchingUp: boolean) => (observation: Observation) => {
      if (this.closed || !entry.accepting) throw new WatchRequestError('Watch stopped');
      if (observation.type === 'status') {
        if (observation.status === 'source-error') {
          entry.sourceDiagnostic = failureDiagnostic(observation.error);
          this.report(`MCP Events watch "${configured.id}": ${entry.sourceDiagnostic}`);
        }
        if (observation.status === 'webhook-delivery') {
          const diagnostic = webhookDiagnostic(observation.deliveryStatus);
          if (diagnostic && diagnostic !== entry.webhookDiagnostic) {
            this.report(`MCP Events watch "${configured.id}": ${diagnostic}`);
          }
          entry.webhookDiagnostic = diagnostic;
        }
        this.options.onChange?.();
        return;
      }
      if (observation.type === 'event' && entry.definition?.expiresAt !== undefined && eventTime(observation.event.timestamp) > entry.definition.expiresAt) {
        if (!catchingUp && !entry.warning) {
          this.warn(entry, `MCP Events watch "${configured.id}" ignored an event timestamped after expiry. Out-of-order events may leave replay incomplete.`);
        }
        return;
      }
      if (observation.type === 'gap') {
        this.warn(entry, `MCP Events watch "${configured.id}" reported a replay gap. Events may have been missed; delivery continues.`);
      }
      // Core storeBeforeAck persists seen+pending under one lock and drops duplicates by
      // event id, so the seat-wide dedup the lockCheckpoints dance used to do is atomic here.
      // The client awaits the returned promise (backpressure); do not fire-and-forget it.
      return (async () => {
        try {
          if (this.closed || !entry.accepting) return;
          await this.state.accept({server: configured.server, watch: configured.id, observation});
          if (observation.type === 'event') {
            recordDelivery({
              ts: observation.event.timestamp,
              watch: configured.id,
              name: observation.event.name,
              event_id: observation.event.eventId,
              cursor: observation.event.cursor ?? null,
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
          this.report(`MCP Events could not save an event for watch "${configured.id}". ${failureDiagnostic(error)}`);
        }
      })();
    };

    const launch = async () => {
      await entry.watch?.closed.catch(() => {});
      await this.stopping;
      if (this.closed) return;

      const catchingUp = expired() && entry.definition?.phase !== 'stopped';
      if (entry.definition?.phase === 'catching-up') {
        this.warn(entry, `MCP Events watch "${configured.id}" is resuming interrupted catch-up. Events may have been missed or repeated.`);
      }
      if (catchingUp && entry.definition) {
        entry.definition.phase = 'catching-up';
        await this.save(entry);
      }

      const restarting = entry.watch !== undefined || entry.failure !== undefined;
      entry.failure = undefined;
      entry.diagnostic = undefined;
      entry.sourceDiagnostic = undefined;
      entry.webhookDiagnostic = undefined;

      let client: EventsClient;
      try {
        const connected = this.connection(configured.server);
        await connected.ready;
        client = connected.client;
        if (restarting && !this.closed) await client.refresh();
      } catch (error) {
        entry.failure = 'connection failed';
        entry.diagnostic = failureDiagnostic(error);
        this.report(`MCP Events could not restore or start watch "${configured.id}". ${entry.diagnostic}${catchingUp ? ' Catch-up is incomplete; events may have been missed.' : ''}`);
        this.options.onChange?.();
        return;
      }

      if (this.closed || entry.stopped || entry.definition?.phase === 'stopped') return;

      await this.state.reloadCheckpoints().catch(() => {});
      let resolvedMode = entry.mode ?? configured.mode;
      if (!resolvedMode) {
        const desc = client.list().find(event => event.name === configured.name);
        if (!desc) {
          entry.failure = 'could not start';
          entry.diagnostic = 'The event is not in the current catalog. Check its name and refresh the catalog.';
          this.report(`MCP Events could not start watch "${configured.id}". ${entry.diagnostic}`);
          this.options.onChange?.();
          return;
        }
        try {
          resolvedMode = selectDeliveryMode(desc.delivery, {webhookConfigured: Boolean(this.config.webhook)});
        } catch (error) {
          entry.failure = 'could not start';
          entry.diagnostic = error instanceof Error ? error.message : failureDiagnostic(error);
          this.report(`MCP Events could not start watch "${configured.id}". ${entry.diagnostic}`);
          this.options.onChange?.();
          return;
        }
        entry.mode = resolvedMode;
        entry.options = {...entry.options, mode: resolvedMode};
      }

      const conflict = this.duplicate({
        server: configured.server,
        name: configured.name,
        arguments: configured.arguments,
        mode: resolvedMode,
      });
      if (conflict && conflict[1] !== entry) {
        entry.failure = 'could not start';
        this.warn(entry, `MCP Events watch "${configured.id}" conflicts with running watch "${conflict[0]}". Only the existing watch is running.`);
        this.options.onChange?.();
        return;
      }

      const key = this.identity({...configured, mode: resolvedMode});

      if (catchingUp && this.state.getCursor(key) === null) {
        let cleanup = '';
        if (resolvedMode === 'webhook') {
          try {
            await client.cleanupWebhook(configured, this.state.webhookIdentity(key));
          } catch (error) {
            cleanup = ` Webhook cleanup could not be confirmed. ${failureDiagnostic(error)}`;
          }
        }
        if (this.closed || entry.stopped) return;
        entry.definition!.phase = 'expired';
        this.warn(entry, `MCP Events watch "${configured.id}" expired. Replay is unavailable without a saved cursor; events may have been missed.${cleanup}`);
        this.options.onChange?.();
        return;
      }

      try {
        entry.accepting = true;
        const supported = client.list().find(event => event.name === configured.name)?.delivery ?? [];
        let replayMode: DeliveryMode = resolvedMode;
        if (catchingUp) {
          if (supported.includes('poll')) replayMode = 'poll';
          else if (supported.includes('push')) replayMode = 'push';
          else if (supported.includes('webhook')) replayMode = 'webhook';
        }
        const webhookIdentity = replayMode === 'webhook' ? this.state.webhookIdentity(key) : undefined;
        if (replayMode === 'webhook') await this.receiverPromise;
        const watch = client.watch(
          {
            name: configured.name,
            arguments: configured.arguments,
            mode: replayMode,
            webhookIdentity,
            rotateSecretOnRefresh: replayMode === 'webhook',
            onWebhookSecretRotated: replayMode === 'webhook'
              ? rotated => { this.state.setWebhookIdentity(key, rotated); }
              : undefined,
            cursor: this.state.getCursor(key),
            maxEvents: configured.maxEvents,
            maxAgeMs: configured.maxAgeMs,
            ttlMs: this.state.mode !== 'persistent' && configured.ttlMs === null ? undefined : configured.ttlMs,
          },
          accept(catchingUp),
          cursor => this.checkpointCursor(entry, key, cursor),
          catchingUp
            ? {until: entry.definition!.expiresAt!, maxPages: CATCH_UP_MAX_PAGES, maxMs: CATCH_UP_MAX_MS}
            : undefined,
        );
        entry.watch = watch;
        armExpiry();
        void watch.closed.catch(error => {
          if (this.closed || entry.watch !== watch) return;
          entry.diagnostic = failureDiagnostic(error);
          if (error instanceof EventsClientError && error.code === EventsClientErrorCode.UnsupportedEventSchema) {
            entry.failure = 'unsupported schema';
            this.report(`MCP Events watch "${configured.id}" stopped because its event schemas are unsupported or invalid. Check the server's event schemas.`);
          } else {
            entry.failure = 'failed';
            this.report(`MCP Events watch "${configured.id}" stopped. ${entry.diagnostic}`);
          }
          this.options.onChange?.();
        });

        if (catchingUp) {
          await watch.closed;
          if (!this.closed && resolvedMode === 'webhook' && replayMode !== 'webhook') {
            await client.cleanupWebhook(configured, this.state.webhookIdentity(key)).catch(() => {});
          }
          if (!this.closed && entry.definition?.phase === 'catching-up') {
            entry.definition.phase = 'expired';
            if (!watch.replayComplete) {
              this.warn(entry, `MCP Events watch "${configured.id}" expired. Bounded catch-up ended; completeness is unknown and events may have been missed.`);
            } else {
              await this.save(entry);
              this.report(`MCP Events watch "${configured.id}" expired. Available polling pages have been drained; accepted events remain queued for delivery.`);
            }
          }
        } else {
          await watch.ready;
          this.options.onChange?.();
        }
      } catch (error) {
        entry.failure = 'could not start';
        entry.diagnostic = failureDiagnostic(error);
        if (error instanceof EventsClientError && error.code === EventsClientErrorCode.UnsupportedEventSchema) {
          entry.failure = 'unsupported schema';
          this.report(`MCP Events could not start watch "${configured.id}" because its event schemas are unsupported or invalid. Check the server's event schemas.`);
        } else {
          this.report(`MCP Events could not start watch "${configured.id}". ${entry.diagnostic}`);
        }
        if (catchingUp) {
          this.warn(entry, `MCP Events watch "${configured.id}" catch-up failed. Events may have been missed; catch-up will be retried on resume.`);
        }
        this.options.onChange?.();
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
          old.armExpiry?.();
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
        const oldCursor = old.watch?.cursor ?? this.state.getCursor(oldKey);
        await this.state.setCursor(this.identity(this.configuredFrom(definition)), oldCursor);
      }

      const entry = this.register(this.configuredFrom(definition), definition);
      await entry.start!();
      if (entry.failure || entry.watch?.status !== 'active') {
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
        if (!this.closed && !entry.stopped && entry.watch?.status === 'active' && entry.definition.replaces) {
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
      if (entry.failure || entry.watch?.status !== 'active') {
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
      clearTimeout(entry.timer);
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
  relayDeferUntil: number;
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
        relayDeferUntil: 0,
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

    const protectedStateBases = new Set<string>();
    for (const other of this.conversations.values()) {
      if (other === record || !other.configPath) continue;
      protectedStateBases.add(join(this.stateRoot, `${sha256(`${other.configPath}\0${other.conversationId}`)}.seat`));
    }

    let manager: ConversationWatchManager;
    try {
      manager = new ConversationWatchManager({
        conversationId: record.conversationId,
        configPath: resolved.path,
        stateRoot: this.stateRoot,
        protectedStateBases,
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

    const deadline = Date.now() + waitMs;
    while (!this.closed && !signal?.aborted) {
      const now = Date.now();
      const candidates = [...this.conversations.values()].filter(
        record => record.conversationId !== 'default' && record.manager && !record.manager.closed,
      );
      let nextCooldownAt = Infinity;
      const eligible: ConversationRecord[] = [];
      for (const record of candidates) {
        if (record.relayDeferUntil > now) {
          if (record.relayDeferUntil < nextCooldownAt) nextCooldownAt = record.relayDeferUntil;
          continue;
        }
        eligible.push(record);
      }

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

      const remaining = deadline - Date.now();
      if (remaining <= 0) break;
      const sleepFor = Number.isFinite(nextCooldownAt)
        ? Math.max(1, Math.min(remaining, nextCooldownAt - Date.now()))
        : remaining;
      await new Promise<void>(resolveWait => {
        const done = () => {
          clearTimeout(timer);
          signal?.removeEventListener('abort', done);
          this.relayWaiters.delete(done);
          resolveWait();
        };
        const timer = setTimeout(done, sleepFor);
        signal?.addEventListener('abort', done, {once: true});
        this.relayWaiters.add(done);
      });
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
      record.relayDeferUntil = 0;
    } else if (ok && this.relayDeferCooldownMs > 0) {
      record.relayDeferUntil = Date.now() + this.relayDeferCooldownMs;
      const timer = setTimeout(() => {
        this.deferTimers.delete(timer);
        if (!this.closed) this.notifyChange();
      }, this.relayDeferCooldownMs);
      timer.unref();
      this.deferTimers.add(timer);
    }
    this.notifyChange();
    return {ok};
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
