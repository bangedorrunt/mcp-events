import {copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, renameSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {z} from 'zod';
import {
  EventsClientError,
  EventsClientErrorCode as ErrorCode,
  limitExceeded,
  openStateStore,
  type Observation,
  type PendingItemV1,
  type StateStore,
  type WatchRecordV1,
} from '@mcp-events/core';
import {WebhookIdentities, type WebhookIdentity} from './webhook-identities.js';

export const DEFAULT_INBOX_LIMITS = {
  maxItems: 1000,
  maxBytes: 4 * 1024 * 1024,
} as const;

export type InboxItem = {server: string; watch: string; observation: Observation};
/** Inbox item with its durable core pending id (for claim/acknowledge). */
export type ClaimedInboxItem = InboxItem & {id: string};
export type InboxOptions = {maxItems?: number; maxBytes?: number};

export const watchDefinition = z.strictObject({
  id: z.string().min(1),
  server: z.string().min(1),
  name: z.string().min(1),
  arguments: z.record(z.string(), z.json()),
  mode: z.enum(['poll', 'push', 'webhook']),
  payload: z.enum(['full', 'hint']).optional(),
  replaces: z.string().min(1).optional(),
  configuredId: z.string().min(1).optional(),
  maxEvents: z.number().int().positive().optional(),
  maxAgeMs: z.number().int().nonnegative().optional(),
  ttlMs: z.number().int().positive().nullable().optional(),
  durationMs: z.number().int().positive().optional(),
  expiresAt: z.number().int().nonnegative().max(8.64e15).optional(),
  phase: z.enum(['active', 'catching-up', 'stopped', 'expired']),
  warning: z.string().optional(),
}).refine(value => value.replaces !== value.id, 'A watch cannot replace itself');

export type WatchDefinition = z.infer<typeof watchDefinition>;

export type PersistenceWarning = Readonly<{
  code: 'PERSISTENCE_UNAVAILABLE';
  operation: 'read' | 'write';
  message: string;
  error: EventsClientError;
}>;

export type SessionStateOptions = {
  inbox?: InboxOptions;
  onWarning?: (warning: PersistenceWarning) => void | Promise<void>;
};

type StoredObservation = {server: string; watch: string; observation: unknown};

function toStored(item: InboxItem): StoredObservation {
  return {server: item.server, watch: item.watch, observation: item.observation};
}

function toInboxItem(item: PendingItemV1): InboxItem {
  const obs = item.observation as unknown as StoredObservation | Observation;
  if (obs && typeof obs === 'object' && typeof (obs as StoredObservation).server === 'string'
    && typeof (obs as StoredObservation).watch === 'string' && 'observation' in obs) {
    const stored = obs as StoredObservation;
    return {server: stored.server, watch: stored.watch, observation: stored.observation as Observation};
  }
  return {server: item.watchKey, watch: item.watchKey, observation: obs as Observation};
}

function toClaimedItem(item: PendingItemV1): ClaimedInboxItem {
  return {...toInboxItem(item), id: item.id};
}

function toWatchRecord(value: WatchDefinition, status: WatchRecordV1['status']): WatchRecordV1 {
  return {
    ...value,
    sessionDelivery: 'queue',
    status,
  } as WatchRecordV1;
}

function fromWatchRecord(record: WatchRecordV1): WatchDefinition {
  const extra = record as unknown as Record<string, unknown>;
  return watchDefinition.parse({
    id: record.id,
    server: record.server,
    name: record.name,
    arguments: record.arguments,
    mode: record.mode,
    ...(record.payload === undefined ? {} : {payload: record.payload}),
    ...(record.replaces === undefined ? {} : {replaces: record.replaces}),
    ...(record.configuredId === undefined ? {} : {configuredId: record.configuredId}),
    ...(record.maxEvents === undefined ? {} : {maxEvents: record.maxEvents}),
    ...(record.maxAgeMs === undefined ? {} : {maxAgeMs: record.maxAgeMs}),
    ...(record.ttlMs === undefined ? {} : {ttlMs: record.ttlMs}),
    ...(extra.durationMs === undefined ? {} : {durationMs: extra.durationMs}),
    ...(extra.expiresAt === undefined ? {} : {expiresAt: extra.expiresAt}),
    phase: record.phase,
    ...(record.warning === undefined ? {} : {warning: record.warning}),
  });
}

/**
 * Agy runtime state on the core v1 StateStore (seen+pending+cursors under one lock,
 * per-watch {cursor, seq}, pending.inflight claims). Same public shape as the legacy
 * file-per-conversation store it replaces; server/watch are recovered from the stored
 * envelope and the watch record.
 */
export class SessionState {
  private store?: StateStore;
  private identities: WebhookIdentities = new WebhookIdentities(undefined);
  private persistence: 'memory' | 'persistent' | 'degraded';
  private persistenceWarning?: PersistenceWarning;
  private readonly onWarning?: SessionStateOptions['onWarning'];
  private readonly stateDir?: string;
  private readonly limits: {maxItems: number; maxBytes: number};
  private initialized = false;
  private initPromise?: Promise<void>;

  constructor(path?: string, options: SessionStateOptions = {}) {
    this.onWarning = options.onWarning;
    this.limits = {
      maxItems: options.inbox?.maxItems ?? DEFAULT_INBOX_LIMITS.maxItems,
      maxBytes: options.inbox?.maxBytes ?? DEFAULT_INBOX_LIMITS.maxBytes,
    };
    this.persistence = path === undefined ? 'memory' : 'persistent';
    this.stateDir = path;
    if (path !== undefined) {
      try {
        this.identities = new WebhookIdentities(join(path, 'webhook-identities.json'));
      } catch (error) {
        this.identities = new WebhookIdentities(undefined);
        if (error instanceof EventsClientError) this.degrade(error, 'read');
        else throw error;
      }
    }
    void this.initialize().catch(() => {});
  }

  async initialize(): Promise<void> {
    // Check the promise first: the constructor kicks doInitialize, which sets
    // `initialized` synchronously long before the async work finishes.
    if (this.initPromise) return this.initPromise;
    if (this.initialized) return;
    this.initPromise = this.doInitialize();
    await this.initPromise;
  }

  private async doInitialize(): Promise<void> {
    this.initialized = true;
    const dir = this.stateDir ?? `${join(tmpdir(), `agy-mcp-state-${process.pid}-${Date.now()}`)}`;
    try {
      mkdirSync(dir, {recursive: true, mode: 0o700});
      const store = openStateStore({
        stateDir: dir,
        adapter: 'agy',
        limits: {
          maxSeenIds: 512,
          maxPendingItems: this.limits.maxItems,
          maxPendingBytes: this.limits.maxBytes,
        },
      });
      await store.initialize();
      // Do not clobber a fallback store that accepted writes while init was in flight.
      if (!this.store) this.store = store;
      this.migrateLegacy(dir);
    } catch (error) {
      const e = error instanceof EventsClientError ? error
        : new EventsClientError(ErrorCode.StateReadFailed, 'Could not open MCP Events state', {cause: error});
      this.degrade(e, 'read');
    }
  }

  /**
   * Best-effort upgrade from the legacy per-conversation files (<dir>.json,
   * <dir>.json.cursors.json, <dir>.json.watches.json, <dir>.json.webhooks.json).
   * Migrated files are renamed to *.migrated so a retry never duplicates.
   */
  private migrateLegacy(dir: string): void {
    if (!this.store || !this.stateDir || dir !== this.stateDir) return;
    const legacyBase = `${this.stateDir}.json`;
    if (!existsSync(legacyBase)) return;
    try {
      const raw = JSON.parse(readFileSync(legacyBase, 'utf8')) as {items?: InboxItem[]};
      const items = Array.isArray(raw.items) ? raw.items : [];
      const store = this.store;
      const migrate = (async () => {
        for (const item of items) {
          if (!item || typeof item.watch !== 'string' || !item.observation) continue;
          try {
            await store.storeBeforeAck({
              watchKey: item.watch,
              observation: toStored(item) as never,
              ...(item.observation.type === 'event'
                ? {seenEventId: item.observation.event.eventId, ...(item.observation.event.cursor !== undefined ? {cursor: item.observation.event.cursor} : {})}
                : {}),
            });
          } catch { /* best effort; keep the rest */ }
        }
        try {
          const cursors = JSON.parse(readFileSync(`${legacyBase}.cursors.json`, 'utf8')) as {cursors?: Array<[string, string]>};
          if (Array.isArray(cursors.cursors)) {
            for (const [key, cursor] of cursors.cursors) {
              if (typeof key === 'string' && typeof cursor === 'string') {
                try { await store.setCursor(key, cursor); } catch { /* best effort */ }
              }
            }
          }
        } catch { /* best effort */ }
        try {
          const watches = JSON.parse(readFileSync(`${legacyBase}.watches.json`, 'utf8')) as {watches?: WatchDefinition[]; overrides?: Record<string, string>};
          if (Array.isArray(watches.watches)) {
            const reverse = new Map<string, string>();
            for (const [configuredId, id] of Object.entries(watches.overrides ?? {})) reverse.set(id, configuredId);
            for (const watch of watches.watches) {
              try {
                const parsed = watchDefinition.parse(watch);
                await store.saveWatch(toWatchRecord({...parsed, configuredId: reverse.get(parsed.id) ?? parsed.configuredId}, 'active'));
              } catch { /* best effort */ }
            }
          }
        } catch { /* best effort */ }
        try {
          const from = `${legacyBase}.webhooks.json`;
          const to = join(dir, 'webhook-identities.json');
          if (existsSync(from) && !existsSync(to)) {
            copyFileSync(from, to);
            try { this.identities = new WebhookIdentities(to); } catch { /* best effort */ }
          }
        } catch { /* best effort */ }
      });
      void migrate().then(() => {
        for (const suffix of ['', '.cursors.json', '.watches.json', '.webhooks.json']) {
          try { if (existsSync(`${legacyBase}${suffix}`)) renameSync(`${legacyBase}${suffix}`, `${legacyBase}${suffix}.migrated`); } catch { /* ignore */ }
        }
      }).catch(() => {});
    } catch { /* ignore unreadable legacy state */ }
  }

  private static readonly TRANSIENT_SYSTEM_CODES = new Set([
    'EACCES', 'EPERM', 'EROFS', 'ENOSPC', 'EBUSY', 'ENOTEMPTY', 'EEXIST', 'ENOENT', 'EIO',
  ]);

  private async mutate(fn: (store: StateStore) => Promise<void>): Promise<void> {
    try {
      await fn(this.requireStore());
      return;
    } catch (error) {
      const wrapped = SessionState.toWriteError(error);
      if (!wrapped) throw error;
      this.degrade(wrapped, 'write');
    }
    try { await fn(this.requireStore()); } catch { /* degraded fallback also failed; drop */ }
  }

  /** Core usually wraps IO failures, but lock/file syscalls can surface raw system errors. */
  private static toWriteError(error: unknown): EventsClientError | undefined {
    if (error instanceof EventsClientError) {
      return error.code === ErrorCode.StateWriteFailed ? error : undefined;
    }
    const code = (error as {code?: unknown})?.code;
    if (typeof code === 'string' && SessionState.TRANSIENT_SYSTEM_CODES.has(code)) {
      return new EventsClientError(ErrorCode.StateWriteFailed, 'Could not save MCP Events state', {cause: error});
    }
    return undefined;
  }

  private requireStore(): StateStore {
    if (!this.store) {
      const dir = mkdtempSync(join(tmpdir(), 'agy-mcp-state-'));
      this.store = openStateStore({stateDir: dir, adapter: 'agy'});
      void this.store.initialize().catch(() => {});
    }
    return this.store;
  }

  get watches(): WatchDefinition[] {
    if (!this.store) return [];
    return this.store.readWatches().watches.map(record => {
      try { return fromWatchRecord(record); } catch { return undefined; }
    }).filter((w): w is WatchDefinition => w !== undefined);
  }

  get configuredOverrides(): Record<string, string> {
    if (!this.store) return {};
    const overrides: Record<string, string> = {};
    for (const record of this.store.readWatches().watches) {
      if (record.configuredId) overrides[record.configuredId] = record.id;
    }
    return overrides;
  }

  async saveWatch(value: WatchDefinition, configuredId?: string, maxEntries = 512): Promise<void> {
    await this.initialize();
    const parsed = watchDefinition.parse(value);
    const store = this.requireStore();
    const existing = store.readWatches().watches;
    const statusById = new Map(existing.map(w => [w.id, w.status] as const));
    const values = new Map(existing.map(w => [w.id, w]));
    const record = toWatchRecord({...parsed, configuredId: configuredId ?? parsed.configuredId}, statusById.get(parsed.id) ?? 'active');
    values.set(record.id, record);
    const overrideTargets = new Map<string, string>();
    for (const w of values.values()) {
      if (w.configuredId && !overrideTargets.has(w.configuredId)) overrideTargets.set(w.configuredId, w.id);
    }
    const protectedIds = new Set<string>([
      record.id,
      ...overrideTargets.values(),
      ...[...values.values()].flatMap(w => (w as unknown as {replaces?: string}).replaces ? [(w as unknown as {replaces?: string}).replaces!] : []),
    ]);
    const removable = [...values.values()].filter(w => ['stopped', 'expired'].includes(w.phase) && !protectedIds.has(w.id));
    const limit = Math.max(0, Math.min(512, maxEntries));
    {
      const evicted: string[] = [];
      while (values.size > limit) {
        const victim = removable.shift();
        if (!victim) throw limitExceeded('maxEntries', limit);
        values.delete(victim.id);
        evicted.push(victim.id);
      }
      if (values.has(record.id)) await this.mutate(store => store.saveWatch(values.get(record.id)!));
      for (const id of evicted) {
        if (!existing.some(w => w.id === id)) continue;
        await this.mutate(store => store.removeWatch(id));
      }
    }
  }

  async removeWatch(id: string): Promise<void> {
    await this.initialize();
    return this.mutate(store => store.removeWatch(id));
  }

  get mode() { return this.persistence; }
  get warning() { return this.persistenceWarning; }
  get size() {
    if (!this.store) return 0;
    return this.store.readPending().items.length;
  }

  snapshot(): readonly InboxItem[] {
    if (!this.store) return [];
    return this.store.readPending().items.map(toInboxItem);
  }

  async accept(item: InboxItem): Promise<void> {
    await this.initialize();
    const observation = item.observation;
    const eventId = observation.type === 'event' ? observation.event.eventId : undefined;
    return this.mutate(store => store.storeBeforeAck({
      watchKey: item.watch,
      observation: toStored(item) as never,
      ...(eventId !== undefined
        ? {seenEventId: eventId, ...(observation.type === 'event' && observation.event.cursor !== undefined ? {cursor: observation.event.cursor} : {})}
        : {}),
    }).then(() => undefined));
  }

  async acknowledge(count: number): Promise<void> {
    await this.initialize();
    const items = this.requireStore().readPending().items;
    if (!Number.isInteger(count) || count < 0 || count > items.length) {
      throw new EventsClientError(ErrorCode.InvalidOptions, 'Inbox acknowledgement must be a valid prefix count');
    }
    if (count === 0) return;
    await this.acknowledgeItems(items.slice(0, count).map(i => i.id));
  }

  async acknowledgeRange(start: number, count: number): Promise<void> {
    await this.initialize();
    const items = this.requireStore().readPending().items;
    if (!Number.isInteger(start) || start < 0 || !Number.isInteger(count) || count < 0 || start + count > items.length) {
      throw new EventsClientError(ErrorCode.InvalidOptions, 'Inbox acknowledgement range must be within queued items');
    }
    if (count === 0) return;
    await this.acknowledgeItems(items.slice(start, start + count).map(i => i.id));
  }

  async acknowledgeItems(ids: readonly string[]): Promise<void> {
    await this.initialize();
    if (ids.length === 0) return;
    return this.mutate(store => store.acknowledgePending(ids));
  }

  /**
   * Claim up to `max` unclaimed pending items so two bridges on one seat never
   * deliver the same item. Claims expire via `ceilingMs` (default 60s core-side
   * is 10 minutes; agy delivery renews long-held claims).
   */
  /** Live core-claimed item ids for `owner` (mirrors core staleness by ceiling). */
  claimedIds(owner: string, ceilingMs = 60_000): string[] {
    if (!this.store) return [];
    const out: string[] = [];
    const now = Date.now();
    for (const claim of this.store.readPending().inflight ?? []) {
      if (claim.owner !== owner) continue;
      const age = now - Date.parse(claim.claimedAt);
      if (!Number.isFinite(age) || age <= ceilingMs) out.push(...claim.itemIds);
    }
    return out;
  }

  async claimItems(owner: string, max: number, ceilingMs = 60_000): Promise<ClaimedInboxItem[]> {
    await this.initialize();
    try {
      const claimed = await this.requireStore().claimPending({owner, max: Math.max(1, Math.floor(max)), ceilingMs});
      return claimed.map(toClaimedItem);
    } catch (error) {
      if (!(error instanceof EventsClientError)) throw error;
      if (error.code !== ErrorCode.StateWriteFailed) throw error;
      this.degrade(error, 'write');
      return [];
    }
  }

  async renewOwner(owner: string): Promise<void> {
    await this.initialize();
    if (!this.store) return;
    try { await this.store.renewClaim(owner); } catch { /* best effort */ }
  }

  getCursor(key: string): string | null {
    if (!this.store) return null;
    return this.store.getCursor(key);
  }

  async setCursor(key: string, cursor: string | null): Promise<void> {
    await this.initialize();
    if (typeof key !== 'string' || !key || (typeof cursor !== 'string' && cursor !== null)) {
      throw new EventsClientError(ErrorCode.InvalidOptions, 'A checkpoint requires a key and a string or null cursor');
    }
    return this.mutate(store => store.setCursor(key, cursor));
  }

  async retainCursors(keys: Iterable<string>): Promise<void> {
    await this.initialize();
    return this.mutate(store => store.retainCursors(keys));
  }

  hasDelivered(eventId: string): boolean {
    if (!this.store) return false;
    return this.store.hasDelivered(eventId);
  }

  async markDelivered(eventId: string): Promise<void> {
    await this.initialize();
    return this.mutate(store => store.markDelivered(eventId));
  }

  async reloadCheckpoints(): Promise<void> {
    await this.initialize();
    if (!this.store) return;
    try { await this.store.reloadCheckpoints(); } catch { /* best effort */ }
  }

  lockCheckpoints(): () => void {
    return () => {};
  }

  async flushCheckpoints(): Promise<void> {
    await this.initialize();
    if (!this.store) return;
    try { await this.store.flushCheckpoints(); } catch { /* best effort */ }
  }

  webhookIdentity(key: string) {
    try { this.identities.ensure(key); }
    catch (error) {
      if (error instanceof EventsClientError && error.code === ErrorCode.StateWriteFailed) this.degrade(error, 'write');
      throw error;
    }
    return this.identities.get(key)!;
  }

  setWebhookIdentity(key: string, identity: WebhookIdentity) {
    try { this.identities.set(key, identity); }
    catch (error) {
      if (error instanceof EventsClientError && error.code === ErrorCode.StateWriteFailed) this.degrade(error, 'write');
      throw error;
    }
  }

  rotateWebhookIdentity(key: string) {
    let rotated: ReturnType<WebhookIdentities['rotate']> | undefined;
    try { rotated = this.identities.rotate(key); }
    catch (error) {
      if (error instanceof EventsClientError && error.code === ErrorCode.StateWriteFailed) this.degrade(error, 'write');
      throw error;
    }
    return rotated ?? this.identities.get(key)!;
  }

  async retainWebhookIdentities(keys: Iterable<string>): Promise<void> {
    await this.initialize();
    try { this.identities.retain(keys); }
    catch (error) {
      if (error instanceof EventsClientError && error.code === ErrorCode.StateWriteFailed) this.degrade(error, 'write');
      throw error;
    }
  }

  private degrade(error: EventsClientError, operation: PersistenceWarning['operation']) {
    // Swap to a fresh memory-backed core store so delivery keeps working in memory.
    try {
      const dir = mkdtempSync(join(tmpdir(), 'agy-mcp-state-'));
      const fallback = openStateStore({stateDir: dir, adapter: 'agy'});
      void fallback.initialize().catch(() => {});
      this.store = fallback;
      this.identities = new WebhookIdentities(undefined);
    } catch { /* keep whatever store is set */ }
    if (this.persistence === 'degraded') {
      try { void Promise.resolve(this.onWarning?.(this.persistenceWarning!)).catch(() => {}); } catch {}
      return;
    }
    this.persistence = 'degraded';
    const reason = operation === 'read'
      ? 'MCP Events could not restore saved state. Some pending events or resume progress may be unavailable.'
      : 'MCP Events could not save state.';
    this.persistenceWarning = Object.freeze({
      code: 'PERSISTENCE_UNAVAILABLE',
      operation,
      error,
      message: `${reason} Event delivery will continue in memory for this session. New progress will not be saved; restarting may lose pending events or repeat earlier ones. Check the event state files and storage access before the next session.`,
    });
    try { void Promise.resolve(this.onWarning?.(this.persistenceWarning!)).catch(() => {}); } catch {}
  }
}
