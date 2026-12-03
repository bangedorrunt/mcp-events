import {existsSync, mkdirSync, mkdtempSync, readFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {z} from 'zod';
import {
  coreVersion,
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
  /** Test clock, forwarded to the core store so claim-expiry tests advance
   * time deterministically instead of sleeping past real ceilings. */
  now?: () => Date;
};

type StoredObservation = {server: string; watch: string; observation: unknown};

declare const __MCP_EVENTS_VERSION__: string | undefined;

function adapterVersion(): string {
  return typeof __MCP_EVENTS_VERSION__ !== 'undefined' && __MCP_EVENTS_VERSION__
    ? __MCP_EVENTS_VERSION__
    : coreVersion();
}

// REVISION sits next to the module: plugins/mcp-events/dist/REVISION in bundles
// (stamped by scripts/write-revision.mjs), absent in src trees (vitest).
function coreRev(): string {
  try {
    const revPath = fileURLToPath(new URL('./REVISION', import.meta.url));
    if (existsSync(revPath)) return readFileSync(revPath, 'utf8').trim() || 'unknown';
  } catch { /* unknown revision */ }
  return 'unknown';
}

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
 * envelope and the watch record. The given dir is a seat: core places the store,
 * including the single load-marker, directly inside it (flat layout).
 */
export class SessionState {
  private store?: StateStore;
  private identities: WebhookIdentities = new WebhookIdentities(undefined);
  private persistence: 'memory' | 'persistent' | 'degraded';
  private persistenceWarning?: PersistenceWarning;
  private readonly onWarning?: SessionStateOptions['onWarning'];
  private readonly now: SessionStateOptions['now'];
  private readonly storeDir: string | undefined;
  private readonly limits: {maxItems: number; maxBytes: number};
  private initialized = false;
  private initPromise?: Promise<void>;

  constructor(path?: string, options: SessionStateOptions = {}) {
    this.onWarning = options.onWarning;
    this.now = options.now;
    this.limits = {
      maxItems: options.inbox?.maxItems ?? DEFAULT_INBOX_LIMITS.maxItems,
      maxBytes: options.inbox?.maxBytes ?? DEFAULT_INBOX_LIMITS.maxBytes,
    };
    this.persistence = path === undefined ? 'memory' : 'persistent';
    this.storeDir = path;
    if (path !== undefined) {
      try {
        this.identities = new WebhookIdentities(join(path, 'webhook-identities.json'));
      } catch (error) {
        this.identities = new WebhookIdentities(undefined);
        if (error instanceof EventsClientError) void this.degrade(error, 'read');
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
    const dir = this.storeDir ?? `${join(tmpdir(), `agy-mcp-state-${process.pid}-${Date.now()}`)}`;
    try {
      mkdirSync(dir, {recursive: true, mode: 0o700});
      const store = openStateStore({
        storeDir: dir,
        adapter: 'agy',
        ...(this.now === undefined ? {} : {now: this.now}),
        limits: {
          maxSeenIds: 512,
          maxPendingItems: this.limits.maxItems,
          maxPendingBytes: this.limits.maxBytes,
        },
      });
      await store.initialize();
      // Do not clobber a fallback store that accepted writes while init was in flight.
      if (!this.store) this.store = store;
      await this.store.writeLoadMarker({
        package: 'agy-mcp-events',
        version: adapterVersion(),
        rev: coreRev(),
        pid: process.pid,
        ppid: process.ppid,
        startedAt: new Date().toISOString(),
      });
    } catch (error) {
      const e = error instanceof EventsClientError ? error
        : new EventsClientError(ErrorCode.StateReadFailed, 'Could not open MCP Events state', {cause: error});
      await this.degrade(e, 'read');
    }
  }

  private static readonly TRANSIENT_SYSTEM_CODES = new Set([
    'EACCES', 'EPERM', 'EROFS', 'ENOSPC', 'EBUSY', 'ENOTEMPTY', 'EEXIST', 'ENOENT', 'EIO',
  ]);

  private async mutate<T>(fn: (store: StateStore) => Promise<T>): Promise<T | undefined> {
    try {
      return await fn(this.requireStore());
    } catch (error) {
      const wrapped = SessionState.toWriteError(error);
      if (!wrapped) throw error;
      await this.degrade(wrapped, 'write');
    }
    try { return await fn(this.requireStore()); } catch { /* degraded fallback also failed; drop */ }
    return undefined;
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
      this.store = openStateStore({storeDir: dir, adapter: 'agy'});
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

  /**
   * @internal The core store handle, for the Phase B delivery interpreter
   * (which owns store I/O). Undefined before initialize in memory mode.
   */
  get storeHandle(): StateStore | undefined {
    return this.store;
  }

  /**
   * @internal Resolve pending store ids to inbox observations for batch
   * rendering. Missing ids are skipped so a render never fails delivery.
   */
  resolveInbox(ids: readonly string[]): InboxItem[] {
    if (!this.store) return [];
    let pending: PendingItemV1[];
    try {
      pending = this.store.readPending().items;
    } catch {
      return [];
    }
    const byId = new Map(pending.map(item => [item.id, item] as const));
    const out: InboxItem[] = [];
    for (const id of ids) {
      const found = byId.get(id);
      if (found) out.push(toInboxItem(found));
    }
    return out;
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

  /**
   * Claim up to `max` unclaimed pending items so two bridges on one seat never
   * deliver the same item. Returns the core claim id covering the items, so the
   * caller can renew, release, and ack the exact claim (C2 fencing). Claims
   * expire via `ceilingMs` (agy delivery renews long-held claims).
   */
  async claimItems(owner: string, max: number, ceilingMs = 60_000): Promise<{items: ClaimedInboxItem[]; claimId: string | undefined}> {
    await this.initialize();
    try {
      const claimed = await this.mutate(async store => {
        const items = await store.claimPending({owner, max: Math.max(1, Math.floor(max)), ceilingMs});
        return {items: items.map(toClaimedItem), claimId: SessionState.claimForItems(store, owner, items)};
      });
      return claimed ?? {items: [], claimId: undefined};
    } catch (error) {
      if (!(error instanceof EventsClientError)) throw error;
      if (error.code !== ErrorCode.StateWriteFailed) throw error;
      await this.degrade(error, 'write');
      return {items: [], claimId: undefined};
    }
  }

  /** Find the live core claim owned by `owner` covering exactly these items. */
  private static claimForItems(store: StateStore, owner: string, items: PendingItemV1[]): string | undefined {
    if (items.length === 0) return undefined;
    const ids = items.map(i => i.id);
    return (store.readPending().inflight ?? [])
      .find(c => c.owner === owner && ids.every(id => c.itemIds.includes(id)))?.id;
  }

  /** Fenced renew of one owned claim; throws when it is unknown, stale, or foreign. */
  async renewClaim(owner: string, claimId: string): Promise<void> {
    await this.initialize();
    return this.mutate(store => store.renewClaim(owner, claimId).then(() => undefined));
  }

  /** Drop one claim without dropping its items (e.g. failed host send). A
   * foreign-owned claim is rejected instead of released. */
  async releaseClaim(claimId: string, owner?: string): Promise<boolean> {
    await this.initialize();
    return (await this.mutate(store => store.releaseClaim(claimId, owner))) ?? false;
  }

  /** Ack exactly the items of one live, owned claim; throws when the claim is unknown, stale, foreign, or does not cover an item. */
  async acknowledgeClaim(claimId: string, itemIds: readonly string[], owner: string): Promise<void> {
    await this.initialize();
    return this.mutate(store => store.acknowledgeClaim(claimId, {itemIds, owner}).then(() => undefined));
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
      if (error instanceof EventsClientError && error.code === ErrorCode.StateWriteFailed) void this.degrade(error, 'write');
      throw error;
    }
    return this.identities.get(key)!;
  }

  setWebhookIdentity(key: string, identity: WebhookIdentity) {
    try { this.identities.set(key, identity); }
    catch (error) {
      if (error instanceof EventsClientError && error.code === ErrorCode.StateWriteFailed) void this.degrade(error, 'write');
      throw error;
    }
  }

  rotateWebhookIdentity(key: string) {
    let rotated: ReturnType<WebhookIdentities['rotate']> | undefined;
    try { rotated = this.identities.rotate(key); }
    catch (error) {
      if (error instanceof EventsClientError && error.code === ErrorCode.StateWriteFailed) void this.degrade(error, 'write');
      throw error;
    }
    return rotated ?? this.identities.get(key)!;
  }

  async retainWebhookIdentities(keys: Iterable<string>): Promise<void> {
    await this.initialize();
    try { this.identities.retain(keys); }
    catch (error) {
      if (error instanceof EventsClientError && error.code === ErrorCode.StateWriteFailed) await this.degrade(error, 'write');
      throw error;
    }
  }

  /** Rebuilds the storeBeforeAck input accept() would use, so a degraded reseed keeps cursors and scoped seen marks. */
  private static reseedInput(item: PendingItemV1): Parameters<StateStore['storeBeforeAck']>[0] {
    const inbox = toInboxItem(item);
    const observation = inbox.observation;
    const eventId = observation.type === 'event' ? observation.event.eventId : undefined;
    return {
      watchKey: inbox.watch,
      observation: toStored(inbox) as never,
      ...(eventId !== undefined
        ? {seenEventId: eventId, ...(observation.type === 'event' && observation.event.cursor !== undefined ? {cursor: observation.event.cursor} : {})}
        : {}),
    };
  }

  private async degrade(error: EventsClientError, operation: PersistenceWarning['operation']) {
    // Capture the queued items first: the old store may never write again.
    let queued: PendingItemV1[] = [];
    try { queued = this.store?.readPending().items ?? []; } catch { queued = []; }
    try {
      const dir = mkdtempSync(join(tmpdir(), 'agy-mcp-state-'));
      const fallback = openStateStore({
        storeDir: dir,
        adapter: 'agy',
        limits: {
          maxSeenIds: 512,
          maxPendingItems: this.limits.maxItems,
          maxPendingBytes: this.limits.maxBytes,
        },
      });
      this.store = fallback;
      this.identities = new WebhookIdentities(undefined);
      try {
        await fallback.initialize();
        for (const item of queued) {
          try { await fallback.storeBeforeAck(SessionState.reseedInput(item)); }
          catch { /* keep whatever reseeded */ }
        }
      } catch { /* memory fallback also failed; keep whatever store is set */ }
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
