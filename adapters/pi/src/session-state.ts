import {mkdirSync} from 'node:fs';
import {join} from 'node:path';
import {
  ConsumerError, EventsClientError, EventsClientErrorCode as ErrorCode,
  WebhookIdentities, openStateStore, pluginLoadMarker, scopedEventPendingId, scopedEventSeenKey, scopedGapPendingId,
  type Observation, type StateStore, type PendingItemV1, type WatchRecordV1,
} from '@mcp-events/core';

import type {WatchDefinition} from './watch-definitions.js';
import {coreRev} from './load-marker.js';

export type {WatchDefinition};
export type InboxItem = {server: string; watch: string; observation: Observation};
export type InboxOptions = {maxItems?: number; maxBytes?: number};
export type CheckpointOptions = {maxEntries?: number; maxBytes?: number};
export type PersistenceWarning = Readonly<{
  code: 'PERSISTENCE_UNAVAILABLE';
  operation: 'read' | 'write';
  message: string;
  error: EventsClientError;
}>;
export type SessionStateOptions = {
  inbox?: InboxOptions;
  checkpoints?: CheckpointOptions;
  onWarning?: (warning: PersistenceWarning) => void | Promise<void>;
};

type StoredInbox = {server: string; watch: string; observation: any};
function toInboxItem(item: PendingItemV1): InboxItem {
  const obs: any = item.observation;
  if (obs && typeof obs.server === 'string' && typeof obs.watch === 'string' && 'observation' in obs) {
    return {server: obs.server, watch: obs.watch, observation: obs.observation as Observation};
  }
  return {server: item.watchKey, watch: item.watchKey, observation: obs as Observation};
}
function toStored(item: InboxItem): StoredInbox { return {server: item.server, watch: item.watch, observation: item.observation}; }

/** Scoped store id for a mem item, matching what storeBeforeAck writes. */
function memScopedId(item: InboxItem): string | undefined {
  const obs: any = item.observation;
  if (obs?.type === 'event' && typeof obs.event?.eventId === 'string' && obs.event.eventId) {
    return scopedEventPendingId(item.watch, obs.event.eventId);
  }
  if (obs?.type === 'gap') return scopedGapPendingId(item.watch, obs.cursor ?? null);
  return undefined;
}

export class SessionState {
  private store: StateStore | undefined;
  private identities: WebhookIdentities;
  private persistence: 'memory' | 'persistent' | 'degraded';
  private persistenceWarning?: PersistenceWarning;
  private readonly onWarning?: SessionStateOptions['onWarning'];
  private readonly seatDir: string | undefined;
  private readonly maxItems: number;
  private memPending: InboxItem[] = [];
  private memCursors = new Map<string, string>();
  private memWatches = new Map<string, WatchDefinition>();
  private memOverrides: Record<string, string> = {};
  private memSeen = new Set<string>();
  private initialized = false;
  private initPromise?: Promise<void>;

  constructor(seatDir?: string, options: SessionStateOptions = {}) {
    this.onWarning = options.onWarning;
    this.maxItems = options.inbox?.maxItems ?? 100;
    this.identities = new WebhookIdentities(undefined, options.checkpoints);
    this.persistence = seatDir === undefined ? 'memory' : 'persistent';
    this.seatDir = seatDir;
  }

  async initialize(): Promise<void> {
    if (this.initialized) return;
    if (this.initPromise) return this.initPromise;
    this.initPromise = this.doInitialize();
    await this.initPromise;
  }
  private async doInitialize(): Promise<void> {
    this.initialized = true;
    if (!this.seatDir) return;
    try {
      mkdirSync(this.seatDir, {recursive: true, mode: 0o755});
      this.store = openStateStore({storeDir: this.seatDir, adapter: 'pi'});
      await this.store.initialize();
      this.identities = new WebhookIdentities(join(this.seatDir, 'webhook-identities.json'));
      this.loadCache();
      await this.stamp();
    } catch (error) {
      // Defects fail loudly; only known store errors degrade to memory.
      if (error instanceof TypeError || error instanceof RangeError
        || error instanceof ReferenceError || error instanceof SyntaxError) throw error;
      const e = error instanceof EventsClientError ? error
        : new EventsClientError(ErrorCode.StateReadFailed, 'Could not open MCP Events state', {cause: error});
      this.degrade(e, 'read');
    }
  }

  private loadCache() {
    if (!this.store) return;
    const watches = this.store.readWatches();
    this.memWatches.clear();
    for (const w of watches.watches) this.memWatches.set(w.id, w as unknown as WatchDefinition);
    this.memOverrides = {...(watches.overrides ?? {})};
    const cursors = this.store.readCursors();
    this.memCursors = new Map(Object.entries(cursors.cursors).map(([k, v]: [string, any]) => [k, typeof v === 'string' ? v : v?.cursor]).filter(([, v]) => typeof v === 'string') as [string, string][]);
    this.memPending = this.store.readPending().items.map(toInboxItem);
    const seen = this.store.readSeen();
    this.memSeen = new Set(seen.ids);
  }

  get watches(): WatchDefinition[] { return [...this.memWatches.values()].map(w => ({...w})); }
  get configuredOverrides(): Record<string, string> { return {...this.memOverrides}; }

  async saveWatch(value: WatchDefinition, configuredId?: string, _maxEntries?: number): Promise<void> {
    await this.initialize();
    this.memWatches.set(value.id, {...value});
    if (configuredId) this.memOverrides[configuredId] = value.id;
    if (!this.store || this.persistence === 'degraded') return;
    try {
      await this.store.saveWatch(value as unknown as WatchRecordV1);
      await this.store.saveWatchOverrides({...this.memOverrides});
      await this.stamp();
    } catch (error) { this.handleWrite(error); }
  }

  async removeWatch(id: string): Promise<void> {
    await this.initialize();
    this.memWatches.delete(id);
    for (const [k, v] of Object.entries(this.memOverrides)) if (v === id) delete this.memOverrides[k];
    if (!this.store || this.persistence === 'degraded') return;
    try {
      await this.store.removeWatch(id);
      await this.store.saveWatchOverrides({...this.memOverrides});
      await this.stamp();
    } catch (error) { this.handleWrite(error); }
  }

  get mode() { return this.persistence; }
  get warning() { return this.persistenceWarning; }
  get size() { return this.memPending.length; }
  snapshot(): readonly InboxItem[] { return this.memPending.map(i => ({server: i.server, watch: i.watch, observation: i.observation})); }

  /**
   * @internal The core store handle, for the Phase B delivery interpreter
   * (which owns store I/O). Undefined in memory/degraded mode, where the
   * wrapper delivers straight from the mem mirror instead.
   */
  get storeHandle(): StateStore | undefined {
    return this.store;
  }

  /**
   * @internal Resolve pending store ids to inbox observations for delivery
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
    const obs: any = item.observation;
    const eventId = obs?.type === 'event' ? obs.event?.eventId as string | undefined : undefined;
    // SEP-3415 dedupe is per subscription: scope the seen key by watch. A bare
    // legacy id still suppresses any watch until it ages out (core store
    // semantics for the upgrade window).
    const markSeen = (id: string | undefined) => { if (id !== undefined) this.memSeen.add(scopedEventSeenKey(item.watch, id)); };
    if (eventId !== undefined) {
      const seenKey = scopedEventSeenKey(item.watch, eventId);
      if (this.memSeen.has(seenKey) || this.memSeen.has(eventId)) return; // already delivered/seen
    }
    if (this.memPending.length >= this.maxItems) throw new ConsumerError(`MCP Events inbox is full (${this.maxItems} items); back off and retry`, {retryable: true});
    if (!this.store || this.persistence === 'degraded') {
      markSeen(eventId);
      this.memPending.push({server: item.server, watch: item.watch, observation: item.observation});
      return;
    }
    try {
      const result = await this.store.storeBeforeAck({
        watchKey: item.watch,
        observation: item.observation as any,
        ...(eventId === undefined ? {} : {seenEventId: eventId}),
      });
      if (result.duplicate) {
        markSeen(eventId);
        // Re-queue only when the duplicate is still pending in the store: a
        // delivered-and-acked replay must not come back.
        const stillPending = result.itemId !== undefined
          && this.store.readPending().items.some(i => i.id === result.itemId);
        const pendingHas = this.memPending.some(p => p.watch === item.watch && (p.observation as any)?.event?.eventId === eventId);
        if (eventId && !pendingHas && stillPending) {
          this.memPending.push({server: item.server, watch: item.watch, observation: item.observation});
        }
        return;
      }
      markSeen(eventId);
      this.memPending.push({server: item.server, watch: item.watch, observation: item.observation});
      await this.stamp();
    } catch (error) { this.handleWrite(error); }
  }

  /** Drop precisely these inbox items from the mem mirror (memory/degraded
   *  delivery only — the store path drops through the delivery fold).
   *  Crash windows replay at most the in-flight batch, never cursor 0. */
  async acknowledgeDropped(items: readonly InboxItem[]): Promise<void> {
    await this.initialize();
    if (!items.length) return;
    const eventDrop = new Set<string>();
    const blobNeed = new Map<string, number>();
    for (const item of items) {
      const obs: any = item.observation;
      const eventId = obs?.type === 'event' ? obs.event?.eventId as string | undefined : undefined;
      if (typeof eventId === 'string' && eventId) eventDrop.add(scopedEventPendingId(item.watch, eventId));
      else blobNeed.set(JSON.stringify(toStored(item)), (blobNeed.get(JSON.stringify(toStored(item))) ?? 0) + 1);
    }
    const keep: InboxItem[] = [];
    for (const ref of this.memPending) {
      const item = ref as InboxItem;
      const obs: any = item.observation;
      const eventId = obs?.type === 'event' ? obs.event?.eventId as string | undefined : undefined;
      if (typeof eventId === 'string' && eventId && eventDrop.has(scopedEventPendingId(item.watch, eventId))) {
        eventDrop.delete(scopedEventPendingId(item.watch, eventId));
        continue;
      }
      if (typeof eventId !== 'string' || !eventId) {
        const key = JSON.stringify(toStored(item));
        if ((blobNeed.get(key) ?? 0) > 0) {
          blobNeed.set(key, (blobNeed.get(key) ?? 1) - 1);
          continue;
        }
      }
      keep.push(item);
    }
    this.memPending = keep;
  }

  /** Re-mirror mem state from the store after the interpreter mutates it
   *  (ack/drop), so size/snapshot stay exact. Public for the delivery
   *  wrapper; the only other writer is accept, which appends directly. */
  syncMemFromStore(): void {
    if (!this.store) return;
    this.memPending = this.store.readPending().items.map(toInboxItem);
    const cursors = this.store.readCursors();
    const next = new Map<string, string>();
    for (const [k, v] of Object.entries(cursors.cursors)) {
      const c = (typeof v === 'string' ? v : (v as any)?.cursor) as unknown;
      if (typeof c === 'string') next.set(k, c);
    }
    this.memCursors = next;
    this.memSeen = new Set(this.store.readSeen().ids);
  }

  getCursor(key: string): string | null { return this.memCursors.get(key) ?? null; }
  async setCursor(key: string, cursor: string | null): Promise<void> {
    await this.initialize();
    if (cursor === null) this.memCursors.delete(key); else this.memCursors.set(key, cursor);
    if (!this.store || this.persistence === 'degraded') return;
    try { await this.store.setCursor(key, cursor); await this.stamp(); }
    catch (error) { this.handleWrite(error); }
  }
  async retainCursors(keys: Iterable<string>): Promise<void> {
    await this.initialize();
    const active = new Set(keys);
    for (const k of [...this.memCursors.keys()]) if (!active.has(k)) this.memCursors.delete(k);
    if (!this.store || this.persistence === 'degraded') return;
    try { await this.store.retainCursors(active); await this.stamp(); }
    catch (error) { this.handleWrite(error); }
  }

  webhookIdentity(key: string) {
    try { this.identities.ensure(key); } catch (error) { this.handleWrite(error); }
    return this.identities.get(key)!;
  }
  async retainWebhookIdentities(keys: Iterable<string>): Promise<void> {
    await this.initialize();
    try { this.identities.retain(keys); await this.stamp(); } catch (error) { this.handleWrite(error); }
  }

  private async stamp() {
    if (!this.store || this.persistence !== 'persistent') return;
    try { await this.store.writeLoadMarker({...pluginLoadMarker('pi-mcp-events', 'pi', coreRev()), pid: process.pid, ppid: process.ppid, startedAt: new Date().toISOString()} as any); } catch {}
  }

  private handleWrite(error: unknown) {
    if (!(error instanceof EventsClientError) || error.code !== ErrorCode.StateWriteFailed) throw error;
    this.degrade(error, 'write');
  }

  /** Delivery-fold report that the store is unavailable: degrade to memory,
   *  preserving the in-memory delivery promise. Idempotent: later calls are
   *  no-ops once degraded, exactly like repeated failed writes. */
  noteStoreUnavailable(message: string): void {
    if (this.persistence === 'degraded') return;
    this.degrade(new EventsClientError(ErrorCode.StateWriteFailed, message), 'write');
  }

  private degrade(error: EventsClientError, operation: PersistenceWarning['operation']) {
    this.store = undefined;
    this.persistence = 'degraded';
    const reason = operation === 'read'
      ? 'MCP Events could not restore saved state. Some pending events or resume progress may be unavailable.'
      : 'MCP Events could not save state.';
    this.persistenceWarning = Object.freeze({
      code: 'PERSISTENCE_UNAVAILABLE', operation, error,
      message: `${reason} Event delivery will continue in memory for this session. New progress will not be saved; restarting may lose pending events or repeat earlier ones. Check the event state files and storage access before the next session.`,
    });
    try { void Promise.resolve(this.onWarning?.(this.persistenceWarning)).catch(() => {}); } catch {}
  }
}
