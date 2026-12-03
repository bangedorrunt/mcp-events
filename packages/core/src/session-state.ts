/*
 * Ported from pi-mcp-events (https://github.com/sanity-io/pi-mcp-events)
 * Copyright (c) 2026 Sanity AS
 * SPDX-License-Identifier: MIT
 *
 * Shared pi/claude session facade (bd-alfv0 step 6): the two adapters ran
 * identical SessionState copies differing only in adapter identity. The
 * fold speaks only messages + the interpreter, so the host state behind it
 * collapses to one class parameterized by identity. Adapters keep thin
 * subclasses that bake in their identity; all logic lives here.
 */
import {mkdirSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {ConsumerError, EventsClientError, EventsClientErrorCode as ErrorCode} from './errors.js';
import {type InboxItem, type CheckpointOptions, type InboxOptions} from './inbox.js';
import type {Observation} from './client.js';
import {openStateStore, scopedEventPendingId, scopedEventSeenKey, scopedGapPendingId, type StateStore} from './state/store.js';
import {degradeToTmpStore, type DegradedStoreItem} from './state/degrade.js';
import {pluginLoadMarker} from './load-marker.js';
import {WebhookIdentities} from './webhook-identities.js';
import {
  type AdapterId,
  type ObservationV1,
  type PendingItemV1,
  type WatchRecordV1,
} from './state/types.js';
import type {WatchDefinition} from './watch-definitions.js';

export type {InboxItem, InboxOptions, CheckpointOptions} from './inbox.js';
export type {WatchDefinition} from './watch-definitions.js';

/** Adapter identity: what used to differ between the pi/claude copies. */
export type SessionIdentity = {
  /** Load-marker package, e.g. 'pi-mcp-events'. */
  plugin: string;
  adapter: AdapterId;
  /** Pinned build rev for the v1 load marker (adapter dist REVISION). */
  rev: () => string;
};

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
  identity: SessionIdentity;
};

/** Store id for a mem item under the bare observation scheme, matching what
 *  storeBeforeAck assigns (scoped for events/gaps, random otherwise). */
function scopedIdOf(item: InboxItem): string | undefined {
  const obs: any = item.observation;
  if (obs?.type === 'event' && typeof obs.event?.eventId === 'string' && obs.event.eventId) {
    return scopedEventPendingId(item.watch, obs.event.eventId);
  }
  if (obs?.type === 'gap') return scopedGapPendingId(item.watch, obs.cursor ?? null);
  return undefined;
}
/** Degrade-migration form of a mem item (bare observations stay bare, so the
 *  tmp store assigns the same scoped ids the seat store did). */
function toDegradeItem(item: InboxItem): DegradedStoreItem {
  const obs: any = item.observation;
  const eventId = obs?.type === 'event' ? obs.event?.eventId as string | undefined : undefined;
  return {
    watchKey: item.watch,
    observation: item.observation as ObservationV1,
    ...(eventId === undefined ? {} : {seenEventId: eventId}),
  };
}
function toInboxItem(item: PendingItemV1): InboxItem {
  const obs: any = item.observation;
  if (obs && typeof obs.server === 'string' && typeof obs.watch === 'string' && 'observation' in obs) {
    return {server: obs.server, watch: obs.watch, observation: obs.observation as Observation};
  }
  return {server: item.watchKey, watch: item.watchKey, observation: obs as Observation};
}

export class SessionState {
  private store: StateStore | undefined;
  private identities: WebhookIdentities;
  private persistence: 'memory' | 'persistent' | 'degraded';
  private persistenceWarning?: PersistenceWarning;
  private readonly onWarning?: SessionStateOptions['onWarning'];
  private readonly identity: SessionIdentity;
  private readonly seatDir: string | undefined;
  private readonly maxItems: number;
  private memPending: InboxItem[] = [];
  private memCursors = new Map<string, string>();
  private memWatches = new Map<string, WatchDefinition>();
  private memOverrides: Record<string, string> = {};
  private memSeen = new Set<string>();
  private initialized = false;
  private initPromise?: Promise<void>;

  constructor(seatDir: string | undefined, options: SessionStateOptions) {
    this.onWarning = options.onWarning;
    this.identity = options.identity;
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
    // Always a store: seat dir when configured, else a fresh tmp dir (the agy
    // shape). Delivery runs through the fold in every mode; only a total
    // failure to open any store leaves storeHandle undefined.
    const dir = this.seatDir ?? join(tmpdir(), `${this.identity.adapter}-mcp-state-${process.pid}-${Date.now()}`);
    try {
      mkdirSync(dir, {recursive: true, mode: 0o755});
      this.store = openStateStore({storeDir: dir, adapter: this.identity.adapter});
      await this.store.initialize();
      if (this.seatDir) {
        this.identities = new WebhookIdentities(join(this.seatDir, 'webhook-identities.json'));
      }
      this.loadCache();
      await this.stamp();
    } catch (error) {
      // Defects fail loudly; only known store errors degrade to memory.
      if (error instanceof TypeError || error instanceof RangeError
        || error instanceof ReferenceError || error instanceof SyntaxError) throw error;
      const e = error instanceof EventsClientError ? error
        : new EventsClientError(ErrorCode.StateReadFailed, 'Could not open MCP Events state', {cause: error});
      await this.degrade(e, 'read');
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
    } catch (error) { await this.handleWrite(error); }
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
    } catch (error) { await this.handleWrite(error); }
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
   * rendering. Prefers the mem mirror (full fidelity: server survives the
   * round trip, exactly as the old leaseInbox did) and falls back to the
   * store for items the mirror no longer has. Missing ids are skipped so a
   * render never fails delivery.
   */
  resolveInbox(ids: readonly string[]): InboxItem[] {
    const mem = new Map<string, InboxItem>();
    for (const item of this.memPending) {
      const key = scopedIdOf(item);
      if (key !== undefined && !mem.has(key)) mem.set(key, item);
    }
    let pending: PendingItemV1[] = [];
    if (this.store) {
      try {
        pending = this.store.readPending().items;
      } catch {
        pending = [];
      }
    }
    const byId = new Map(pending.map(item => [item.id, item] as const));
    const out: InboxItem[] = [];
    for (const id of ids) {
      const found = mem.get(id);
      if (found) {
        out.push(found);
        continue;
      }
      const stored = byId.get(id);
      if (stored) out.push(toInboxItem(stored));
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
    if (this.store) {
      // One store write attempt; on failure degrade swaps in a tmp store
      // (migrating the mirror plus this item) and the write is retried once
      // there. A second failure leaves the item mem-only via the shared
      // append below.
      const attempt = async (): Promise<boolean> => {
        const result = await this.store!.storeBeforeAck({
          watchKey: item.watch,
          observation: item.observation as any,
          ...(eventId === undefined ? {} : {seenEventId: eventId}),
        });
        if (!result.duplicate) return true;
        markSeen(eventId);
        // Re-queue only when the duplicate is still pending in the store: a
        // delivered-and-acked replay must not come back.
        const stillPending = result.itemId !== undefined
          && this.store!.readPending().items.some(i => i.id === result.itemId);
        const pendingHas = this.memPending.some(p => p.watch === item.watch && (p.observation as any)?.event?.eventId === eventId);
        if (eventId && !pendingHas && stillPending) {
          this.memPending.push({server: item.server, watch: item.watch, observation: item.observation});
        }
        return false;
      };
      try {
        if (!(await attempt())) return;
      } catch (error) {
        await this.handleWrite(error, item);
        if (this.store) {
          try {
            if (!(await attempt())) return;
          } catch (error2) {
            await this.handleWrite(error2, item);
          }
        }
      }
    }
    markSeen(eventId);
    this.memPending.push({server: item.server, watch: item.watch, observation: item.observation});
    await this.stamp();
  }

  /** Re-mirror mem state from the store after the interpreter mutates it
   *  (ack/drop), so size/snapshot stay exact. Public for the delivery
   *  wrapper; the only other writer is accept, which appends directly.
   *  Items already mirrored keep their mem copy (full fidelity: server
   *  survives the round trip); only unknown store items go through the
   *  lossy bare-row fallback. */
  syncMemFromStore(): void {
    if (!this.store) return;
    const keep = new Map<string, InboxItem>();
    for (const item of this.memPending) {
      const key = scopedIdOf(item);
      if (key !== undefined && !keep.has(key)) keep.set(key, item);
    }
    this.memPending = this.store.readPending().items.map(item => keep.get(item.id) ?? toInboxItem(item));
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
    catch (error) { await this.handleWrite(error); }
  }
  async retainCursors(keys: Iterable<string>): Promise<void> {
    await this.initialize();
    const active = new Set(keys);
    for (const k of [...this.memCursors.keys()]) if (!active.has(k)) this.memCursors.delete(k);
    if (!this.store || this.persistence === 'degraded') return;
    try { await this.store.retainCursors(active); await this.stamp(); }
    catch (error) { await this.handleWrite(error); }
  }

  webhookIdentity(key: string) {
    try { this.identities.ensure(key); } catch (error) {
      // Sync context: defects must throw to the caller as before; only
      // store-write failures degrade (fire-and-forget, degrade never throws).
      if (error instanceof EventsClientError && error.code === ErrorCode.StateWriteFailed) {
        void this.degrade(error, 'write');
      } else throw error;
    }
    return this.identities.get(key)!;
  }
  async retainWebhookIdentities(keys: Iterable<string>): Promise<void> {
    await this.initialize();
    try { this.identities.retain(keys); await this.stamp(); } catch (error) { await this.handleWrite(error); }
  }

  private async stamp() {
    if (!this.store || this.persistence !== 'persistent') return;
    try { await this.store.writeLoadMarker({...pluginLoadMarker(this.identity.plugin, this.identity.adapter, this.identity.rev()), pid: process.pid, ppid: process.ppid, startedAt: new Date().toISOString()} as any); } catch {}
  }

  private async handleWrite(error: unknown, extra?: InboxItem): Promise<void> {
    if (!(error instanceof EventsClientError) || error.code !== ErrorCode.StateWriteFailed) throw error;
    await this.degrade(error, 'write', extra);
  }

  /** Delivery-fold report that the store is unavailable: degrade, preserving
   *  the in-memory delivery promise. Idempotent: later calls are no-ops once
   *  degraded, exactly like repeated failed writes. */
  async noteStoreUnavailable(message: string): Promise<void> {
    if (this.persistence === 'degraded') return;
    await this.degrade(new EventsClientError(ErrorCode.StateWriteFailed, message), 'write');
  }

  /**
   * Degrade to memory delivery. Best-effort swap to a fresh tmp store, with
   * the mem mirror (plus any in-flight item) migrated into it, so delivery
   * keeps flowing through the fold with the same batching and fencing.
   * Items already acknowledged are gone from the mirror and never migrate;
   * items the broken store still holds redeliver after restart (window-only
   * repeat, just as after a crash). Total failure leaves the store
   * undefined and delivery stalls until restart. Never throws.
   */
  private async degrade(error: EventsClientError, operation: PersistenceWarning['operation'], extra?: InboxItem): Promise<void> {
    this.persistence = 'degraded';
    const reason = operation === 'read'
      ? 'MCP Events could not restore saved state. Some pending events or resume progress may be unavailable.'
      : 'MCP Events could not save state.';
    this.persistenceWarning = Object.freeze({
      code: 'PERSISTENCE_UNAVAILABLE', operation, error,
      message: `${reason} Event delivery will continue in memory for this session. New progress will not be saved; restarting may lose pending events or repeat earlier ones. Check the event state files and storage access before the next session.`,
    });
    try { void Promise.resolve(this.onWarning?.(this.persistenceWarning)).catch(() => {}); } catch {}
    const swapped = await degradeToTmpStore(this.identity.adapter, [...this.memPending, ...(extra === undefined ? [] : [extra])].map(toDegradeItem));
    this.store = swapped ?? undefined;
  }
}
