import {existsSync} from 'node:fs';
import {randomUUID} from 'node:crypto';
import type {
  AdapterId, CursorsFileV1, LayoutV1, LoadMarkerV1, PendingFileV1, PendingItemV1,
  SeenFileV1, StateLimits, StoreBeforeAckInput, StoreBeforeAckResult,
  WatchRecordV1, WatchesFileV1, WebhooksFileV1,
} from './types.js';
import {DEFAULT_STATE_LIMITS} from './types.js';
import {ensureStateDir, readJsonFile, statePaths, writeJsonFileAtomic} from './fs.js';
import {acquireStateLock, type LockOptions} from './lock.js';
import {createSeenSet, type SeenSet} from './seen.js';
import {migrateLegacyState} from '../compat/migrate.js';

export interface OpenStateStoreOptions {
  stateDir: string;
  adapter: AdapterId;
  limits?: Partial<StateLimits>;
  lock?: LockOptions;
  deliveryLogPath?: string;
  now?: () => Date;
}

export interface StateStore {
  readonly stateDir: string;
  readonly adapter: AdapterId;
  initialize(): Promise<void>;
  readLayout(): LayoutV1 | undefined;
  readLoadMarker(): LoadMarkerV1 | undefined;
  readWatches(): WatchesFileV1;
  readCursors(): CursorsFileV1;
  readSeen(): SeenFileV1;
  readPending(): PendingFileV1;
  readWebhooks(): WebhooksFileV1 | undefined;
  writeLoadMarker(marker: Omit<LoadMarkerV1, 'v' | 'adapter' | 'stateDir'>): void;
  saveWatch(watch: WatchRecordV1): Promise<void>;
  removeWatch(watchKey: string): Promise<void>;
  getCursor(watchKey: string): string | null;
  setCursor(watchKey: string, cursor: string | null): Promise<void>;
  retainCursors(watchKeys: Iterable<string>): Promise<void>;
  hasDelivered(eventId: string): boolean;
  markDelivered(eventId: string): Promise<void>;
  storeBeforeAck(input: StoreBeforeAckInput): Promise<StoreBeforeAckResult>;
  acknowledgePending(itemIds: readonly string[]): Promise<void>;
  reloadCheckpoints(): Promise<void>;
  lockCheckpoints(): Promise<() => void>;
  flushCheckpoints(): Promise<void>;
  close(): Promise<void>;
}

function nowIso(now: () => Date) { return now().toISOString(); }

function asLayout(raw: unknown): LayoutV1 {
  const o = raw as any;
  if (!o || o.v !== 1 || typeof o.adapter !== 'string' || typeof o.stateDir !== 'string') throw new Error('InvalidState: layout.json');
  return o as LayoutV1;
}
function asWatches(raw: unknown): WatchesFileV1 {
  const o = raw as any;
  if (!o || o.v !== 1 || !Array.isArray(o.watches)) throw new Error('InvalidState: watches.json');
  return o as WatchesFileV1;
}
function asCursors(raw: unknown): CursorsFileV1 {
  const o = raw as any;
  if (!o || o.v !== 1 || typeof o.cursors !== 'object' || !o.cursors || Array.isArray(o.cursors)) throw new Error('InvalidState: cursors.json');
  return o as CursorsFileV1;
}
function asPending(raw: unknown): PendingFileV1 {
  const o = raw as any;
  if (!o || o.v !== 1 || !Array.isArray(o.items)) throw new Error('InvalidState: pending.json');
  return o as PendingFileV1;
}
function asWebhooks(raw: unknown): WebhooksFileV1 {
  const o = raw as any;
  if (!o || o.v !== 1 || !Array.isArray(o.identities)) throw new Error('InvalidState: webhooks.json');
  return o as WebhooksFileV1;
}
function asLoadMarker(raw: unknown): LoadMarkerV1 {
  const o = raw as any;
  if (!o || o.v !== 1 || typeof o.adapter !== 'string') throw new Error('InvalidState: load-marker.json');
  return o as LoadMarkerV1;
}

function pendingSizeBytes(items: PendingItemV1[]): number {
  return Buffer.byteLength(JSON.stringify(items), 'utf8');
}

class StateStoreImpl implements StateStore {
  readonly stateDir: string;
  readonly adapter: AdapterId;
  private readonly paths;
  private readonly limits: StateLimits;
  private readonly lockOpts: LockOptions;
  private readonly now: () => Date;
  private layout: LayoutV1 | undefined;
  private watches: WatchesFileV1 = {v: 1, watches: []};
  private cursors: CursorsFileV1 = {v: 1, cursors: {}};
  private seen: SeenSet = createSeenSet(DEFAULT_STATE_LIMITS.maxSeenIds);
  private pending: PendingFileV1 = {v: 1, items: []};
  private webhooks: WebhooksFileV1 | undefined;
  private loadMarker: LoadMarkerV1 | undefined;

  constructor(opts: OpenStateStoreOptions) {
    this.stateDir = opts.stateDir;
    this.adapter = opts.adapter;
    this.paths = statePaths(opts.stateDir);
    this.limits = {...DEFAULT_STATE_LIMITS, ...opts.limits};
    this.lockOpts = opts.lock ?? {};
    this.now = opts.now ?? (() => new Date());
  }

  private async withLock<T>(fn: () => T | Promise<T>): Promise<T> {
    const lock = await acquireStateLock(this.paths.lock, this.lockOpts);
    try { return await fn(); } finally { lock.release(); }
  }

  private loadAll() {
    this.layout = readJsonFile(this.paths.layout, {parse: asLayout});
    this.loadMarker = readJsonFile(this.paths.loadMarker, {parse: asLoadMarker});
    this.watches = readJsonFile(this.paths.watches, {parse: asWatches}) ?? {v: 1, watches: []};
    this.cursors = readJsonFile(this.paths.cursors, {parse: asCursors}) ?? {v: 1, cursors: {}};
    const seenFile = readJsonFile(this.paths.seen, {parse: (r) => {
      const o = r as any;
      if (!o || o.v !== 1 || !Array.isArray(o.ids)) throw new Error('InvalidState: seen.json');
      const max = typeof o.max === 'number' ? o.max : this.limits.maxSeenIds;
      return {v: 1, max, ids: o.ids.filter((x: any) => typeof x === 'string')} as SeenFileV1;
    }});
    this.seen = createSeenSet(seenFile?.max ?? this.limits.maxSeenIds, seenFile?.ids ?? []);
    this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: []};
    this.webhooks = readJsonFile(this.paths.webhooks, {parse: asWebhooks});
  }

  private writeSeen() { writeJsonFileAtomic(this.paths.seen, this.seen.toJSON()); }
  private writeCursors() { writeJsonFileAtomic(this.paths.cursors, this.cursors); }
  private writePending() { writeJsonFileAtomic(this.paths.pending, this.pending); }
  private writeWatches() { writeJsonFileAtomic(this.paths.watches, this.watches); }

  async initialize(): Promise<void> {
    ensureStateDir(this.stateDir);
    await migrateLegacyState({stateDir: this.stateDir, adapter: this.adapter, now: this.now});
    await this.withLock(() => {
      const existing = readJsonFile(this.paths.layout, {parse: asLayout});
      if (!existing) {
        const layout: LayoutV1 = {v: 1, adapter: this.adapter, stateDir: this.stateDir, createdAt: nowIso(this.now)};
        writeJsonFileAtomic(this.paths.layout, layout);
        this.layout = layout;
      }
      if (!existsSync(this.paths.watches)) writeJsonFileAtomic(this.paths.watches, {v: 1, watches: []});
      if (!existsSync(this.paths.cursors)) writeJsonFileAtomic(this.paths.cursors, {v: 1, cursors: {}});
      if (!existsSync(this.paths.seen)) writeJsonFileAtomic(this.paths.seen, {v: 1, max: this.limits.maxSeenIds, ids: []});
      if (!existsSync(this.paths.pending)) writeJsonFileAtomic(this.paths.pending, {v: 1, items: []});
      this.loadAll();
      this.rollForwardPendingCursors();
    });
  }

  readLayout() { return this.layout; }
  readLoadMarker() { return this.loadMarker; }
  readWatches() { return this.watches; }
  readCursors() { return this.cursors; }
  readSeen() { return this.seen.toJSON(); }
  readPending() { return this.pending; }
  readWebhooks() { return this.webhooks; }

  async writeLoadMarker(marker: Omit<LoadMarkerV1, 'v' | 'adapter' | 'stateDir'>): Promise<void> {
    const full: LoadMarkerV1 = {v: 1, adapter: this.adapter, stateDir: this.stateDir, ...marker};
    writeJsonFileAtomic(this.paths.loadMarker, full);
    this.loadMarker = full;
  }

  async saveWatch(watch: WatchRecordV1): Promise<void> {
    await this.withLock(() => {
      this.watches = readJsonFile(this.paths.watches, {parse: asWatches}) ?? {v: 1, watches: []};
      const idx = this.watches.watches.findIndex(w => w.id === watch.id);
      if (idx >= 0) this.watches.watches[idx] = watch; else this.watches.watches.push(watch);
      this.writeWatches();
    });
  }
  async removeWatch(watchKey: string): Promise<void> {
    await this.withLock(() => {
      this.watches = readJsonFile(this.paths.watches, {parse: asWatches}) ?? {v: 1, watches: []};
      this.watches.watches = this.watches.watches.filter(w => w.id !== watchKey);
      this.writeWatches();
    });
  }

  getCursor(watchKey: string): string | null { return this.cursors.cursors[watchKey] ?? null; }
  async setCursor(watchKey: string, cursor: string | null): Promise<void> {
    await this.withLock(() => {
      this.cursors = readJsonFile(this.paths.cursors, {parse: asCursors}) ?? {v: 1, cursors: {}};
      this.cursors.cursors[watchKey] = cursor;
      this.writeCursors();
    });
  }
  async retainCursors(watchKeys: Iterable<string>): Promise<void> {
    const keep = new Set(watchKeys);
    await this.withLock(() => {
      this.cursors = readJsonFile(this.paths.cursors, {parse: asCursors}) ?? {v: 1, cursors: {}};
      for (const k of Object.keys(this.cursors.cursors)) if (!keep.has(k)) delete this.cursors.cursors[k];
      this.writeCursors();
    });
  }

  hasDelivered(eventId: string): boolean { return this.seen.has(eventId); }
  async markDelivered(eventId: string): Promise<void> {
    await this.withLock(() => {
      this.reloadCheckpointsLocked();
      this.seen.mark(eventId);
      this.writeSeen();
    });
  }

  private reloadCheckpointsLocked() {
    const seenFile = readJsonFile(this.paths.seen, {parse: (r) => {
      const o = r as any;
      if (!o || o.v !== 1 || !Array.isArray(o.ids)) throw new Error('InvalidState: seen.json');
      const max = typeof o.max === 'number' ? o.max : this.limits.maxSeenIds;
      return {v: 1, max, ids: o.ids.filter((x: any) => typeof x === 'string')} as SeenFileV1;
    }});
    this.seen = createSeenSet(seenFile?.max ?? this.limits.maxSeenIds, seenFile?.ids ?? []);
    this.cursors = readJsonFile(this.paths.cursors, {parse: asCursors}) ?? {v: 1, cursors: {}};
    this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: []};
    this.rollForwardPendingCursors();
  }

  private rollForwardPendingCursors() {
    let changed = false;
    for (const item of this.pending.items) {
      if (item.cursor === undefined) continue;
      const prev = item.prevCursor ?? null;
      const cur = this.cursors.cursors[item.watchKey] ?? null;
      if (cur === prev) {
        this.cursors.cursors[item.watchKey] = item.cursor ?? null;
        changed = true;
      }
    }
    if (changed) this.writeCursors();
  }

  async storeBeforeAck(input: StoreBeforeAckInput): Promise<StoreBeforeAckResult> {
    return this.withLock(() => {
      this.reloadCheckpointsLocked();
      this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: []};
      if (input.seenEventId && this.seen.has(input.seenEventId)) {
        return {accepted: false, duplicate: true};
      }
      const itemId = input.observation.type === 'event'
        ? `event:${input.observation.event.eventId}`
        : input.observation.type === 'gap'
          ? `gap:${input.observation.cursor ?? 'none'}`
          : `obs:${randomUUID()}`;
      if (this.pending.items.some(i => i.id === itemId)) {
        return {accepted: false, duplicate: true, itemId};
      }
      const prevCursor = this.cursors.cursors[input.watchKey] ?? null;
      const item: PendingItemV1 = {
        id: itemId,
        watchKey: input.watchKey,
        observation: input.observation,
        enqueuedAt: nowIso(this.now),
        ...(input.cursor !== undefined ? {prevCursor, cursor: input.cursor} : {}),
      };
      const nextItems = [...this.pending.items, item];
      if (nextItems.length > this.limits.maxPendingItems) throw new Error(`LimitExceeded: maxPendingItems ${this.limits.maxPendingItems}`);
      if (pendingSizeBytes(nextItems) > this.limits.maxPendingBytes) throw new Error(`LimitExceeded: maxPendingBytes ${this.limits.maxPendingBytes}`);
      // Store-before-ack: persist seen+pending before cursor advance/ack
      if (input.seenEventId) this.seen.mark(input.seenEventId);
      this.pending = {v: 1, items: nextItems, ...(this.pending.inflight ? {inflight: this.pending.inflight} : {})};
      this.writePending();
      this.writeSeen();
      if (input.cursor !== undefined) {
        this.cursors.cursors[input.watchKey] = input.cursor;
        this.writeCursors();
      }
      return {accepted: true, duplicate: false, itemId};
    });
  }

  async acknowledgePending(itemIds: readonly string[]): Promise<void> {
    const drop = new Set(itemIds);
    await this.withLock(() => {
      this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: []};
      this.cursors = readJsonFile(this.paths.cursors, {parse: asCursors}) ?? {v: 1, cursors: {}};
      let cursorChanged = false;
      for (const item of this.pending.items) {
        if (!drop.has(item.id)) continue;
        if (item.cursor === undefined) continue;
        const prev = item.prevCursor ?? null;
        const cur = this.cursors.cursors[item.watchKey] ?? null;
        if (cur === prev) {
          this.cursors.cursors[item.watchKey] = item.cursor ?? null;
          cursorChanged = true;
        }
      }
      if (cursorChanged) this.writeCursors();
      this.pending.items = this.pending.items.filter(i => !drop.has(i.id));
      if (this.pending.inflight && this.pending.inflight.itemIds.some(id => drop.has(id))) {
        const remaining = this.pending.inflight.itemIds.filter(id => !drop.has(id));
        if (remaining.length === 0) delete (this.pending as any).inflight;
        else this.pending.inflight = {...this.pending.inflight, itemIds: remaining};
      }
      this.writePending();
    });
  }

  async reloadCheckpoints(): Promise<void> { await this.withLock(() => { this.reloadCheckpointsLocked(); }); }
  async lockCheckpoints(): Promise<() => void> { const h = await acquireStateLock(this.paths.lock, this.lockOpts); return () => h.release(); }
  async flushCheckpoints(): Promise<void> { await this.withLock(() => { this.writeSeen(); this.writeCursors(); }); }
  async close(): Promise<void> { await Promise.resolve(); }
}

/** Open a v1 state store rooted at stateDir. */
export function openStateStore(options: OpenStateStoreOptions): StateStore {
  return new StateStoreImpl(options);
}
