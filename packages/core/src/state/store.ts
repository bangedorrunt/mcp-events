import {existsSync} from 'node:fs';
import {randomUUID} from 'node:crypto';
import type {
  AdapterId, CursorEntryV1, CursorsFileV1, InflightBatchV1, LayoutV1, LoadMarkerV1, PendingFileV1, PendingItemV1,
  SeenFileV1, StateLimits, StoreBeforeAckInput, StoreBeforeAckResult,
  WatchRecordV1, WatchesFileV1, WebhooksFileV1,
} from './types.js';
import {DEFAULT_STATE_LIMITS} from './types.js';
import {ensureStateDir, readJsonFile, statePaths, storeDirForSeat, writeJsonFileAtomic} from './fs.js';
import {acquireStateLock, pidAlive, type LockOptions} from './lock.js';
import {createSeenSet, type SeenSet} from './seen.js';
import {migrateLegacyState} from '../compat/migrate.js';
import {EventsClientError, EventsClientErrorCode, limitExceeded} from '../errors.js';

export interface OpenStateStoreOptions {
  /** Seat dir. Core places the store itself at <seatDir>/state/ (storeDirForSeat). */
  seatDir?: string;
  /**
   * @deprecated Pass seatDir instead. A bare stateDir is treated as the seat
   * dir (the store lands in <dir>/state/, adopting any flat v1 files there).
   * Removed once all callers move; do not use in new code.
   */
  stateDir?: string;
  adapter: AdapterId;
  limits?: Partial<StateLimits>;
  lock?: LockOptions;
  deliveryLogPath?: string;
  now?: () => Date;
}

export interface StateStore {
  readonly seatDir: string;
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
  hasDelivered(eventId: string, watchKey?: string): boolean;
  markDelivered(eventId: string, watchKey?: string): Promise<void>;
  storeBeforeAck(input: StoreBeforeAckInput): Promise<StoreBeforeAckResult>;
  claimPending(options: {owner: string; max: number; ceilingMs?: number; watchKey?: string}): Promise<PendingItemV1[]>;
  /**
   * @deprecated Prefer releaseClaim / acknowledgeClaim with an explicit
   * claim id. The owner string alone cannot fence a successor claim.
   */
  renewClaim(owner: string, claimId?: string, ceilingMs?: number): Promise<void>;
  /**
   * @deprecated Prefer acknowledgeClaim with an explicit claim id so a stale
   * bridge cannot ack items a successor claimed. Without a claim id this
   * prunes the ids from every claim, as before.
   */
  acknowledgePending(itemIds: readonly string[], options?: {claimId?: string; owner?: string}): Promise<void>;
  /** Release a claim early (e.g. failed host send) without dropping its items;
   * they stay pending and become claimable again. Returns false when the claim
   * id is unknown (already released or never existed). When owner is given,
   * a foreign-owned claim is rejected instead of released. */
  releaseClaim(claimId: string, owner?: string): Promise<boolean>;
  /** Acknowledge exactly the items of one live, owned claim. Throws when the
   * claim is unknown, stale, foreign-owned, or does not cover an item. */
  acknowledgeClaim(claimId: string, options?: {itemIds?: readonly string[]; owner?: string}): Promise<void>;
  /** Bind a session id to a claim exactly once (compare-and-set). Returns true
   * when bound now or already bound to the same session, false when bound to
   * another. Throws when the claim id is unknown. */
  bindClaimSession(claimId: string, sessionId: string): Promise<boolean>;
  /** Replace the whole pending list under lock (one-time adoption/repair).
   * Fails when a live claim exists: release or ack first. Seq numbers are
   * kept when present and valid, otherwise allocated; nextSeq is recomputed. */
  replacePendingItems(items: PendingItemV1[]): Promise<void>;
  /** Replace the watches.json overrides map under lock. */
  saveWatchOverrides(overrides: Record<string, string>): Promise<void>;
  reloadCheckpoints(): Promise<void>;
  lockCheckpoints(): Promise<() => void>;
  flushCheckpoints(): Promise<void>;
  close(): Promise<void>;
}

function nowIso(now: () => Date) { return now().toISOString(); }

/**
 * Dedupe key scoping an event id to one subscription (SEP-3415: dedupe is
 * per-subscription, so two watches/servers reusing "1", "2" must each deliver).
 * JSON-pair form is unambiguous for arbitrary watch/event strings and never
 * collides with a bare legacy event id in practice.
 */
export function scopedEventSeenKey(watchKey: string, eventId: string): string {
  return JSON.stringify([watchKey, eventId]);
}

/** Pending item id for an event observation, unique per (watch, event). */
export function scopedEventPendingId(watchKey: string, eventId: string): string {
  return `event:${scopedEventSeenKey(watchKey, eventId)}`;
}

/** Pending item id for a gap observation, unique per (watch, cursor). */
export function scopedGapPendingId(watchKey: string, cursor: string | null): string {
  return `gap:${JSON.stringify([watchKey, cursor])}`;
}

/** True when a seen id (bare legacy or scoped) was recorded for eventId on any watch. */
function seenMatchesEventId(id: string, eventId: string): boolean {
  if (id === eventId) return true;
  if (id.length > eventId.length + 4 && id.startsWith('["')) {
    try {
      const pair: unknown = JSON.parse(id);
      return Array.isArray(pair) && pair.length === 2 && pair[1] === eventId;
    } catch { return false; }
  }
  return false;
}

function asLayout(raw: unknown): LayoutV1 {
  const o = raw as any;
  if (!o || o.v !== 1 || typeof o.adapter !== 'string' || typeof o.stateDir !== 'string') throw new EventsClientError(EventsClientErrorCode.InvalidState, 'InvalidState: layout.json');
  return o as LayoutV1;
}
function asWatches(raw: unknown): WatchesFileV1 {
  const o = raw as any;
  if (!o || o.v !== 1 || !Array.isArray(o.watches)) throw new EventsClientError(EventsClientErrorCode.InvalidState, 'InvalidState: watches.json');
  return o as WatchesFileV1;
}
function normalizeCursorEntry(v: unknown): CursorEntryV1 {
  if (v === null || typeof v === 'string') return {cursor: v, seq: 0};
  if (v && typeof v === 'object' && !Array.isArray(v)) {
    const o = v as any;
    const cursor = o.cursor === null || typeof o.cursor === 'string' ? o.cursor : null;
    const seq = typeof o.seq === 'number' && Number.isFinite(o.seq) ? o.seq : 0;
    return {cursor, seq};
  }
  return {cursor: null, seq: 0};
}
function asCursors(raw: unknown): CursorsFileV1 {
  const o = raw as any;
  if (!o || o.v !== 1 || typeof o.cursors !== 'object' || !o.cursors || Array.isArray(o.cursors)) throw new EventsClientError(EventsClientErrorCode.InvalidState, 'InvalidState: cursors.json');
  const cursors: Record<string, CursorEntryV1> = {};
  for (const [k, v] of Object.entries(o.cursors)) cursors[k] = normalizeCursorEntry(v);
  return {v: 1, cursors};
}
function normalizeInflight(raw: unknown): InflightBatchV1[] {
  if (raw === undefined) return [];
  const arr = Array.isArray(raw) ? raw : [raw];
  const out: InflightBatchV1[] = [];
  for (const x of arr) {
    const o = x as any;
    if (!o || !Array.isArray(o.itemIds)) continue;
    out.push({
      id: typeof o.id === 'string' ? o.id : `claim-${randomUUID()}`,
      owner: typeof o.owner === 'string' ? o.owner : 'unknown',
      pid: typeof o.pid === 'number' ? o.pid : -1,
      itemIds: o.itemIds.filter((i: any) => typeof i === 'string'),
      claimedAt: typeof o.claimedAt === 'string' ? o.claimedAt : new Date(0).toISOString(),
      ...(typeof o.ceilingMs === 'number' && Number.isFinite(o.ceilingMs) && o.ceilingMs > 0 ? {ceilingMs: o.ceilingMs} : {}),
      ...(typeof o.watchKey === 'string' ? {watchKey: o.watchKey} : {}),
      ...(o.cursor === null || typeof o.cursor === 'string' ? {cursor: o.cursor} : {}),
      ...(typeof o.sessionID === 'string' ? {sessionID: o.sessionID} : {}),
      ...(typeof o.leasedAt === 'string' ? {leasedAt: o.leasedAt} : {}),
    });
  }
  return out;
}
function asPending(raw: unknown): PendingFileV1 {
  const o = raw as any;
  if (!o || o.v !== 1 || !Array.isArray(o.items)) throw new EventsClientError(EventsClientErrorCode.InvalidState, 'InvalidState: pending.json');
  const nextSeq = typeof o.nextSeq === 'number' && Number.isFinite(o.nextSeq) ? o.nextSeq : 0;
  const inflight = normalizeInflight(o.inflight);
  return {...o, nextSeq, ...(inflight.length ? {inflight} : {})} as PendingFileV1;
}
function asWebhooks(raw: unknown): WebhooksFileV1 {
  const o = raw as any;
  if (!o || o.v !== 1 || !Array.isArray(o.identities)) throw new EventsClientError(EventsClientErrorCode.InvalidState, 'InvalidState: webhooks.json');
  return o as WebhooksFileV1;
}
function asLoadMarker(raw: unknown): LoadMarkerV1 {
  const o = raw as any;
  if (!o || o.v !== 1 || typeof o.adapter !== 'string') throw new EventsClientError(EventsClientErrorCode.InvalidState, 'InvalidState: load-marker.json');
  return o as LoadMarkerV1;
}

function asSeenFile(limits: StateLimits) {
  return (r: unknown): SeenFileV1 => {
    const o = r as any;
    if (!o || o.v !== 1 || !Array.isArray(o.ids)) throw new EventsClientError(EventsClientErrorCode.InvalidState, 'InvalidState: seen.json');
    const max = typeof o.max === 'number' ? o.max : limits.maxSeenIds;
    return {v: 1, max, ids: o.ids.filter((x: any) => typeof x === 'string')} as SeenFileV1;
  };
}

function pendingSizeBytes(items: PendingItemV1[]): number {
  return Buffer.byteLength(JSON.stringify(items), 'utf8');
}

class StateStoreImpl implements StateStore {
  readonly seatDir: string;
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
  private pending: PendingFileV1 = {v: 1, items: [], nextSeq: 0};
  private webhooks: WebhooksFileV1 | undefined;
  private loadMarker: LoadMarkerV1 | undefined;
  private nextSeq = 0;

  constructor(opts: OpenStateStoreOptions) {
    const seat = opts.seatDir ?? opts.stateDir;
    if (!seat) throw new EventsClientError(EventsClientErrorCode.InvalidState, 'InvalidState: openStateStore requires seatDir (stateDir is deprecated)');
    this.seatDir = seat;
    this.stateDir = storeDirForSeat(seat);
    this.adapter = opts.adapter;
    this.paths = statePaths(this.stateDir);
    this.limits = {...DEFAULT_STATE_LIMITS, ...opts.limits};
    this.lockOpts = opts.lock ?? {};
    this.now = opts.now ?? (() => new Date());
  }

  private async withLock<T>(fn: () => T | Promise<T>): Promise<T> {
    const lock = await acquireStateLock(this.paths.lock, this.lockOpts);
    try { return await fn(); } finally { lock.release(); }
  }

  private computeNextSeq(pending: PendingFileV1): number {
    let max = typeof pending.nextSeq === 'number' ? pending.nextSeq : 0;
    for (const item of pending.items) {
      const s = typeof item.seq === 'number' ? item.seq : 0;
      if (s >= max) max = s + 1;
    }
    return max;
  }

  /** One past the highest cursor seq: item seqs must stay ahead of every
   * cursor, including advances written by another process. */
  private cursorMaxSeq(cursors: CursorsFileV1): number {
    let max = 0;
    for (const c of Object.values(cursors.cursors)) {
      const s = typeof c?.seq === 'number' ? c.seq : 0;
      if (s + 1 > max) max = s + 1;
    }
    return max;
  }

  private loadAll() {
    this.layout = readJsonFile(this.paths.layout, {parse: asLayout});
    this.loadMarker = readJsonFile(this.paths.loadMarker, {parse: asLoadMarker});
    this.watches = readJsonFile(this.paths.watches, {parse: asWatches}) ?? {v: 1, watches: []};
    this.cursors = readJsonFile(this.paths.cursors, {parse: asCursors}) ?? {v: 1, cursors: {}};
    const seenFile = readJsonFile(this.paths.seen, {parse: (r) => {
      const o = r as any;
      if (!o || o.v !== 1 || !Array.isArray(o.ids)) throw new EventsClientError(EventsClientErrorCode.InvalidState, 'InvalidState: seen.json');
      const max = typeof o.max === 'number' ? o.max : this.limits.maxSeenIds;
      return {v: 1, max, ids: o.ids.filter((x: any) => typeof x === 'string')} as SeenFileV1;
    }});
    this.seen = createSeenSet(seenFile?.max ?? this.limits.maxSeenIds, seenFile?.ids ?? []);
    this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: [], nextSeq: 0};
    this.nextSeq = Math.max(this.computeNextSeq(this.pending), this.cursorMaxSeq(this.cursors));
    this.webhooks = readJsonFile(this.paths.webhooks, {parse: asWebhooks});
  }

  private writeSeen() { writeJsonFileAtomic(this.paths.seen, this.seen.toJSON()); }
  private writeCursors() { writeJsonFileAtomic(this.paths.cursors, this.cursors); }
  private writePending() { writeJsonFileAtomic(this.paths.pending, this.pending); }
  private writeWatches() { writeJsonFileAtomic(this.paths.watches, this.watches); }

  async initialize(): Promise<void> {
    ensureStateDir(this.stateDir);
    await migrateLegacyState({seatDir: this.seatDir, adapter: this.adapter, now: this.now});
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
      if (!existsSync(this.paths.pending)) writeJsonFileAtomic(this.paths.pending, {v: 1, items: [], nextSeq: 0});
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

  getCursor(watchKey: string): string | null { return this.cursors.cursors[watchKey]?.cursor ?? null; }
  async setCursor(watchKey: string, cursor: string | null): Promise<void> {
    await this.withLock(() => {
      this.validateCheckpointsLocked();
      this.cursors = readJsonFile(this.paths.cursors, {parse: asCursors}) ?? {v: 1, cursors: {}};
      // Reload pending first: another process may have advanced nextSeq on
      // disk, and the new seq must stay ahead of every allocated item seq and
      // every cursor seq (including advances written by another process).
      this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: [], nextSeq: this.nextSeq};
      this.nextSeq = Math.max(this.nextSeq, this.computeNextSeq(this.pending), this.cursorMaxSeq(this.cursors));
      const prev = this.cursors.cursors[watchKey]?.seq ?? 0;
      const seq = Math.max(this.nextSeq, prev + 1);
      this.nextSeq = seq + 1;
      this.cursors.cursors[watchKey] = {cursor, seq};
      // persist nextSeq in pending file so seq stays monotonic across restart
      this.pending.nextSeq = this.nextSeq;
      this.writeCursors();
      this.writePending();
    });
  }
  async retainCursors(watchKeys: Iterable<string>): Promise<void> {
    const keep = new Set(watchKeys);
    await this.withLock(() => {
      this.validateCheckpointsLocked();
      this.cursors = readJsonFile(this.paths.cursors, {parse: asCursors}) ?? {v: 1, cursors: {}};
      for (const k of Object.keys(this.cursors.cursors)) if (!keep.has(k)) delete this.cursors.cursors[k];
      this.writeCursors();
    });
  }

  hasDelivered(eventId: string, watchKey?: string): boolean {
    if (watchKey !== undefined) {
      // Scoped check, with legacy fallback: a bare id recorded before the
      // cutover suppresses the replay for any watch until it ages out.
      return this.seen.has(scopedEventSeenKey(watchKey, eventId)) || this.seen.has(eventId);
    }
    if (this.seen.has(eventId)) return true;
    return this.seen.ids().some(id => seenMatchesEventId(id, eventId));
  }
  async markDelivered(eventId: string, watchKey?: string): Promise<void> {
    await this.withLock(() => {
      this.reloadCheckpointsLocked();
      // Unscoped marks stay bare (legacy form): conservative, suppresses all watches.
      this.seen.mark(watchKey === undefined ? eventId : scopedEventSeenKey(watchKey, eventId));
      this.writeSeen();
    });
  }

  private validateCheckpointsLocked() {
    // Fail loudly on any unreadable checkpoint file before mutating anything.
    readJsonFile(this.paths.seen, {parse: asSeenFile(this.limits)});
    readJsonFile(this.paths.cursors, {parse: asCursors});
    readJsonFile(this.paths.pending, {parse: asPending});
  }

  private reloadCheckpointsLocked() {
    const seenFile = readJsonFile(this.paths.seen, {parse: asSeenFile(this.limits)});
    this.seen = createSeenSet(seenFile?.max ?? this.limits.maxSeenIds, seenFile?.ids ?? []);
    this.cursors = readJsonFile(this.paths.cursors, {parse: asCursors}) ?? {v: 1, cursors: {}};
    this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: [], nextSeq: 0};
    this.nextSeq = Math.max(this.nextSeq, this.computeNextSeq(this.pending));
    this.rollForwardPendingCursors();
  }

  private rollForwardPendingCursors() {
    let changed = false;
    for (const item of this.pending.items) {
      if (item.cursor === undefined) continue;
      const seq = typeof item.seq === 'number' ? item.seq : 0;
      const cur = this.cursors.cursors[item.watchKey];
      const curSeq = cur?.seq ?? -1;
      if (seq > curSeq) {
        this.cursors.cursors[item.watchKey] = {cursor: item.cursor ?? null, seq};
        changed = true;
      }
    }
    if (changed) this.writeCursors();
  }

  async storeBeforeAck(input: StoreBeforeAckInput): Promise<StoreBeforeAckResult> {
    return this.withLock(() => {
      this.reloadCheckpointsLocked();
      this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: [], nextSeq: this.nextSeq};
      this.nextSeq = Math.max(this.nextSeq, this.computeNextSeq(this.pending));
      if (input.seenEventId && this.hasDelivered(input.seenEventId, input.watchKey)) {
        return {accepted: false, duplicate: true};
      }
      const itemId = input.observation.type === 'event'
        ? scopedEventPendingId(input.watchKey, input.observation.event.eventId)
        : input.observation.type === 'gap'
          ? scopedGapPendingId(input.watchKey, input.observation.cursor)
          : `obs:${randomUUID()}`;
      if (this.pending.items.some(i => i.id === itemId)) {
        return {accepted: false, duplicate: true, itemId};
      }
      const seq = this.nextSeq++;
      const item: PendingItemV1 = {
        id: itemId,
        watchKey: input.watchKey,
        observation: input.observation,
        enqueuedAt: nowIso(this.now),
        ...(input.cursor !== undefined ? {seq, cursor: input.cursor} : {seq}),
      };
      const nextItems = [...this.pending.items, item];
      if (nextItems.length > this.limits.maxPendingItems) throw limitExceeded('maxPendingItems', this.limits.maxPendingItems, {retryable: true});
      if (pendingSizeBytes(nextItems) > this.limits.maxPendingBytes) throw limitExceeded('maxPendingBytes', this.limits.maxPendingBytes, {retryable: true});
      // Store-before-ack: persist seen+pending before cursor advance/ack.
      // Seen is scoped per subscription; legacy bare ids are never written here.
      if (input.seenEventId) this.seen.mark(scopedEventSeenKey(input.watchKey, input.seenEventId));
      this.pending = {v: 1, items: nextItems, nextSeq: this.nextSeq, ...(this.pending.inflight ? {inflight: this.pending.inflight} : {})};
      this.writePending();
      this.writeSeen();
      if (input.cursor !== undefined) {
        const curSeq = this.cursors.cursors[input.watchKey]?.seq ?? -1;
        if (seq > curSeq) {
          this.cursors.cursors[input.watchKey] = {cursor: input.cursor, seq};
          this.writeCursors();
        }
      }
      return {accepted: true, duplicate: false, itemId};
    });
  }

  private static readonly DEFAULT_CLAIM_CEILING_MS = 10 * 60_000;

  private claimCeilingMs(claim: InflightBatchV1, fallback?: number): number {
    return fallback ?? claim.ceilingMs ?? StateStoreImpl.DEFAULT_CLAIM_CEILING_MS;
  }

  private inflightIsStale(inflight: InflightBatchV1, ceilingMs?: number): boolean {
    if (!pidAlive(inflight.pid)) return true;
    return this.claimAgeMs(inflight) > this.claimCeilingMs(inflight, ceilingMs);
  }

  /** A claim whose owner may be gone but whose lease has not expired can be
   * renewed or acked by its owner string (crash-resume, host-ack window); only
   * age decides here. The redelivery path (claimPending) additionally treats a
   * dead pid as stale so another bridge picks the items up. */
  private claimAgeStale(inflight: InflightBatchV1, ceilingMs?: number): boolean {
    return this.claimAgeMs(inflight) > this.claimCeilingMs(inflight, ceilingMs);
  }

  private claimAgeMs(inflight: InflightBatchV1): number {
    const claimedAt = Date.parse(inflight.claimedAt);
    return Number.isFinite(claimedAt) ? this.now().getTime() - claimedAt : Infinity;
  }

  private liveInflight(inflight: InflightBatchV1[] | undefined, ceilingMs?: number): InflightBatchV1[] {
    return (inflight ?? []).filter(c => !this.inflightIsStale(c, ceilingMs));
  }

  /** Find a claim by id, verifying it has not expired and (optionally) is owned
   * by the given owner. A dead pid alone does not disqualify: the owner may
   * have crashed and resumed. Throws InvalidOptions otherwise. */
  private liveClaim(inflight: InflightBatchV1[] | undefined, claimId: string, owner?: string): InflightBatchV1 {
    const claim = (inflight ?? []).find(c => c.id === claimId);
    if (!claim) throw new EventsClientError(EventsClientErrorCode.InvalidOptions, `InvalidOptions: unknown claim ${claimId}`);
    if (owner !== undefined && claim.owner !== owner) {
      throw new EventsClientError(EventsClientErrorCode.InvalidOptions, `InvalidOptions: claim ${claimId} owned by ${claim.owner}, not ${owner}`);
    }
    if (this.claimAgeStale(claim)) {
      throw new EventsClientError(EventsClientErrorCode.InvalidOptions, `InvalidOptions: claim ${claimId} expired; re-claim`);
    }
    return claim;
  }

  async claimPending(options: {owner: string; max: number; ceilingMs?: number; watchKey?: string}): Promise<PendingItemV1[]> {
    const ceilingMs = options.ceilingMs ?? StateStoreImpl.DEFAULT_CLAIM_CEILING_MS;
    return this.withLock(() => {
      this.validateCheckpointsLocked();
      this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: [], nextSeq: this.nextSeq};
      this.nextSeq = Math.max(this.nextSeq, this.computeNextSeq(this.pending));
      const live = this.liveInflight(this.pending.inflight);
      const claimed = new Set(live.flatMap(c => c.itemIds));
      const items = this.pending.items
        .filter(i => !claimed.has(i.id) && (options.watchKey === undefined || i.watchKey === options.watchKey))
        .slice(0, Math.max(0, options.max));
      if (items.length === 0) {
        this.pending = live.length ? {...this.pending, inflight: live} : (({inflight: _i, ...rest}: any) => rest)(this.pending);
        this.writePending();
        return [];
      }
      const claim: InflightBatchV1 = {
        id: `claim-${randomUUID()}`,
        owner: options.owner,
        pid: process.pid,
        itemIds: items.map(i => i.id),
        claimedAt: nowIso(this.now),
        ceilingMs,
      };
      this.pending = {...this.pending, inflight: [...live, claim]};
      this.writePending();
      return items;
    });
  }

  async releaseClaim(claimId: string, owner?: string): Promise<boolean> {
    return this.withLock(() => {
      this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: [], nextSeq: this.nextSeq};
      this.nextSeq = Math.max(this.nextSeq, this.computeNextSeq(this.pending));
      const inflight = this.pending.inflight ?? [];
      const claim = inflight.find(c => c.id === claimId);
      if (!claim) return false;
      if (owner !== undefined && claim.owner !== owner) {
        throw new EventsClientError(EventsClientErrorCode.InvalidOptions, `InvalidOptions: claim ${claimId} owned by ${claim.owner}, not ${owner}`);
      }
      const next = inflight.filter(c => c.id !== claimId);
      this.pending = next.length ? {...this.pending, inflight: next} : (({inflight: _i, ...rest}: any) => rest)(this.pending);
      this.nextSeq = Math.max(this.nextSeq, this.computeNextSeq(this.pending));
      this.writePending();
      return true;
    });
  }

  async renewClaim(owner: string, claimId?: string, ceilingMs?: number): Promise<void> {
    await this.withLock(() => {
      this.validateCheckpointsLocked();
      this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: [], nextSeq: this.nextSeq};
      this.nextSeq = Math.max(this.nextSeq, this.computeNextSeq(this.pending));
      const inflight = this.pending.inflight ?? [];
      const now = nowIso(this.now);
      if (claimId !== undefined) {
        // Fenced renew: the named claim must exist, belong to the caller, and
        // still be live. The pid is adopted so a resumed claim is not stuck
        // behind a dead pid.
        const claim = this.liveClaim(inflight, claimId, owner);
        const next = inflight.map(c => c.id === claim.id ? {...c, claimedAt: now, pid: process.pid} : c);
        this.pending = {...this.pending, inflight: next};
        this.writePending();
        return;
      }
      let changed = false;
      const next = inflight.map(c => {
        // Renew what has not expired; a dead pid is adopted, not a reason to
        // skip (crash-resume keeps the lease alive under the new pid).
        if (c.owner !== owner || this.claimAgeStale(c, ceilingMs)) return c;
        changed = true;
        return {...c, claimedAt: now, pid: process.pid};
      });
      if (changed) {
        this.pending = {...this.pending, inflight: next};
        this.writePending();
      }
    });
  }

  async acknowledgePending(itemIds: readonly string[], options?: {claimId?: string; owner?: string}): Promise<void> {
    const drop = new Set(itemIds);
    await this.withLock(() => {
      this.validateCheckpointsLocked();
      this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: [], nextSeq: this.nextSeq};
      if (options?.claimId !== undefined) {
        const claim = this.liveClaim(this.pending.inflight, options.claimId, options.owner);
        for (const id of drop) {
          if (!claim.itemIds.includes(id)) {
            throw new EventsClientError(EventsClientErrorCode.InvalidOptions, `InvalidOptions: item ${id} is not covered by claim ${claim.id}`);
          }
        }
      }
      this.dropItemsLocked(drop);
    });
  }

  async acknowledgeClaim(claimId: string, options?: {itemIds?: readonly string[]; owner?: string}): Promise<void> {
    await this.withLock(() => {
      this.validateCheckpointsLocked();
      this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: [], nextSeq: this.nextSeq};
      const claim = this.liveClaim(this.pending.inflight, claimId, options?.owner);
      const drop = new Set(options?.itemIds ?? claim.itemIds);
      for (const id of drop) {
        if (!claim.itemIds.includes(id)) {
          throw new EventsClientError(EventsClientErrorCode.InvalidOptions, `InvalidOptions: item ${id} is not covered by claim ${claim.id}`);
        }
      }
      this.dropItemsLocked(drop);
    });
  }

  /** Remove acked items, roll cursors forward by seq, and prune them from every claim. Caller holds the lock. */
  private dropItemsLocked(drop: Set<string>): void {
    this.cursors = readJsonFile(this.paths.cursors, {parse: asCursors}) ?? {v: 1, cursors: {}};
    this.nextSeq = Math.max(this.nextSeq, this.computeNextSeq(this.pending));
    let cursorChanged = false;
    for (const item of this.pending.items) {
      if (!drop.has(item.id)) continue;
      if (item.cursor === undefined) continue;
      const seq = typeof item.seq === 'number' ? item.seq : 0;
      const curSeq = this.cursors.cursors[item.watchKey]?.seq ?? -1;
      if (seq > curSeq) {
        this.cursors.cursors[item.watchKey] = {cursor: item.cursor ?? null, seq};
        cursorChanged = true;
      }
    }
    if (cursorChanged) this.writeCursors();
    this.pending.items = this.pending.items.filter(i => !drop.has(i.id));
    if (this.pending.inflight?.length) {
      const nextInflight = this.pending.inflight
        .map(c => ({...c, itemIds: c.itemIds.filter(id => !drop.has(id))}))
        .filter(c => c.itemIds.length > 0);
      if (nextInflight.length) this.pending = {...this.pending, inflight: nextInflight};
      else delete (this.pending as any).inflight;
    }
    this.pending.nextSeq = this.nextSeq;
    this.writePending();
  }

  /**
   * Compare-and-set a session id onto a claim (delivery session binding).
   * Returns true when bound now or already bound to the same session, false
   * when the claim is bound to another one. Throws on an unknown claim id.
   */
  async bindClaimSession(claimId: string, sessionId: string): Promise<boolean> {
    return this.withLock(() => {
      this.pending = readJsonFile(this.paths.pending, {parse: asPending}) ?? {v: 1, items: [], nextSeq: this.nextSeq};
      const inflight = this.pending.inflight ?? [];
      const idx = inflight.findIndex(c => c.id === claimId);
      if (idx < 0) {
        throw new EventsClientError(EventsClientErrorCode.InvalidOptions, `InvalidOptions: unknown claim ${claimId}`);
      }
      const claim = inflight[idx]!;
      if (claim.sessionID !== undefined) return claim.sessionID === sessionId;
      const next = inflight.slice();
      next[idx] = {...claim, sessionID: sessionId};
      this.pending = {...this.pending, inflight: next};
      this.writePending();
      return true;
    });
  }

  /**
   * Replace the whole pending list under the store lock (one-time adoption or
   * repair; steady-state delivery must use storeBeforeAck/acknowledgePending
   * so seen/cursor/claim invariants hold). Refuses while any live claim
   * exists: release or ack first. Kept numeric seqs are honored, others are
   * allocated; nextSeq is recomputed so it stays monotonic.
   */
  async replacePendingItems(items: PendingItemV1[]): Promise<void> {
    await this.withLock(() => {
      this.validateCheckpointsLocked();
      const parsed = asPending({v: 1, items});
      const current = readJsonFile(this.paths.pending, {parse: asPending});
      const live = this.liveInflight(current?.inflight);
      if (live.length > 0) {
        throw new EventsClientError(EventsClientErrorCode.InvalidOptions, 'InvalidOptions: cannot replace pending items while a claim is live');
      }
      const maxSeen = Math.max(-1, ...parsed.items.map(i => typeof i.seq === 'number' && Number.isFinite(i.seq) ? i.seq : -1));
      const base = Math.max(this.nextSeq, this.computeNextSeq(current ?? {v: 1, items: []}), maxSeen + 1);
      let next = base;
      const withSeq = parsed.items.map(item => {
        if (typeof item.seq === 'number' && Number.isFinite(item.seq) && item.seq >= 0) return item;
        return {...item, seq: next++};
      });
      if (withSeq.length > this.limits.maxPendingItems) {
        throw limitExceeded('maxPendingItems', this.limits.maxPendingItems, {retryable: true});
      }
      if (pendingSizeBytes(withSeq) > this.limits.maxPendingBytes) {
        throw limitExceeded('maxPendingBytes', this.limits.maxPendingBytes, {retryable: true});
      }
      this.nextSeq = Math.max(next, this.computeNextSeq({v: 1, items: withSeq}));
      this.pending = {v: 1, items: withSeq, nextSeq: this.nextSeq};
      this.writePending();
    });
  }

  /** Replace the watches.json overrides map under the store lock. */
  async saveWatchOverrides(overrides: Record<string, string>): Promise<void> {
    await this.withLock(() => {
      this.watches = readJsonFile(this.paths.watches, {parse: asWatches}) ?? {v: 1, watches: []};
      this.watches = {v: 1, watches: this.watches.watches, overrides: {...overrides}};
      this.writeWatches();
    });
  }
  async reloadCheckpoints(): Promise<void> { await this.withLock(() => { this.reloadCheckpointsLocked(); }); }
  async lockCheckpoints(): Promise<() => void> { const h = await acquireStateLock(this.paths.lock, this.lockOpts); return () => h.release(); }
  async flushCheckpoints(): Promise<void> {
    await this.withLock(() => {
      this.validateCheckpointsLocked();
      this.writeSeen();
      this.writeCursors();
    });
  }
  async close(): Promise<void> { await Promise.resolve(); }
}

/** Open a v1 state store rooted at stateDir. */
export function openStateStore(options: OpenStateStoreOptions): StateStore {
  return new StateStoreImpl(options);
}
