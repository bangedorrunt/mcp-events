import {createHash} from 'node:crypto';
import {canonical, DEFAULT_INBOX_LIMITS, type ClaimedInboxItem, type InboxItem, type SessionState} from '../state/index.js';
import {renderBatch, type PayloadResolver} from './render.js';

export type Batch = {
  batchId: string;
  count: number;
  events: readonly InboxItem[];
  text: string;
  /** Durable core pending ids backing this batch (internal). */
  coreIds: readonly string[];
  /** Fenced core claims backing this batch: claim id + the batch's item subset. */
  claims: readonly {claimId: string; itemIds: readonly string[]}[];
};

export type DeliveryOptions = {
  scope?: string;
  coalesceMs?: number;
  resolvePayload?: PayloadResolver;
  onChange?: () => void;
  /** Core claim ceiling override (tests shorten it to observe expiry redelivery). */
  claimCeilingMs?: number;
};

export const INBOX_LIMITS = DEFAULT_INBOX_LIMITS;
export const MAX_BATCH_ITEMS = 100;
export const MAX_BATCH_BYTES = 256 * 1024;
export const DEFAULT_COALESCE_MS = 100;
/** Claim ceiling shorter than the core default so abandoned batches recycle quickly. */
export const CLAIM_CEILING_MS = 60_000;
/** Renewal slice so a parked waiter never lets a held claim expire. */
const RENEW_SLICE_MS = 30_000;
const MAX_NOTICES = 50;

function itemByteLength(item: InboxItem): number {
  return Buffer.byteLength(JSON.stringify(item), 'utf8');
}

function batchPrefix(queued: readonly ClaimedInboxItem[], maxItems = MAX_BATCH_ITEMS): readonly ClaimedInboxItem[] {
  const limit = Math.max(1, Math.min(MAX_BATCH_ITEMS, maxItems));
  let bytes = 0;
  let count = 0;
  while (count < queued.length && count < limit) {
    bytes += itemByteLength(queued[count]!);
    if (count > 0 && bytes > MAX_BATCH_BYTES) break;
    count++;
  }
  return queued.slice(0, count);
}

function zipClaimed(batch: Batch): HeldItem[] {
  const claimOf = new Map<string, string>();
  for (const {claimId, itemIds} of batch.claims) {
    for (const id of itemIds) claimOf.set(id, claimId);
  }
  return batch.events.map((event, i) => ({...event, id: batch.coreIds[i]!, claimId: claimOf.get(batch.coreIds[i]!) ?? ''}));
}

/** A claimed inbox item tagged with the core claim id that covers it. */
export type HeldItem = ClaimedInboxItem & {claimId: string};

function itemKey(item: InboxItem, index: number): unknown {
  if (item.observation.type === 'event') {
    const {event} = item.observation;
    return [index, item.server, item.watch, 'event', event.eventId, event.name, event.cursor];
  }
  if (item.observation.type === 'gap') {
    return [index, item.server, item.watch, 'gap', item.observation.cursor];
  }
  return [index, item.server, item.watch, 'status', item.observation.status];
}

export function computeBatchId(scope: string, events: readonly InboxItem[]): string {
  const keys = events.map((item, idx) => itemKey(item, idx));
  return createHash('sha256').update(canonical([scope, keys])).digest('hex');
}

function sleepAbortable(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0 || signal?.aborted) return Promise.resolve();
  return new Promise(resolve => {
    const done = () => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener('abort', done, {once: true});
  });
}

/**
 * Per-conversation delivery queue over core StateStore pending items.
 * Enforces a 3-state atomic lifecycle (`offered` -> `claimed` -> `done`) with deterministic
 * batch IDs, status-only filtering, burst coalescing, and parked-waiter priority so hooks
 * and the optional relay do not steal batches while `wait_events` is parked.
 *
 * Cross-bridge safety comes from core claimPending: every drain claims unclaimed items
 * first, so two bridges on one seat never deliver the same item. Acknowledge (drop from
 * pending) happens only after the host takes the batch; abandoned claims expire via the
 * claim ceiling and redeliver once through the host-ack window.
 */
export class Delivery {
  private readonly scope: string;
  private readonly coalesceMs: number;
  private readonly resolvePayload: PayloadResolver;
  private readonly onChange: (() => void) | undefined;
  private readonly owner: string;
  private readonly claimCeilingMs: number;
  private held: HeldItem[] = [];
  private offered: Batch | undefined;
  private readonly claimed = new Map<string, Batch>();
  private readonly waiters = new Set<() => void>();
  private readonly notices: string[] = [];
  private parkedWaiters = 0;
  private closed = false;
  private tail: Promise<void> = Promise.resolve();
  private renewalTimer: NodeJS.Timeout | undefined;

  constructor(private readonly state: SessionState, options: DeliveryOptions = {}) {
    this.scope = options.scope ?? 'default';
    this.coalesceMs = options.coalesceMs ?? DEFAULT_COALESCE_MS;
    this.resolvePayload = options.resolvePayload ?? 'full';
    this.onChange = options.onChange;
    this.owner = `agy:${process.pid}:${this.scope}`;
    this.claimCeilingMs = options.claimCeilingMs ?? CLAIM_CEILING_MS;
  }

  notice(text: string) {
    this.notices.push(text);
    if (this.notices.length > MAX_NOTICES) this.notices.shift();
    this.schedule();
  }

  takeNotices(): string[] {
    return this.notices.splice(0);
  }

  get pending(): number {
    return this.state.size;
  }

  get offeredCount(): number {
    return this.offered?.events.length ?? 0;
  }

  get parkedWaiterCount(): number {
    return this.parkedWaiters;
  }

  get hasParkedWaiter(): boolean {
    return this.parkedWaiters > 0;
  }

  schedule() {
    for (const wake of this.waiters) wake();
    this.waiters.clear();
    this.onChange?.();
  }

  private serialize<T>(fn: () => Promise<T>): Promise<T> {
    const run = this.tail.then(fn, fn);
    this.tail = run.then(() => undefined, () => undefined);
    return run;
  }

  private waitForSignal(timeoutMs: number, signal?: AbortSignal): Promise<void> {
    if (timeoutMs <= 0 || this.closed || signal?.aborted) return Promise.resolve();
    return new Promise<void>(resolve => {
      const done = () => {
        clearTimeout(timer);
        signal?.removeEventListener('abort', done);
        this.waiters.delete(done);
        resolve();
      };
      const timer = setTimeout(done, timeoutMs);
      signal?.addEventListener('abort', done, {once: true});
      this.waiters.add(done);
    });
  }

  private buildBatch(taken: HeldItem[], rawCount: number): Batch {
    const batchId = computeBatchId(this.scope, taken);
    const byClaim = new Map<string, string[]>();
    for (const item of taken) {
      const list = byClaim.get(item.claimId);
      if (list) list.push(item.id);
      else byClaim.set(item.claimId, [item.id]);
    }
    return {
      batchId,
      count: rawCount,
      events: taken,
      text: renderBatch(taken, batchId, this.resolvePayload),
      coreIds: taken.map(item => item.id),
      claims: [...byClaim].map(([claimId, itemIds]) => ({claimId, itemIds})),
    };
  }

  /**
   * Serves the head batch from locally held claimed items first, then claims up to
   * `cap` unclaimed pending items. Status-only items are dropped immediately. The
   * served prefix is byte-trimmed; leftovers stay held (still core-claimed) for the
   * next drain. Status-only rounds loop until events arrive or nothing remains.
   *
   * Held items are served only while their core claim is still live and ours: each
   * backing claim is probed with a fenced renew, so items a successor claimed are
   * dropped instead of double-delivered. Renewal extends the claims we still own.
   */
  private async claimHead(cap: number): Promise<Batch | undefined> {
    let droppedStatus = 0;
    for (;;) {
      if (this.held.length > 0) {
        const live = new Set<string>();
        for (const held of this.held) {
          if (live.has(held.claimId)) continue;
          try {
            await this.state.renewClaim(this.owner, held.claimId);
            live.add(held.claimId);
          } catch { /* stale, foreign, or unknown: dropped below */ }
        }
        const before = this.held.length;
        this.held = this.held.filter(item => live.has(item.claimId));
        if (this.held.length === 0 && before > 0) continue;
      }
      if (this.held.length === 0) {
        const {items: fresh, claimId} = await this.state.claimItems(this.owner, cap, this.claimCeilingMs);
        if (!fresh.length) return undefined;
        if (claimId === undefined) throw new Error('MCP Events claim lost its id; retry delivery');
        const statusIds = fresh.filter(({observation}) => observation.type === 'status').map(item => item.id);
        if (statusIds.length) await this.state.acknowledgeClaim(claimId, statusIds, this.owner);
        this.held.push(...fresh
          .filter(({observation}) => observation.type !== 'status')
          .map(item => ({...item, claimId})));
        droppedStatus += statusIds.length;
        if (!this.held.length) continue;
      }
      let bytes = 0;
      let take = 0;
      for (const item of this.held) {
        bytes += itemByteLength(item);
        if (take > 0 && bytes > MAX_BATCH_BYTES) break;
        take++;
      }
      const taken = this.held.slice(0, take);
      this.held = this.held.slice(take);
      return this.buildBatch(taken, taken.length + droppedStatus);
    }
  }

  /**
   * Offers the head batch without removing it; the caller acks after the host
   * takes it. A memoized offered batch is re-served only while every backing
   * core claim is still live and ours (fenced renew probe); a lapsed claim is
   * dropped so a bridge that took over never gets a duplicate delivery from us.
   * Renewal covers the whole offer-to-ack hold.
   */
  async offerHead(): Promise<Batch | undefined> {
    return this.serialize(async () => {
      if (this.offered) {
        let live = true;
        for (const {claimId} of this.offered.claims) {
          try {
            await this.state.renewClaim(this.owner, claimId);
          } catch {
            live = false;
            break;
          }
        }
        if (live) return this.offered;
        this.offered = undefined;
      }
      const batch = await this.claimHead(MAX_BATCH_ITEMS);
      if (!batch) {
        this.updateRenewal();
        return undefined;
      }
      this.offered = batch;
      this.updateRenewal();
      this.onChange?.();
      return this.offered;
    });
  }

  /**
   * Keeps the owner's claims alive while a batch is offered, claimed, or held.
   * Without this a relay holding a batch past the claim ceiling would let another
   * bridge claim and deliver the same items. Each outstanding claim is renewed
   * fenced: a batch whose claim died under us is dropped so it is never served
   * or acked again.
   */
  private updateRenewal(): void {
    const outstanding = this.offered !== undefined || this.claimed.size > 0;
    if (!outstanding || this.closed) {
      if (this.renewalTimer !== undefined) {
        clearInterval(this.renewalTimer);
        this.renewalTimer = undefined;
      }
      return;
    }
    if (this.renewalTimer !== undefined) return;
    const intervalMs = Math.max(10, Math.min(Math.floor(this.claimCeilingMs / 3), 30_000));
    this.renewalTimer = setInterval(() => {
      void this.renewOutstanding().catch(() => {});
    }, intervalMs);
    if (typeof this.renewalTimer === 'object' && 'unref' in this.renewalTimer) {
      (this.renewalTimer as unknown as {unref(): void}).unref();
    }
  }

  /** Fenced renew of every outstanding claim; drops batches whose claim died. */
  private async renewOutstanding(): Promise<void> {
    const batches = [...(this.offered ? [this.offered] : []), ...this.claimed.values()];
    for (const batch of batches) {
      for (const {claimId} of batch.claims) {
        try {
          await this.state.renewClaim(this.owner, claimId);
        } catch {
          this.dropClaim(claimId);
        }
      }
    }
  }

  /** Forget every memory batch backed by `claimId`: the items are no longer ours. */
  private dropClaim(claimId: string): void {
    if (this.offered?.claims.some(c => c.claimId === claimId)) this.offered = undefined;
    for (const [id, batch] of this.claimed) {
      if (batch.claims.some(c => c.claimId === claimId)) this.claimed.delete(id);
    }
    this.held = this.held.filter(item => item.claimId !== claimId);
    this.updateRenewal();
    this.onChange?.();
  }

  /** Moves the offered batch to `claimed`. Removal happens in `ack`. */
  claim(batchId: string): boolean {
    const batch = this.offered;
    if (batch?.batchId !== batchId) return false;
    this.offered = undefined;
    this.claimed.set(batchId, batch);
    this.updateRenewal();
    this.onChange?.();
    return true;
  }

  /** Completes delivery of an `offered` or `claimed` batch (`done`). Acks each
   * backing claim fenced: a stale, foreign, or unknown claim throws instead of
   * acking items a successor owns. The memory batch is dropped either way. */
  async ack(batchId: string): Promise<boolean> {
    this.claim(batchId);
    const done = this.claimed.get(batchId);
    if (!done) return false;
    try {
      for (const {claimId, itemIds} of done.claims) {
        await this.state.acknowledgeClaim(claimId, itemIds, this.owner);
      }
    } catch (error) {
      this.claimed.delete(batchId);
      this.updateRenewal();
      throw error;
    }
    this.claimed.delete(batchId);
    this.updateRenewal();
    this.schedule();
    return true;
  }

  /**
   * Release an `offered` batch in place or forget a `claimed` batch. Forgotten
   * items return to the held list for a prompt same-process retry, and their
   * core claims are released so other bridges can take them immediately. The
   * next serve probes the claims fenced: released or superseded items are
   * dropped and re-claimed instead of double-delivered.
   */
  release(batchId: string): boolean {
    const forget = (batch: Batch): void => {
      const seen = new Set<string>();
      for (const {claimId} of batch.claims) {
        if (seen.has(claimId)) continue;
        seen.add(claimId);
        void this.state.releaseClaim(claimId, this.owner).catch(() => {});
      }
      this.held.push(...zipClaimed(batch));
    };
    if (this.offered?.batchId === batchId) {
      const batch = this.offered;
      this.offered = undefined;
      forget(batch);
      this.updateRenewal();
      this.schedule();
      return true;
    }
    const batch = this.claimed.get(batchId);
    if (!batch) return false;
    this.claimed.delete(batchId);
    forget(batch);
    this.updateRenewal();
    this.schedule();
    return true;
  }

  /**
   * Synchronous claim for Antigravity lifecycle hooks (`PreInvocation`, `PostInvocation`, `Stop`).
   * Yields to any parked `wait_events` waiter or active relay offer to avoid duplicate delivery.
   * The batch stays claimed (core + memory) until the caller acks after the host write.
   */
  async claimForHook(): Promise<Batch | undefined> {
    if (this.closed || this.parkedWaiters > 0 || this.offered) return undefined;
    const batch = await this.offerHead();
    if (!batch) return undefined;
    this.claim(batch.batchId);
    return batch;
  }

  /**
   * Offers the head batch to the optional push relay without removing it until acked.
   * Yields while any `wait_events` waiter is parked.
   */
  async offerForRelay(): Promise<Batch | undefined> {
    if (this.closed || this.parkedWaiters > 0) return undefined;
    return this.offerHead();
  }

  /** Long-polls for the optional push relay, coalescing bursts on wake from empty. */
  async nextForRelay(waitMs: number, signal?: AbortSignal): Promise<{batch?: Batch; notices: string[]}> {
    const deadline = Date.now() + Math.max(0, waitMs);
    while (!this.closed && !signal?.aborted) {
      this.updateRenewal();
      const batch = await this.offerForRelay();
      if (batch) return {batch, notices: this.takeNotices()};
      const remaining = deadline - Date.now();
      if (remaining <= 0) break;
      await this.waitForSignal(Math.min(RENEW_SLICE_MS, remaining), signal);
      if (!this.closed && !signal?.aborted && !this.offered && this.parkedWaiters === 0 && this.state.size > 0) {
        await sleepAbortable(Math.min(this.coalesceMs, Math.max(0, deadline - Date.now())), signal);
      }
    }
    return {notices: this.takeNotices()};
  }

  /**
   * Parks a `wait_events` waiter until a deliverable batch arrives, `waitMs` elapses, or `signal` aborts.
   * While parked, hooks and the relay will not steal batches.
   */
  async wait(waitMs: number, signal?: AbortSignal): Promise<{batch?: Batch; notices: string[]}> {
    this.parkedWaiters++;
    this.onChange?.();
    const deadline = Date.now() + Math.max(0, waitMs);
    try {
      while (!this.closed && !signal?.aborted) {
        this.updateRenewal();
        const batch = await this.drain();
        if (batch) return {batch, notices: this.takeNotices()};
        const remaining = deadline - Date.now();
        if (remaining <= 0) break;
        await this.waitForSignal(Math.min(RENEW_SLICE_MS, remaining), signal);
        if (!this.closed && !signal?.aborted && this.state.size > (this.offered?.count ?? 0)) {
          await sleepAbortable(Math.min(this.coalesceMs, Math.max(0, deadline - Date.now())), signal);
        }
      }
      return {notices: this.takeNotices()};
    } finally {
      this.parkedWaiters--;
      this.schedule();
    }
  }

  /**
   * Drains up to `maxEvents` pending items for `read_events` (or a waking `wait_events` caller).
   * Claims unclaimed items first so two bridges never drain the same item. The batch stays
   * claimed until the caller acks after the host write; an unacked batch redelivers on expiry.
   */
  async drain(maxEvents?: number): Promise<Batch | undefined> {
    const cap = maxEvents === undefined ? MAX_BATCH_ITEMS : Math.max(1, Math.min(MAX_BATCH_ITEMS, Math.floor(maxEvents)));
    return this.serialize(async () => {
      const batch = await this.claimHead(cap);
      if (!batch) {
        this.updateRenewal();
        return undefined;
      }
      this.claimed.set(batch.batchId, batch);
      this.updateRenewal();
      this.onChange?.();
      return batch;
    });
  }

  close() {
    this.closed = true;
    this.updateRenewal();
    this.schedule();
  }
}
