import {createHash} from 'node:crypto';
import {canonical, DEFAULT_INBOX_LIMITS, type InboxItem, type SessionState} from '../state/index.js';
import {renderBatch, type PayloadResolver} from './render.js';

export type Batch = {
  batchId: string;
  count: number;
  events: readonly InboxItem[];
  text: string;
};

export type DeliveryOptions = {
  scope?: string;
  coalesceMs?: number;
  resolvePayload?: PayloadResolver;
  onChange?: () => void;
};

export const INBOX_LIMITS = DEFAULT_INBOX_LIMITS;
export const MAX_BATCH_ITEMS = 100;
export const MAX_BATCH_BYTES = 256 * 1024;
export const DEFAULT_COALESCE_MS = 100;
const MAX_NOTICES = 50;

function itemByteLength(item: InboxItem): number {
  return Buffer.byteLength(JSON.stringify(item), 'utf8');
}

function batchPrefix(queued: readonly InboxItem[], maxItems = MAX_BATCH_ITEMS): readonly InboxItem[] {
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
 * Per-conversation delivery queue over SessionState's Inbox.
 * Enforces a 3-state atomic lifecycle (`offered` -> `claimed` -> `done`) with deterministic
 * batch IDs, status-only filtering, burst coalescing, and parked-waiter priority so hooks
 * and the optional relay do not steal batches while `wait_events` is parked.
 */
export class Delivery {
  private readonly scope: string;
  private readonly coalesceMs: number;
  private readonly resolvePayload: PayloadResolver;
  private readonly onChange?: () => void;
  private offered?: Batch;
  private readonly claimed = new Map<string, Batch>();
  private readonly waiters = new Set<() => void>();
  private readonly notices: string[] = [];
  private parkedWaiters = 0;
  private closed = false;

  constructor(private readonly state: SessionState, options: DeliveryOptions = {}) {
    this.scope = options.scope ?? 'default';
    this.coalesceMs = options.coalesceMs ?? DEFAULT_COALESCE_MS;
    this.resolvePayload = options.resolvePayload ?? 'full';
    this.onChange = options.onChange;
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

  private buildBatch(events: readonly InboxItem[], rawCount: number): Batch {
    const batchId = computeBatchId(this.scope, events);
    return {
      batchId,
      count: rawCount,
      events,
      text: renderBatch(events, batchId, this.resolvePayload),
    };
  }

  /** Strips leading status-only observations and freezes an offered batch at the inbox head. */
  private offerHead(): Batch | undefined {
    if (this.offered) return this.offered;
    while (this.state.size > 0) {
      const taken = batchPrefix(this.state.snapshot());
      const events = taken.filter(({observation}) => observation.type !== 'status');
      if (!events.length) {
        this.state.acknowledge(taken.length);
        continue;
      }
      this.offered = this.buildBatch(events, taken.length);
      return this.offered;
    }
    return undefined;
  }

  /** Moves the offered batch to `claimed` and removes its prefix from SessionState's inbox. */
  claim(batchId: string): boolean {
    const batch = this.offered;
    if (batch?.batchId !== batchId) return false;
    this.offered = undefined;
    this.state.acknowledge(batch.count);
    this.claimed.set(batchId, batch);
    this.onChange?.();
    return true;
  }

  /** Completes delivery of an `offered` or `claimed` batch (`done`). */
  ack(batchId: string): boolean {
    this.claim(batchId);
    const done = this.claimed.delete(batchId);
    if (done) this.schedule();
    return done;
  }

  /** Releases an `offered` batch in place or returns a `claimed` batch to the inbox. */
  release(batchId: string): boolean {
    if (this.offered?.batchId === batchId) {
      this.offered = undefined;
      this.schedule();
      return true;
    }
    const batch = this.claimed.get(batchId);
    if (!batch) return false;
    this.claimed.delete(batchId);
    let returned = 0;
    try {
      for (const item of batch.events) {
        this.state.accept(item);
        returned++;
      }
    } catch {
      this.notice(`MCP Events could not return ${batch.events.length - returned} event(s) to a full inbox; they were not delivered.`);
    }
    this.schedule();
    return true;
  }

  /**
   * Synchronous claim for Antigravity lifecycle hooks (`PreInvocation`, `PostInvocation`, `Stop`).
   * Yields to any parked `wait_events` waiter or active relay offer to avoid duplicate delivery.
   */
  claimForHook(): Batch | undefined {
    if (this.closed || this.parkedWaiters > 0 || this.offered) return undefined;
    const batch = this.offerHead();
    if (!batch) return undefined;
    this.ack(batch.batchId);
    return batch;
  }

  /**
   * Offers the head batch to the optional push relay without removing it from disk until acked.
   * Yields while any `wait_events` waiter is parked.
   */
  offerForRelay(): Batch | undefined {
    if (this.closed || this.parkedWaiters > 0) return undefined;
    return this.offerHead();
  }

  /** Long-polls for the optional push relay, coalescing bursts on wake from empty. */
  async nextForRelay(waitMs: number, signal?: AbortSignal): Promise<{batch?: Batch; notices: string[]}> {
    const deadline = Date.now() + Math.max(0, waitMs);
    while (!this.closed && !signal?.aborted) {
      const batch = this.offerForRelay();
      if (batch) return {batch, notices: this.takeNotices()};
      const remaining = deadline - Date.now();
      if (remaining <= 0) break;
      await this.waitForSignal(remaining, signal);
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
        const batch = this.drain();
        if (batch) return {batch, notices: this.takeNotices()};
        const remaining = deadline - Date.now();
        if (remaining <= 0) break;
        await this.waitForSignal(remaining, signal);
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
   * Drains up to `maxEvents` pending items for `read_events` (or a waking `wait_events` caller),
   * skipping any `offered` prefix without disturbing it.
   */
  drain(maxEvents?: number): Batch | undefined {
    const cap = maxEvents === undefined ? MAX_BATCH_ITEMS : Math.max(1, Math.min(MAX_BATCH_ITEMS, Math.floor(maxEvents)));
    if (!this.offered) {
      while (this.state.size > 0) {
        const taken = batchPrefix(this.state.snapshot(), cap);
        const events = taken.filter(({observation}) => observation.type !== 'status');
        this.state.acknowledge(taken.length);
        if (!events.length) continue;
        this.onChange?.();
        return this.buildBatch(events, taken.length);
      }
      return undefined;
    }

    while (true) {
      const offered = this.offered;
      if (!offered) return this.drain(cap);
      const queued = this.state.snapshot();
      const tail = queued.slice(offered.count);
      if (!tail.length) return undefined;
      const taken = batchPrefix(tail, cap);
      this.state.acknowledgeRange(offered.count, taken.length);
      const events = taken.filter(({observation}) => observation.type !== 'status');
      if (!events.length) continue;
      this.onChange?.();
      return this.buildBatch(events, taken.length);
    }
  }

  close() {
    this.closed = true;
    this.schedule();
  }
}
