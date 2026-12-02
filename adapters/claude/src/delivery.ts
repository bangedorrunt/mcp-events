import type {InboxItem, SessionState} from './core/index.js';
import {
  batchPrefix, firstBatch, initialDelivery, step, type Batch, type BatchId, type DeliveryCommand, type DeliveryModel, type DeliveryMsg, type DeliveryReply, type Limits,
} from './delivery-core.js';

export type {Batch, BatchId} from './delivery-core.js';

export type ChannelPush = (content: string, meta: Record<string, string>) => Promise<void>;
export type DeliveryRoute = {readonly kind: 'lease'} | {readonly kind: 'channel'; readonly push: ChannelPush};
export type DeliveryMode = DeliveryRoute['kind'];

export type Clock = {
  now(): number;
  /** Runs fn after ms; the returned function cancels it. */
  after(ms: number, fn: () => void): () => void;
};

export const systemClock: Clock = {
  now: () => Date.now(),
  after: (ms, fn) => {
    const timer = setTimeout(fn, ms);
    return () => clearTimeout(timer);
  },
};

type TraceBatch = {readonly id: number; readonly items: readonly string[]};
/** One line of a run trace for `everystate conform` against verification/delivery/Delivery.tla. */
export type TraceObservation = {
  readonly action?: string;
  readonly state: {readonly inbox: readonly string[]; readonly offered: TraceBatch; readonly push: TraceBatch; readonly settledId: number};
};

export type DeliveryOptions = {
  readonly state: SessionState;
  readonly route: DeliveryRoute;
  readonly clock: Clock;
  readonly newBatchId: () => BatchId;
  readonly limits?: Limits | undefined;
  readonly trace?: ((observation: TraceObservation) => void) | undefined;
  readonly fold?: typeof step | undefined;
};

const SETTLE_MS = 200;
const FLUSH_MS = 100;
const RETRY_MS = 1000;
const RETRY_CEILING_MS = 30_000;
const NO_BATCH: TraceBatch = {id: 0, items: []};

const itemId = ({observation}: InboxItem) => observation.type === 'event' ? observation.event.eventId : observation.type;

/** Runs the delivery fold against SessionState, the waiting consumer and the channel. */
export class Delivery {
  private model: DeliveryModel;
  private readonly waiters = new Set<() => void>();
  private readonly ordinals = new Map<BatchId, number>();
  private cancelFlush?: (() => void) | undefined;
  private pushing?: Batch | undefined;
  private pushFailures = 0;
  private retryAt = 0;
  private settledId = 0;
  /** Outstanding delivery leases by batch: renewed while the host holds the batch. */
  private outstanding = new Set<BatchId>();
  private closed = false;

  constructor(private readonly options: DeliveryOptions) {
    this.model = initialDelivery(options.limits);
  }

  get mode(): DeliveryMode { return this.options.route.kind; }
  get pending() { return this.options.state.size; }
  get offeredCount() { return this.model.offered?.events.length ?? 0; }

  private async apply(msg: DeliveryMsg, before?: {items: readonly InboxItem[]; base?: number}): Promise<DeliveryReply> {
    const {model, commands, reply} = (this.options.fold ?? step)(this.model, msg);
    this.model = model;
    for (const command of commands) await this.run(command, before);
    if (reply.kind === 'batch' && model.offered === reply.batch && !this.ordinals.has(reply.batch.batchId)) {
      this.ordinals.set(reply.batch.batchId, this.ordinals.size + 1);
    }
    return reply;
  }

  private async run(command: DeliveryCommand, before?: {items: readonly InboxItem[]; base?: number}) {
    switch (command.kind) {
      case 'acknowledge': {
        // Exact ids: the dropped mem prefix resolved against the store, so a
        // crash replays at most the in-flight batch, never from cursor 0.
        const dropped = (before?.items ?? this.options.state.snapshot()).slice(0, command.count);
        await this.options.state.acknowledgeDropped(dropped);
        return;
      }
      case 'rewrite': {
        const prior = before?.items ?? this.options.state.snapshot();
        const base = before?.base ?? 0;
        const taken = Math.max(0, prior.length - command.keep.length);
        const dropped = prior.slice(base, base + taken);
        await this.options.state.acknowledgeDropped(dropped);
        await this.options.state.rewriteMemory(command.keep);
        return;
      }
      case 'wake':
        this.wake();
        return;
      default: {
        const unhandled: never = command;
        return unhandled;
      }
    }
  }

  private observe(action?: string) {
    const trace = this.options.trace;
    if (!trace) return;
    const batch = (value: Batch | undefined): TraceBatch => value ? {id: this.ordinals.get(value.batchId) ?? 0, items: value.events.map(itemId)} : NO_BATCH;
    trace({...(action ? {action} : {}), state: {inbox: this.options.state.snapshot().map(itemId), offered: batch(this.model.offered), push: batch(this.pushing), settledId: this.settledId}});
  }

  private wake() {
    for (const wake of this.waiters) wake();
    this.waiters.clear();
    if (this.options.route.kind === 'channel') this.scheduleFlush(FLUSH_MS);
  }

  private scheduleFlush(ms: number) {
    if (this.closed || this.cancelFlush) return;
    const delay = Math.max(ms, this.retryAt - this.options.clock.now());
    this.cancelFlush = this.options.clock.after(delay, () => {
      this.cancelFlush = undefined;
      void this.flushChannel();
    });
  }

  /** The manager stored an observation in the inbox. */
  accepted() {
    this.observe('Accept');
    this.wake();
  }

  notice(text: string) {
    void this.apply({kind: 'notice', text});
  }

  async takeNotices(): Promise<string[]> {
    const reply = await this.apply({kind: 'take-notices'});
    return reply.kind === 'notices' ? [...reply.notices] : [];
  }

  private async offer(action: string): Promise<Batch | undefined> {
    if (this.model.offered) {
      // Same batch still outstanding: no new lease, fold returns it.
      const reply = await this.apply({kind: 'offer', batchId: this.options.newBatchId(), queued: this.options.state.snapshot()});
      if (reply.kind !== 'batch') return undefined;
      if (action === 'PushStart') this.pushing = reply.batch;
      this.observe(action);
      return reply.batch;
    }
    const batchId = this.options.newBatchId();
    const before = this.options.state.snapshot();
    // Lease the exact prefix this offer can drop or deliver (skipped status +
    // this batch). New arrivals append after the lease. The batch is built
    // from the claimed items (full mem fidelity via leaseInbox), never from
    // an unleased re-read that another bridge may hold.
    const {batch: previewBatch, skipped} = firstBatch(batchId, before);
    const want = skipped + (previewBatch ? previewBatch.count : 0);
    let queued = before;
    if (want > 0) {
      const claimed = await this.options.state.claimForDelivery(batchId, want);
      if (claimed.length) queued = this.options.state.leaseInbox(claimed);
      else queued = [];
    }
    const reply = await this.apply({kind: 'offer', batchId, queued}, {items: queued});
    if (reply.kind !== 'batch') {
      await this.options.state.releaseDelivered(batchId);
      return undefined;
    }
    this.outstanding.add(batchId);
    if (action === 'PushStart') this.pushing = reply.batch;
    this.observe(action);
    return reply.batch;
  }

  /** Waits up to waitMs for a batch or notices. A batch nobody acknowledged or released is offered again. */
  async next(waitMs: number, signal?: AbortSignal): Promise<{batch: Batch | undefined; notices: string[]}> {
    const {clock} = this.options;
    const deadline = clock.now() + Math.max(0, waitMs);
    while (!this.closed && !signal?.aborted) {
      const batch = this.mode === 'lease' ? await this.offer('ModNext') : undefined;
      // Long host waits must not lose the lease: renew the outstanding batch.
      const offered = this.model.offered;
      if (offered) {
        try { await this.options.state.renewDeliveryClaim(offered.batchId); } catch { /* best-effort */ }
      }
      if (batch || this.model.notices.length) return {batch, notices: await this.takeNotices()};
      const remaining = deadline - clock.now();
      if (remaining <= 0) break;
      const woken = await new Promise<boolean>(resolve => {
        const finish = (wake: boolean) => { cancel(); signal?.removeEventListener('abort', stop); this.waiters.delete(wakeUp); resolve(wake); };
        const wakeUp = () => finish(true);
        const stop = () => finish(false);
        const cancel = clock.after(remaining, stop);
        signal?.addEventListener('abort', stop, {once: true});
        this.waiters.add(wakeUp);
      });
      if (woken && !this.closed && !signal?.aborted && !this.model.offered) await new Promise<void>(resolve => clock.after(SETTLE_MS, resolve));
    }
    return {batch: undefined, notices: await this.takeNotices()};
  }

  private async settle(msg: DeliveryMsg & {kind: 'ack' | 'release'}, action?: string): Promise<boolean> {
    const before = this.options.state.snapshot();
    const settled = (await this.apply(msg, {items: before})).kind === 'settled';
    if (settled) {
      // ack ran through exact ids; release frees the lease for redelivery.
      if (msg.kind === 'release') await this.options.state.releaseDelivered(msg.batchId);
      this.outstanding.delete(msg.batchId);
    }
    this.settledId = this.ordinals.get(msg.batchId) ?? 0;
    this.observe(action);
    return settled;
  }

  async ack(batchId: BatchId): Promise<boolean> {
    return this.settle({kind: 'ack', batchId}, 'ModAck');
  }

  async release(batchId: BatchId): Promise<boolean> {
    return this.settle({kind: 'release', batchId});
  }

  /** read_events: takes the oldest batch now, skipping a batch already offered to the session. */
  async drain(): Promise<{kind: 'batch'; batch: Batch} | {kind: 'empty'} | {kind: 'full'}> {
    const batchId = this.options.newBatchId();
    const before = this.options.state.snapshot();
    const base = this.model.offered?.count ?? 0;
    // Lease this drain's prefix window; offered items stay on their lease.
    // The batch is built from the claimed items so a concurrent lease cannot
    // slip already-taken items into the offer.
    const want = batchPrefix(before.slice(base)).length;
    let queued = before;
    if (want > 0) {
      const claimed = await this.options.state.claimForDelivery(batchId, want);
      const offered = this.model.offered?.events ?? [];
      queued = [...offered, ...this.options.state.leaseInbox(claimed)];
    }
    const reply = await this.apply({kind: 'drain', batchId, queued}, {items: queued, base});
    if (reply.kind === 'batch') {
      this.observe('ReadEvents');
      return reply;
    }
    await this.options.state.releaseDelivered(batchId);
    return reply.kind === 'full' ? {kind: 'full'} : {kind: 'empty'};
  }

  private async flushChannel() {
    const route = this.options.route;
    if (route.kind !== 'channel' || this.pushing || this.closed) return;
    const batch = await this.offer('PushStart');
    if (!batch) return;
    const servers = [...new Set(batch.events.map(item => item.server))].join(',');
    const watches = [...new Set(batch.events.map(item => item.watch))].join(',');
    try {
      // Renew before the push so a slow channel write keeps the lease.
      try { await this.options.state.renewDeliveryClaim(batch.batchId); } catch { /* best-effort */ }
      await route.push(batch.text, {batch_id: batch.batchId, count: String(batch.events.length), servers, watches});
      this.pushing = undefined;
      this.pushFailures = 0;
      this.retryAt = 0;
      await this.settle({kind: 'ack', batchId: batch.batchId}, 'PushOk');
    } catch {
      this.pushing = undefined;
      this.pushFailures++;
      this.retryAt = this.options.clock.now() + Math.min(RETRY_CEILING_MS, RETRY_MS * 2 ** Math.min(this.pushFailures - 1, 5));
      this.cancelFlush?.();
      this.cancelFlush = undefined;
      await this.settle({kind: 'release', batchId: batch.batchId});
      this.scheduleFlush(0);
    }
  }

  close() {
    this.closed = true;
    this.cancelFlush?.();
    this.cancelFlush = undefined;
    for (const wake of this.waiters) wake();
    this.waiters.clear();
  }
}
