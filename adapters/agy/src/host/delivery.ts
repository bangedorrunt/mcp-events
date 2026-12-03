import {
  EventsInterpreter,
  systemTimers,
  type BatchView,
  type ClientModel,
  type CoalesceTag,
  type DeliveryMsg,
  type HostArms,
  type InboxItem,
  type ObservationDescriptor,
  type TimerControl,
  type WatchPhase,
  type WatchRuntimeState,
  type WatchStatus,
} from '@mcp-events/core';
import type {SessionState} from '../state/index.js';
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

export type WatchArms = {
  /** Run the open-watch effect for a fold client.start command. */
  onClientStart?: (watchId: string) => void | Promise<void>;
  /** Run the close-watch effect for a fold client.stop command. */
  onClientStop?: (watchId: string) => void | Promise<void>;
  /** Persist a fold phase/status transition for a watch. */
  onPersistPhase?: (watchId: string, phase: WatchPhase, status: WatchStatus) => void | Promise<void>;
  /** React to a client-fold status transition for a watch. */
  onNotifyStatus?: (watchId: string, status: ClientModel['status']) => void | Promise<void>;
  /** Deliver a fold-ordered observation (replaces the client.watch callback). */
  onDeliverObservation?: (observation: ObservationDescriptor) => void | Promise<void>;
  /** Persist a stream-position checkpoint for a watch. */
  onCheckpointWrite?: (watchId: string, cursor: string | null) => void | Promise<void>;
};

export type DeliveryOptions = {
  scope?: string;
  resolvePayload?: PayloadResolver;
  onChange?: () => void;
  /** Core claim ceiling override (tests shorten it to observe expiry redelivery). */
  claimCeilingMs?: number;
  /** Timer control override (tests freeze renewal by never firing). */
  timers?: TimerControl;
  /** Watch/client arm implementations (the manager's open/close/persist effects).
   * Without them the watch fold still decides, but its commands are no-ops. */
  watch?: WatchArms;
};

export const INBOX_LIMITS = {maxItems: 100, maxPendingBytes: 256 * 1024};
export const MAX_BATCH_ITEMS = 100;
export const MAX_BATCH_BYTES = 256 * 1024;
/** Claim ceiling shorter than the core default so abandoned batches recycle quickly. */
export const CLAIM_CEILING_MS = 60_000;
const MAX_NOTICES = 100;

/**
 * Per-conversation delivery queue over core StateStore, driven by the Phase B
 * delivery fold + store interpreter. The fold owns batching, claims, renewal
 * and redelivery decisions; this wrapper keeps the Batch surface agy hosts
 * consume (full InboxItem events, rendered text, respond/ack/release/claim
 * entry points) and wires the interpreter's HostArms to the session store.
 *
 * Every public operation is serialized: at most one fold round trip is in
 * flight, so each respond resolves exactly one waiter.
 */
export class Delivery {
  private readonly scope: string;
  private readonly resolvePayload: PayloadResolver;
  private readonly onChange: (() => void) | undefined;
  private readonly owner: string;
  private readonly claimCeilingMs: number;
  private readonly timers: TimerControl;
  private readonly watchArms: WatchArms;
  private interp: EventsInterpreter | null = null;
  private readonly waiters = new Set<() => void>();
  private readonly coalesceWaiters = new Map<CoalesceTag, Set<() => void>>();
  /** Tags whose fold-owned deadline elapsed while parked. Set by the
   * deadlineElapsed arm, consumed by the wait loops, cleared on entry. */
  private readonly deadlineFired = new Set<CoalesceTag>();
  /**
   * Batches the fold served while no round trip was listening. A dispatch
   * that queues behind a busy interpreter resolves instantly, so its answer
   * can land after the caller moved on; stashing it here (instead of
   * dropping it) keeps the claimed items deliverable instead of fenced
   * behind an unacked claim. drain() serves the stash first.
   */
  private readonly stashedBatches: Batch[] = [];
  private parkedWaiters = 0;
  private closed = false;
  private tail: Promise<void> = Promise.resolve();
  private pendingRespond: ((batch: Batch | undefined) => void) | null = null;
  private readonly notices: string[] = [];

  constructor(private readonly state: SessionState, options: DeliveryOptions = {}) {
    this.scope = options.scope ?? 'default';
    this.resolvePayload = options.resolvePayload ?? 'full';
    this.onChange = options.onChange;
    this.owner = `agy:${process.pid}:${this.scope}`;
    this.claimCeilingMs = options.claimCeilingMs ?? CLAIM_CEILING_MS;
    this.timers = options.timers ?? systemTimers();
    this.watchArms = options.watch ?? {};
  }

  notice(text: string) {
    this.notices.push(text);
    if (this.notices.length > MAX_NOTICES) this.notices.splice(0, this.notices.length - MAX_NOTICES);
    this.schedule();
  }

  takeNotices(): string[] {
    return this.notices.splice(0);
  }

  get pending(): number {
    return this.state.size;
  }

  get offeredCount(): number {
    const model = this.interp?.deliveryModel;
    if (!model || model.kind !== 'open' || model.offer.kind === 'none') return 0;
    return model.offer.batch.itemIds.length;
  }

  get parkedWaiterCount(): number {
    return this.parkedWaiters;
  }

  /**
   * The shared interpreter, supervising delivery plus one watch fold per
   * watch id. Ensures it is started; null when closed or storeless.
   * The manager drives watch lifecycles through this (dispatchWatch).
   */
  async supervisor(): Promise<EventsInterpreter | null> {
    return this.ready();
  }

  /** The fold's watch model, or undefined when no interpreter is running. */
  watchModel(watchId: string): WatchRuntimeState | undefined {
    return this.interp?.watchModel(watchId);
  }

  get hasParkedWaiter(): boolean {
    return this.parkedWaiters > 0;
  }

  schedule() {
    for (const wake of this.waiters) wake();
    this.waiters.clear();
    this.onChange?.();
  }

  close() {
    this.closed = true;
    this.schedule();
    this.deadlineFired.clear();
    this.interp?.close();
    this.interp = null;
    const pending = this.pendingRespond;
    this.pendingRespond = null;
    pending?.(undefined);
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

  /**
   * Park until the fold's deadline timer for tag elapses, an arrival wakes
   * the shared waiter set, or the signal aborts. Register here BEFORE
   * demanding, so a wake landing mid-demand resolves an already-parked
   * waiter instead of being lost.
   */
  private parkCoalesce(tag: CoalesceTag, signal?: AbortSignal): {waited: Promise<void>; release(): void} {
    let resolveWaited: (() => void) | undefined;
    const waited = new Promise<void>(resolve => {
      resolveWaited = resolve;
    });
    let settled = false;
    const done = () => {
      if (settled) return;
      settled = true;
      signal?.removeEventListener('abort', done);
      this.waiters.delete(done);
      this.coalesceWaiters.get(tag)?.delete(done);
      resolveWaited?.();
    };
    this.waiters.add(done);
    let tagged = this.coalesceWaiters.get(tag);
    if (!tagged) {
      tagged = new Set();
      this.coalesceWaiters.set(tag, tagged);
    }
    tagged.add(done);
    signal?.addEventListener('abort', done, {once: true});
    if (this.closed || signal?.aborted) done();
    return {
      waited,
      release: () => {
        done();
      },
    };
  }

  /** Fold-timer wake: resolve every waiter parked for the elapsed tag. */
  private wakeCoalesce(tag: CoalesceTag): void {
    const waiting = this.coalesceWaiters.get(tag);
    if (!waiting || waiting.size === 0) return;
    for (const done of [...waiting]) done();
  }

  private async ready(): Promise<EventsInterpreter | null> {
    if (this.closed) return null;
    if (!this.interp) {
      try {
        await this.state.initialize();
      } catch {
        return null;
      }
      const store = this.state.storeHandle;
      if (!store) return null;
      const arms: HostArms = {
        notifyText: text => {
          this.notices.push(text);
          if (this.notices.length > MAX_NOTICES) this.notices.splice(0, this.notices.length - MAX_NOTICES);
          this.schedule();
        },
        coalesceElapsed: tag => {
          this.wakeCoalesce(tag);
        },
        // Fold-owned deadline: record it so the wait loops exit, and wake
        // the parked gate so they re-check promptly.
        deadlineElapsed: tag => {
          this.deadlineFired.add(tag);
          this.wakeCoalesce(tag);
        },
        // Transport arms without an attached runner are no-ops; notifyStatus
        // without a watch id comes from the delivery fold and stays quiet.
        notifyStatus: (status, watchId) => {
          if (watchId !== undefined) void this.watchArms.onNotifyStatus?.(watchId, status);
        },
        respondBatch: view => {
          this.answer(view);
        },
        respondEmpty: () => {
          this.answer(undefined);
        },
        persistPhase: (watchId, phase, status) => this.watchArms.onPersistPhase?.(watchId, phase, status),
        clientStart: watchId => this.watchArms.onClientStart?.(watchId),
        clientStop: watchId => this.watchArms.onClientStop?.(watchId),
        transportFetchPage: (_cursor: string | null) => {},
        transportOpenStream: (_cursor: string | null) => {},
        deliverObservation: observation => this.watchArms.onDeliverObservation?.(observation),
        checkpointWrite: (cursor, watchId) => {
          if (watchId !== undefined) void this.watchArms.onCheckpointWrite?.(watchId, cursor);
        },
      };
      this.interp = new EventsInterpreter({
        store,
        arms,
        owner: this.owner,
        claimCeilingMs: this.claimCeilingMs,
        timers: this.timers,
      });
      try {
        await this.interp.start();
      } catch {
        this.interp = null;
        return null;
      }
    }
    return this.closed ? null : this.interp;
  }

  private answer(batch: BatchView | undefined): void {
    const pending = this.pendingRespond;
    this.pendingRespond = null;
    if (pending) {
      if (batch === undefined) {
        pending(undefined);
        return;
      }
      pending(this.materialize(batch));
      return;
    }
    // No round trip is listening (a queued dispatch resolved before its
    // serve completed). Stash the batch for the next drain instead of
    // dropping it: dropping would fence the claimed items behind an
    // unacked claim the host can never release.
    if (batch === undefined) return;
    const stashed = this.materialize(batch);
    if (stashed === undefined) return;
    this.stashedBatches.push(stashed);
    this.schedule();
  }

  /** Best-effort fold notification that needs no reply (e.g. waiter counts). */
  private poke(msg: DeliveryMsg): void {
    void (async () => {
      try {
        const interp = await this.ready();
        if (interp && !this.closed) await interp.dispatchDelivery(msg);
      } catch {
        // Informational only; the wrapper's own counters drive gating.
      }
    })();
  }

  private materialize(view: BatchView): Batch | undefined {
    const ids = view.itemIds.map(String);
    const events = this.state.resolveInbox(ids);
    if (events.length === 0) return undefined;
    return {
      batchId: view.batchId,
      count: events.length,
      events,
      text: renderBatch(events, view.batchId, this.resolvePayload),
      coreIds: [...ids],
      claims: view.claims.map(claim => ({claimId: claim.claimId as string, itemIds: claim.itemIds.map(String)})),
    };
  }

  private roundTrip(msg: {type: 'drain.requested'; maxEvents: number; maxBytes: number} | {type: 'offer.requested'}): Promise<Batch | undefined> {
    return this.serialize(async () => {
      const interp = await this.ready();
      if (!interp) return undefined;
      // The respond arrives during dispatch, but the nested follow-ups
      // (items.stored, dropStatus ack) settle in the same drain. Awaiting the
      // dispatch means the store effects are visible when we return.
      let settled: Batch | undefined;
      let responded = false;
      this.pendingRespond = batch => {
        settled = batch;
        responded = true;
      };
      try {
        await interp.dispatchDelivery(msg);
      } finally {
        this.pendingRespond = null;
      }
      return responded ? settled : undefined;
    });
  }

  /**
   * Moves the offered batch to `claimed`. The fold keeps the single offered
   * slot until ack or release, so claiming is a validation: true exactly when
   * the offered batch matches.
   */
  claim(batchId: string): boolean {
    const model = this.interp?.deliveryModel;
    return model?.kind === 'open' && model.offer.kind !== 'none' && model.offer.batch.batchId === batchId;
  }

  /** Completes delivery of an offered or handed-off batch by exact id. */
  async ack(batchId: string): Promise<boolean> {
    return this.serialize(async () => {
      const interp = await this.ready();
      if (!interp) return false;
      const model = interp.deliveryModel;
      if (model.kind !== 'open') return false;
      const offered = model.offer.kind !== 'none' && model.offer.batch.batchId === batchId;
      const handed = model.handedOff.some(batch => batch.batchId === batchId);
      if (!offered && !handed) return false;
      await interp.dispatchDelivery({type: 'batch.acked', batchId});
      // An ack frees inbox room: wake waiters and let parked redeliveries
      // retry through onChange.
      this.schedule();
      return true;
    });
  }

  /**
   * Releases an offered or handed-off batch: the fold drops it and releases
   * its claims so another bridge can take the items immediately.
   */
  release(batchId: string): boolean {
    const model = this.interp?.deliveryModel;
    const found = model !== undefined
      && model.kind === 'open'
      && ((model.offer.kind !== 'none' && model.offer.batch.batchId === batchId)
        || model.handedOff.some(batch => batch.batchId === batchId));
    if (!found) return false;
    void this.serialize(async () => {
      const interp = await this.ready();
      if (!interp) return;
      await interp.dispatchDelivery({type: 'batch.released', batchId});
    });
    return true;
  }

  /**
   * Synchronous claim for Antigravity lifecycle hooks (PreInvocation,
   * PostInvocation, Stop). Yields to any parked waiter or active relay offer.
   * The batch stays claimed until the caller acks after the host write.
   */
  async claimForHook(): Promise<Batch | undefined> {
    if (this.closed || this.parkedWaiters > 0) return undefined;
    if (this.interp) {
      const model = this.interp.deliveryModel;
      if (model.kind === 'open' && model.offer.kind !== 'none') return undefined;
    }
    const batch = await this.roundTrip({type: 'offer.requested'});
    if (!batch) return undefined;
    this.claim(batch.batchId);
    return batch;
  }

  /**
   * Offers the head batch without removing it until acked.
   */
  async offerForRelay(): Promise<Batch | undefined> {
    if (this.closed || this.parkedWaiters > 0) return undefined;
    return this.roundTrip({type: 'offer.requested'});
  }

  /** Long-polls for the optional push relay, bursting on new arrivals.
   * The fold owns the deadline: stamped once, armed once. The gate parks
   * before each demand so a wake landing mid-demand is never lost; a batch
   * that arrives with the deadline still wins over it. */
  async nextForRelay(waitMs: number, signal?: AbortSignal): Promise<{batch?: Batch; notices: string[]}> {
    const wait = Math.max(0, Math.floor(waitMs));
    if (this.closed || signal?.aborted) return {notices: this.takeNotices()};
    if (wait === 0) {
      const batch = await this.offerForRelay();
      return batch === undefined ? {notices: this.takeNotices()} : {batch, notices: this.takeNotices()};
    }
    const interp = await this.ready();
    if (this.closed || signal?.aborted) return {notices: this.takeNotices()};
    if (interp === null) {
      // Fold unreachable (storeless): no deadline to own, so bound the wait
      // with a single arrival/abort waiter instead of spinning.
      await this.waitForSignal(wait, signal);
      return {notices: this.takeNotices()};
    }
    this.deadlineFired.delete('relay');
    try {
      await interp.dispatchDelivery({type: 'deadline.request', tag: 'relay', nowMs: Date.now(), waitMs: wait});
    } catch {
      return {notices: this.takeNotices()};
    }
    while (!this.closed && !signal?.aborted) {
      const gate = this.parkCoalesce('relay', signal);
      try {
        const batch = await this.offerForRelay();
        if (batch !== undefined) return {batch, notices: this.takeNotices()};
        if (this.deadlineFired.has('relay') || this.closed || signal?.aborted) break;
        await gate.waited;
      } catch {
        // Lost the race with close; the loop head re-checks and exits.
      } finally {
        gate.release();
      }
    }
    return {notices: this.takeNotices()};
  }

  /**
   * Parks a `wait_events` waiter until a deliverable batch arrives, the
   * fold-owned deadline elapses, or `signal` aborts. While parked, hooks
   * and the relay do not steal batches.
   */
  async wait(waitMs: number, signal?: AbortSignal): Promise<{batch?: Batch; notices: string[]}> {
    const wait = Math.max(0, Math.floor(waitMs));
    this.parkedWaiters++;
    this.onChange?.();
    this.poke({type: 'waiter.parked'});
    try {
      if (this.closed || signal?.aborted) return {notices: this.takeNotices()};
      if (wait === 0) {
        // drain() serves the stash first: a serve that outlived its round
        // trip is still deliverable work, never a reason to claim again.
        const batch = await this.drain();
        return batch === undefined ? {notices: this.takeNotices()} : {batch, notices: this.takeNotices()};
      }
      const interp = await this.ready();
      if (this.closed || signal?.aborted) return {notices: this.takeNotices()};
      if (interp === null) {
        // Fold unreachable (storeless): no deadline to own, so bound the
        // wait with a single arrival/abort waiter instead of spinning.
        await this.waitForSignal(wait, signal);
        return {notices: this.takeNotices()};
      }
      this.deadlineFired.delete('wait');
      try {
        await interp.dispatchDelivery({type: 'deadline.request', tag: 'wait', nowMs: Date.now(), waitMs: wait});
      } catch {
        return {notices: this.takeNotices()};
      }
      while (!this.closed && !signal?.aborted) {
        // drain() serves the stash first: a serve that outlived its round
        // trip is still deliverable work, never a reason to claim again.
        // The gate parks before demanding so a wake landing mid-drain is
        // never lost.
        const gate = this.parkCoalesce('wait', signal);
        try {
          const batch = await this.drain();
          if (batch !== undefined) return {batch, notices: this.takeNotices()};
          if (this.deadlineFired.has('wait') || this.closed || signal?.aborted) break;
          await gate.waited;
        } catch {
          // Lost the race with close; the loop head re-checks and exits.
        } finally {
          gate.release();
        }
      }
      return {notices: this.takeNotices()};
    } finally {
      this.parkedWaiters--;
      this.schedule();
      this.poke({type: 'waiter.unparked'});
    }
  }

  /**
   * Drains up to `maxEvents` pending items for `read_events` (or a waking
   * `wait_events` caller). The fold claims unclaimed items first so two
   * bridges never drain the same item.
   */
  async drain(maxEvents?: number): Promise<Batch | undefined> {
    const stashed = this.stashedBatches.shift();
    if (stashed) return stashed;
    const cap = maxEvents === undefined ? MAX_BATCH_ITEMS : Math.max(1, Math.min(MAX_BATCH_ITEMS, Math.floor(maxEvents)));
    return this.roundTrip({type: 'drain.requested', maxEvents: cap, maxBytes: MAX_BATCH_BYTES});
  }
}
