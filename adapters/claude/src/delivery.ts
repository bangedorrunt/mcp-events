import {
  EventsInterpreter,
  type BatchView,
  type ClientModel,
  type HostArms,
  type ObservationDescriptor,
  type StateStore,
  type TimerControl,
  type WatchPhase,
  type WatchRuntimeState,
  type WatchStatus,
} from '@mcp-events/core';
import type {InboxItem, SessionState} from './core/index.js';
import {renderBatch} from './render.js';

export type BatchId = string;

/** Fold batch ids look like `b:deadbeef`: deterministic in the owner and
 *  the sorted item ids, stable across re-claims of the same items. */
export function isBatchId(value: string): value is BatchId {
  return /^b:[0-9a-f]{8}$/.test(value);
}

export type Batch = {
  readonly batchId: BatchId;
  readonly count: number;
  readonly events: readonly InboxItem[];
  readonly text: string;
};

export type Limits = {readonly maxItems: number; readonly maxBytes: number};

/** Caps mirror the fold's offer budget: one batch holds at most this much. */
export const INBOX_LIMITS: Limits = {maxItems: 1000, maxBytes: 4 * 1024 * 1024};
export const MAX_BATCH_ITEMS = 100;
const MAX_BATCH_BYTES = 256 * 1024;
const MAX_NOTICES = 50;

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

export type WatchArms = {
  /** Run the open-watch effect for a fold client.start command. */
  onClientStart?: (watchId: string) => void | Promise<void>;
  /** Run the close-watch effect for a fold client.stop command. */
  onClientStop?: (watchId: string) => void | Promise<void>;
  /** Persist a fold phase/status transition for a watch. */
  onPersistPhase?: (watchId: string, phase: WatchPhase, status: WatchStatus) => void | Promise<void>;
  /** Deliver a fold-ordered observation (replaces the client.watch callback). */
  onDeliverObservation?: (observation: ObservationDescriptor) => void | Promise<void>;
  /** Persist a stream-position checkpoint for a watch. */
  onCheckpointWrite?: (watchId: string, cursor: string | null) => void | Promise<void>;
  /** React to a client-fold status transition for a watch. */
  onNotifyStatus?: (watchId: string, status: ClientModel['status']) => void | Promise<void>;
};

export type DeliveryOptions = {
  readonly state: SessionState;
  readonly route: DeliveryRoute;
  readonly clock: Clock;
  /** Watch/client arm implementations (the manager's open/close/persist effects).
   * Without them the watch fold still decides, but its commands are no-ops. */
  readonly watch?: WatchArms;
  /** Delivery made progress (acked): parked redeliveries retry here. */
  readonly onActivity?: (() => void) | undefined;
};

const FLUSH_MS = 100;
const SETTLE_MS = 200;
const RETRY_MS = 1000;
const RETRY_CEILING_MS = 30_000;

type InternalBatch = Batch & {
  readonly coreIds: readonly string[];
  readonly claims: readonly {claimId: string; itemIds: readonly string[]}[];
};

/**
 * Conversation delivery over the core DeliveryFold + store interpreter — the
 * only delivery path. The fold owns claiming, renewal, redelivery and drop
 * decisions; this wrapper keeps the claude surface (lease offers, destructive
 * read_events drains, channel push with backoff, notices) and wires the
 * interpreter's HostArms to the session state.
 */
export class Delivery {
  private interp: EventsInterpreter | null = null;
  private interpStore: StateStore | null = null;
  private pendingRespond: ((batch: BatchView | undefined) => void) | null = null;
  private readonly waiters = new Set<() => void>();
  private cancelFlush?: (() => void) | undefined;
  private pushing?: InternalBatch | undefined;
  private pushFailures = 0;
  private retryAt = 0;
  private closed = false;
  private readonly notices: string[] = [];
  private readonly owner = `claude:${process.pid}`;
  private readonly timers: TimerControl;
  private readonly watchArms: WatchArms;

  constructor(private readonly options: DeliveryOptions) {
    const clock = options.clock;
    this.watchArms = options.watch ?? {};
    this.timers = {
      schedule: (_tag, ms, fire) => clock.after(ms, fire),
      cancel: cancel => { (cancel as () => void)(); },
    };
  }

  get mode(): DeliveryMode { return this.options.route.kind; }
  get pending() { return this.options.state.size; }
  get offeredCount() {
    const model = this.interp?.deliveryModel;
    if (!model || model.kind !== 'open' || model.offer.kind === 'none') return 0;
    return model.offer.batch.itemIds.length;
  }

  /**
   * The shared interpreter, supervising delivery plus one watch fold per
   * watch id. Ensures it is started; null when closed or storeless.
   * The manager drives watch lifecycles through this (dispatchWatch).
   */
  async supervisor(): Promise<EventsInterpreter | null> {
    return this.interpOrNull();
  }

  /** The fold's watch model, or undefined when no interpreter is running. */
  watchModel(watchId: string): WatchRuntimeState | undefined {
    return this.interp?.watchModel(watchId);
  }

  private async interpOrNull(): Promise<EventsInterpreter | null> {
    if (this.closed) return null;
    try {
      await this.options.state.initialize();
    } catch {
      return null;
    }
    const store = this.options.state.storeHandle;
    // A store swap (degrade migrates to tmp) retires the old interpreter:
    // its fold and claims belong to the abandoned handle.
    if (!store || store !== this.interpStore) {
      this.interp?.close();
      this.interp = null;
      this.interpStore = null;
      if (!store) return null;
    }
    if (!this.interp) {
      const arms: HostArms = {
        notifyText: text => this.notice(text),
        notifyStatus: (status, watchId) => {
          if (watchId !== undefined) void this.watchArms.onNotifyStatus?.(watchId, status);
        },
        respondBatch: view => {
          const pending = this.pendingRespond;
          this.pendingRespond = null;
          pending?.(view);
        },
        respondEmpty: () => {
          const pending = this.pendingRespond;
          this.pendingRespond = null;
          pending?.(undefined);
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
        timers: this.timers,
      });
      this.interpStore = store;
      try {
        await this.interp.start();
      } catch {
        this.interp = null;
        this.interpStore = null;
        return null;
      }
    }
    return this.closed ? null : this.interp;
  }

  /** One fold round trip; exactly one respond per demand. */
  private async roundTrip(kind: 'offer' | 'drain'): Promise<BatchView | undefined> {
    const interp = await this.interpOrNull();
    if (!interp) return undefined;
    let settled: BatchView | undefined;
    let responded = false;
    this.pendingRespond = batch => {
      settled = batch;
      responded = true;
    };
    try {
      if (kind === 'offer') await interp.dispatchDelivery({type: 'offer.requested'});
      else await interp.dispatchDelivery({type: 'drain.requested', maxEvents: MAX_BATCH_ITEMS, maxBytes: MAX_BATCH_BYTES});
    } finally {
      this.pendingRespond = null;
    }
    if (responded) {
      try {
        this.options.state.syncMemFromStore();
      } catch {
        /* A broken store refuses reads; keep the mem mirror as is. */
      }
      await this.syncDegraded(interp);
    }
    return responded ? settled : undefined;
  }

  /** Mirror a fold degradation into the session: the store really failed
   *  (fenced probe failures never degrade), so degrade exactly as a failed
   *  SessionState write would. Idempotent. */
  private async syncDegraded(interp: EventsInterpreter): Promise<void> {
    const model = interp.deliveryModel;
    if (model.kind === 'open' && model.persistence.kind === 'degraded') {
      await this.options.state.noteStoreUnavailable(model.persistence.warning.message);
    }
  }

  private materialize(view: BatchView): Batch | undefined {
    const events = this.options.state.resolveInbox(view.itemIds.map(String));
    if (events.length === 0) return undefined;
    return {
      batchId: view.batchId,
      count: events.length,
      events,
      text: renderBatch(events, view.batchId),
    };
  }

  private internalize(view: BatchView): InternalBatch | undefined {
    const batch = this.materialize(view);
    if (!batch) return undefined;
    const ids = view.itemIds.map(String);
    return {
      ...batch,
      coreIds: ids,
      claims: view.claims.map(claim => ({claimId: claim.claimId as string, itemIds: claim.itemIds.map(String)})),
    };
  }

  /** The manager stored an observation in the inbox. */
  accepted() {
    this.wake();
  }

  notice(text: string) {
    this.notices.push(text);
    if (this.notices.length > MAX_NOTICES) this.notices.splice(0, this.notices.length - MAX_NOTICES);
    this.wake();
  }

  async takeNotices(): Promise<string[]> {
    return this.notices.splice(0);
  }

  private wake() {
    for (const wake of this.waiters) wake();
    this.waiters.clear();
    if (this.options.route.kind === 'channel') this.scheduleFlush(FLUSH_MS);
  }

  private scheduleFlush(ms: number) {
    if (this.closed || this.cancelFlush) return;
    const clock = this.options.clock;
    const delay = Math.max(ms, this.retryAt - clock.now());
    this.cancelFlush = clock.after(delay, () => {
      this.cancelFlush = undefined;
      void this.flushChannel();
    });
  }

  /** Lease offer: re-serves the memoized batch until it is acked/released. */
  private async offer(): Promise<InternalBatch | undefined> {
    const view = await this.roundTrip('offer');
    if (!view) return undefined;
    return this.internalize(view);
  }

  /** Waits up to waitMs for a batch or notices. */
  async next(waitMs: number, signal?: AbortSignal): Promise<{batch: Batch | undefined; notices: string[]}> {
    const clock = this.options.clock;
    if (this.mode !== 'lease') return {batch: undefined, notices: await this.takeNotices()};
    const deadline = clock.now() + Math.max(0, waitMs);
    while (!this.closed && !signal?.aborted) {
      const batch = await this.offer();
      if (batch || this.notices.length) return {batch, notices: await this.takeNotices()};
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
      if (woken && !this.closed && !signal?.aborted) {
        const offered = this.interp?.deliveryModel;
        if (!offered || offered.kind !== 'open' || offered.offer.kind === 'none') {
          await new Promise<void>(resolve => { clock.after(SETTLE_MS, () => resolve()); });
        }
      }
    }
    return {batch: undefined, notices: await this.takeNotices()};
  }

  async ack(batchId: string): Promise<boolean> {
    const interp = await this.interpOrNull();
    if (!interp) return false;
    const model = interp.deliveryModel;
    if (model.kind !== 'open') return false;
    const offered = model.offer.kind !== 'none' && model.offer.batch.batchId === batchId;
    const handed = model.handedOff.some(batch => batch.batchId === batchId);
    if (!offered && !handed) return false;
    await interp.dispatchDelivery({type: 'batch.acked', batchId});
    await this.syncDegraded(interp);
    this.options.onActivity?.();
    try {
      this.options.state.syncMemFromStore();
    } catch {
      /* A broken store refuses reads; keep the mem mirror as is. */
    }
    return true;
  }

  async release(batchId: string): Promise<boolean> {
    const interp = await this.interpOrNull();
    if (!interp) return false;
    const model = interp.deliveryModel;
    if (model.kind !== 'open') return false;
    const offered = model.offer.kind !== 'none' && model.offer.batch.batchId === batchId;
    const handed = model.handedOff.some(batch => batch.batchId === batchId);
    if (!offered && !handed) return false;
    await interp.dispatchDelivery({type: 'batch.released', batchId});
    await this.syncDegraded(interp);
    try {
      this.options.state.syncMemFromStore();
    } catch {
      /* A broken store refuses reads; keep the mem mirror as is. */
    }
    return true;
  }

  /** read_events: takes the oldest batch now. Destructive: the host receives
   *  the events in the tool result, so the batch is acked inline. */
  async drain(): Promise<{kind: 'batch'; batch: Batch} | {kind: 'empty'}> {
    const view = await this.roundTrip('drain');
    if (!view) return {kind: 'empty'};
    const batch = this.internalize(view);
    if (!batch) return {kind: 'empty'};
    const interp = await this.interpOrNull();
    if (interp) {
      await interp.dispatchDelivery({type: 'batch.acked', batchId: view.batchId});
      await this.syncDegraded(interp);
      try {
        this.options.state.syncMemFromStore();
      } catch {
        /* A broken store refuses reads; keep the mem mirror as is. */
      }
    }
    return {kind: 'batch', batch};
  }

  private async flushChannel() {
    const route = this.options.route;
    if (route.kind !== 'channel' || this.pushing || this.closed) return;
    const batch = await this.offer();
    if (!batch) return;
    const servers = [...new Set(batch.events.map(item => item.server))].join(',');
    const watches = [...new Set(batch.events.map(item => item.watch))].join(',');
    this.pushing = batch;
    try {
      await route.push(batch.text, {batch_id: batch.batchId, count: String(batch.events.length), servers, watches});
      this.pushing = undefined;
      this.pushFailures = 0;
      this.retryAt = 0;
      await this.ack(batch.batchId);
    } catch {
      this.pushing = undefined;
      this.pushFailures++;
      this.retryAt = this.options.clock.now() + Math.min(RETRY_CEILING_MS, RETRY_MS * 2 ** Math.min(this.pushFailures - 1, 5));
      this.cancelFlush?.();
      this.cancelFlush = undefined;
      await this.release(batch.batchId);
      this.scheduleFlush(0);
    }
  }

  close() {
    this.closed = true;
    this.cancelFlush?.();
    this.cancelFlush = undefined;
    this.interp?.close();
    this.interp = null;
    this.interpStore = null;
    for (const wake of this.waiters) wake();
    this.waiters.clear();
  }
}
