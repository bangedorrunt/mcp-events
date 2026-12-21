/**
 * The store interpreter (Phase B step 5 shape, built now so the folds are
 * provable end to end; wired to hosts in a later step — no callers yet).
 *
 * Owns one StateStore handle, the injected clock, and the timers. It
 * executes store/timer arms and feeds outcomes back into the folds as
 * messages; everything else is a HostArm callback, so core never imports
 * a transport. The interpreter decides nothing:
 * - every command executes literally, in order;
 * - outcomes translate to fold messages by fixed rules (a failed claim
 *   renew is a dead claim; a failed write is a store failure);
 * - a store arm that throws or hangs never retries on its own — the fold
 *   re-orders work through its own messages and timers.
 *
 * No second store beside the model: StateStore files are the system of
 * truth; fold models are ephemeral mirrors. The interpreter never invents
 * persistence — reseed payloads come from the fold, which got them from
 * a store.failed readable queue.
 */

import {EventsClientError, EventsClientErrorCode} from '../errors.js';
import {
  createDeliveryFold,
  initialDelivery,
  type BatchView,
  type ClaimId,
  type CoalesceTag,
  type DeliveryCmd,
  type DeliveryFold,
  type DeliveryModel,
  type DeliveryMsg,
  type ItemDescriptor,
  type ItemId,
} from './delivery.js';
import {createNotices, NOTICE_DEFAULT_CAPACITY, noticeFold, type NoticeCmd, type NoticeModel, type NoticeMsg} from './notice.js';
import {
  initialWatch,
  watchLifecycleFold,
  type WatchLifecycleCmd,
  type WatchLifecycleMsg,
  type WatchRuntimeState,
} from './watch-lifecycle.js';
import {
  initialClient,
  protocolFold,
  type ClientCmd,
  type ClientModel,
  type ClientMsg,
  type ObservationDescriptor,
  type TransportEndpoint,
} from './client-protocol.js';
import type {PendingItemV1, WatchPhase, WatchStatus} from '../state/types.js';
import type {StateStore} from '../state/store.js';

export type Clock = () => number;
export const systemClock: Clock = () => Date.now();

export interface TimerControl {
  schedule(tag: string, ms: number, fire: () => void): unknown;
  cancel(handle: unknown): void;
}

export function systemTimers(): TimerControl {
  return {
    schedule(tag: string, ms: number, fire: () => void): unknown {
      const handle = setTimeout(fire, Math.max(0, ms));
      // Retry timers stay referenced: an idle process (loop asleep in
      // kevent with no other ref'd work) never wakes for an unref'd timer,
      // so a dead stream would never reconnect on a quiet seat.
      if (tag !== 'retry' && typeof (handle as {unref?: unknown}).unref === 'function') {
        (handle as unknown as {unref(): void}).unref();
      }
      return handle;
    },
    cancel(handle: unknown): void {
      clearTimeout(handle as Parameters<typeof clearTimeout>[0]);
    },
  };
}

/** Host-side effects. Every arm runs only what a fold returned. */
export interface HostArms {
  notifyText(text: string): void | Promise<void>;
  notifyStatus(status: ClientModel['status'], watchId?: string): void | Promise<void>;
  respondBatch(batch: BatchView): void | Promise<void>;
  respondEmpty(reason: string): void | Promise<void>;
  /**
   * Wake the parked coalesce waiter for a tag whose fold timer elapsed.
   * Optional: only hosts that arm coalesce timers implement it; the fold
   * only emits notify.coalesced after a coalesce.request armed one.
   */
  coalesceElapsed?(tag: CoalesceTag): void | Promise<void>;
  /**
   * End a parked wait for a tag whose fold-owned deadline elapsed.
   * Optional: only hosts that arm deadline timers implement it; the fold
   * only emits notify.deadlineElapsed after a deadline.request armed one.
   */
  deadlineElapsed?(tag: CoalesceTag): void | Promise<void>;
  persistPhase(watchId: string, phase: WatchPhase, status: WatchStatus): void | Promise<void>;
  clientStart(watchId: string): void | Promise<void>;
  clientStop(watchId: string): void | Promise<void>;
  transportFetchPage(cursor: string | null): void | Promise<void>;
  transportOpenStream(cursor: string | null): void | Promise<void>;
  deliverObservation(observation: ObservationDescriptor): void | Promise<void>;
  checkpointWrite(cursor: string | null, watchId?: string): void | Promise<void>;
}

export type InterpreterOptions = {
  /** Uninitialized store handle; start() initializes it. */
  store: StateStore;
  arms: HostArms;
  /** Owner stamped on store.claim orders. */
  owner: string;
  /** Claim ceiling forwarded to the delivery fold's renewal cadence. */
  claimCeilingMs?: number;
  clock?: Clock;
  timers?: TimerControl;
  /** Jitter source for hang timeouts only; folds stay deterministic. */
  rng?: () => number;
  /** Abandon a store op after this long and translate the hang. */
  opTimeoutMs?: number;
  maxSeen?: number;
  noticeCapacity?: number;
};

/** Hang abandonment: opTimeoutMs scaled by one rng draw in [0.5, 1]. */
export const DEFAULT_OP_TIMEOUT_MS = 30_000;

type Slot = {kind: 'delivery'} | {kind: 'notice'} | {kind: 'watch'; id: string} | {kind: 'client'; id: string};

function slotKey(slot: Slot): string {
  return slot.kind === 'watch' || slot.kind === 'client' ? `${slot.kind}:${slot.id}` : slot.kind;
}

function describeItem(item: PendingItemV1): ItemDescriptor {
  // Pending rows may carry the legacy stored envelope
  // {server, watch, observation}; unwrap it to the inner observation.
  const outer = item.observation as unknown as {
    type?: unknown;
    observation?: unknown;
  };
  const inner = outer !== null && typeof outer === 'object' && outer.type === undefined && typeof outer.observation === 'object' && outer.observation !== null
    ? (outer.observation as {type?: unknown})
    : outer;
  const kind = inner.type === 'event' ? 'event' : inner.type === 'gap' ? 'gap' : 'status';
  return {
    id: item.id as ItemId,
    watch: item.watchKey,
    kind,
    byteLength: Buffer.byteLength(JSON.stringify(item.observation), 'utf8'),
  };
}

function isFenceError(error: unknown): boolean {
  return error instanceof EventsClientError && error.code === EventsClientErrorCode.InvalidOptions;
}

export class EventsInterpreter {
  private readonly store: StateStore;
  private readonly arms: HostArms;
  private readonly owner: string;
  private readonly clock: Clock;
  private readonly timers: TimerControl;
  private readonly rng: () => number;
  private readonly opTimeoutMs: number;
  private readonly deliveryFold: DeliveryFold;
  private delivery: DeliveryModel = initialDelivery();
  private notices: NoticeModel;
  private readonly maxSeen: number | undefined;
  private readonly watches = new Map<string, WatchRuntimeState>();
  /** Armed watchSettled/clientSettled finishers, by id; each resolves with the model current when it runs. */
  private readonly watchWaiters = new Map<string, Set<() => void>>();
  private readonly clientWaiters = new Map<string, Set<() => void>>();
  /** Every unresolved settle finisher, armed or still behind the queue; close runs them all. */
  private readonly settles = new Set<() => void>();
  private readonly clients = new Map<string, ClientModel>();
  private readonly transports = new Map<string, TransportEndpoint>();
  private readonly timerHandles = new Map<string, unknown>();
  private readonly opTimers = new Set<unknown>();
  private queue: Array<() => Promise<void>> = [];
  private pumping = false;
  private started = false;
  private closed = false;
  /** Unexpected failures (host-arm throws, bugs). Tests assert this stays empty on happy paths. */
  readonly errors: unknown[] = [];

  constructor(options: InterpreterOptions) {
    this.store = options.store;
    this.arms = options.arms;
    this.owner = options.owner;
    this.clock = options.clock ?? systemClock;
    this.timers = options.timers ?? systemTimers();
    this.rng = options.rng ?? Math.random;
    this.opTimeoutMs = options.opTimeoutMs ?? DEFAULT_OP_TIMEOUT_MS;
    this.deliveryFold = createDeliveryFold({
      owner: options.owner,
      ...(options.claimCeilingMs === undefined ? {} : {claimCeilingMs: options.claimCeilingMs}),
    });
    this.notices = createNotices(options.noticeCapacity ?? NOTICE_DEFAULT_CAPACITY);
    this.maxSeen = options.maxSeen;
  }

  get deliveryModel(): DeliveryModel {
    return this.delivery;
  }

  get noticeModel(): NoticeModel {
    return this.notices;
  }

  /** The client fold model for a watch; undefined until its first message. */
  clientModel(id: string): ClientModel | undefined {
    return this.clients.get(id);
  }

  /**
   * Attach the transport runner for a watch. Its fetchPage/openStream/relist
   * run before the HostArms transport callbacks for that watch's commands;
   * detach (or close) falls back to the arms.
   */
  attachTransport(id: string, endpoint: TransportEndpoint): void {
    this.transports.set(id, endpoint);
  }

  /** Detach the runner, drop the watch's client model and cancel its timers. */
  detachTransport(id: string): void {
    this.transports.delete(id);
    this.clients.delete(id);
    for (const finish of [...this.clientWaiters.get(id) ?? []]) finish();
    const prefix = `client:${id}:`;
    for (const [key, handle] of this.timerHandles) {
      if (!key.startsWith(prefix)) continue;
      this.timerHandles.delete(key);
      try {
        this.timers.cancel(handle);
      } catch (error) {
        this.errors.push(error);
      }
    }
  }

  watchModel(id: string): WatchRuntimeState | undefined {
    return this.watches.get(id);
  }

  /**
   * Resolves when the watch fold for id leaves `starting` (running, failed,
   * stopped or expired) — the shared replacement for per-adapter poll loops.
   * The model is read only after every dispatch queued before this call has
   * folded: a dispatch made while the queue pumps returns before it runs, so
   * reading at once would miss a just-requested start. Resolves then when
   * the model is missing or already settled. The caller timeout fires on
   * interpreter timers (fake-clock friendly) and resolves with whatever the
   * model is then; it also bounds the wait for the queue. Close resolves
   * every pending waiter so entry.start can never hang.
   */
  async watchSettled(id: string, options?: {timeoutMs?: number}): Promise<WatchRuntimeState | undefined> {
    if (this.closed) return this.watches.get(id);
    return new Promise<WatchRuntimeState | undefined>(resolve => {
      let timer: unknown;
      const finish = (): void => {
        if (!this.settles.delete(finish)) return;
        this.unarm(this.watchWaiters, id, finish);
        try {
          this.timers.cancel(timer);
        } catch {}
        resolve(this.watches.get(id));
      };
      this.settles.add(finish);
      timer = this.timers.schedule('watch.settled', Math.max(0, options?.timeoutMs ?? 2000), finish);
      this.afterQueued(() => {
        const model = this.watches.get(id);
        if (this.closed || !model || model.state !== 'starting') finish();
        else this.arm(this.watchWaiters, id, finish);
      });
    });
  }

  /** Wake every waiter whose model just left `starting`. */
  private settleWatchWaiters(id: string): void {
    const model = this.watches.get(id);
    if (model && model.state === 'starting') return;
    for (const finish of [...this.watchWaiters.get(id) ?? []]) finish();
  }

  /**
   * Resolves when the client fold for id leaves its opening phases
   * (`starting` and backoff `retrying`) for active, failed or stopped.
   * Like watchSettled, the model is read after every dispatch queued before
   * this call has folded. Only await this OUTSIDE a fold arm: arms run inside
   * the dispatch queue, so awaiting fold progress there deadlocks the very
   * dispatches it waits for. Opencode's direct starter uses it; agy/pi/claude
   * continue via arms. Close and detach resolve every pending waiter.
   */
  async clientSettled(id: string): Promise<ClientModel | undefined> {
    if (this.closed) return this.clients.get(id);
    return new Promise<ClientModel | undefined>(resolve => {
      const finish = (): void => {
        if (!this.settles.delete(finish)) return;
        this.unarm(this.clientWaiters, id, finish);
        resolve(this.clients.get(id));
      };
      this.settles.add(finish);
      this.afterQueued(() => {
        const model = this.clients.get(id);
        if (this.closed || !model || (model.status.state !== 'starting' && model.status.state !== 'retrying')) finish();
        else this.arm(this.clientWaiters, id, finish);
      });
    });
  }

  /** Wake every waiter whose client model just settled. */
  private settleClientWaiters(id: string): void {
    const model = this.clients.get(id);
    if (model && (model.status.state === 'starting' || model.status.state === 'retrying')) return;
    for (const finish of [...this.clientWaiters.get(id) ?? []]) finish();
  }

  /** Run check once everything already queued has folded; at once when idle. */
  private afterQueued(check: () => void): void {
    if (this.pumping) this.queue.push(async () => check());
    else check();
  }

  private arm(waiters: Map<string, Set<() => void>>, id: string, finish: () => void): void {
    let set = waiters.get(id);
    if (!set) {
      set = new Set();
      waiters.set(id, set);
    }
    set.add(finish);
  }

  private unarm(waiters: Map<string, Set<() => void>>, id: string, finish: () => void): void {
    const set = waiters.get(id);
    if (!set) return;
    set.delete(finish);
    if (set.size === 0) waiters.delete(id);
  }

  /** Initialize the store. Rejects on construction failure with nothing armed. */
  async start(): Promise<void> {
    if (this.started) return;
    await this.store.initialize();
    this.started = true;
  }

  /** Shut down: cancel every timer, drop queued work, ignore late settlements. */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const handle of this.timerHandles.values()) {
      try {
        this.timers.cancel(handle);
      } catch (error) {
        this.errors.push(error);
      }
    }
    this.timerHandles.clear();
    for (const finish of [...this.settles]) finish();
    for (const handle of this.opTimers) {
      try {
        this.timers.cancel(handle);
      } catch (error) {
        this.errors.push(error);
      }
    }
    this.opTimers.clear();
    this.queue = [];
  }

  async dispatchDelivery(msg: DeliveryMsg): Promise<void> {
    return this.dispatch({kind: 'delivery'}, () => {
      const result = this.deliveryFold(this.delivery, msg);
      this.delivery = result.model;
      return this.execute({kind: 'delivery'}, result.cmds);
    });
  }

  async dispatchNotice(msg: NoticeMsg): Promise<void> {
    return this.dispatch({kind: 'notice'}, () => {
      const result = noticeFold(this.notices, msg);
      this.notices = result.model;
      return this.execute({kind: 'notice'}, result.cmds);
    });
  }

  async dispatchWatch(id: string, msg: WatchLifecycleMsg): Promise<void> {
    return this.dispatch({kind: 'watch', id}, () => {
      const current = this.watches.get(id) ?? initialWatch();
      const result = watchLifecycleFold(current, msg);
      this.watches.set(id, result.model);
      this.settleWatchWaiters(id);
      return this.execute({kind: 'watch', id}, result.cmds);
    });
  }

  async dispatchClient(id: string, msg: ClientMsg): Promise<void> {
    return this.dispatch({kind: 'client', id}, () => {
      const current = this.clients.get(id) ?? initialClient(this.maxSeen === undefined ? undefined : {maxSeen: this.maxSeen});
      const result = protocolFold(current, msg);
      this.clients.set(id, result.model);
      this.settleClientWaiters(id);
      return this.execute({kind: 'client', id}, result.cmds);
    });
  }

  private dispatch(_slot: Slot, work: () => Promise<void>): Promise<void> {
    if (this.closed) return Promise.resolve();
    if (this.pumping) {
      this.queue.push(work);
      return Promise.resolve();
    }
    this.queue.push(work);
    return this.drain();
  }

  private async drain(): Promise<void> {
    if (this.pumping) return;
    this.pumping = true;
    try {
      while (this.queue.length > 0 && !this.closed) {
        const work = this.queue.shift()!;
        try {
          await work();
        } catch (error) {
          this.errors.push(error);
        }
      }
    } finally {
      this.pumping = false;
    }
  }

  private armTimer(slot: Slot, tag: string, ms: number, fire: () => void): void {
    const key = `${slotKey(slot)}:${tag}`;
    const prev = this.timerHandles.get(key);
    if (prev !== undefined) {
      try {
        this.timers.cancel(prev);
      } catch (error) {
        this.errors.push(error);
      }
    }
    if (this.closed) return;
    this.timerHandles.set(key, this.timers.schedule(tag, Math.max(0, ms), fire));
  }

  private disarmTimer(slot: Slot, tag: string): void {
    const key = `${slotKey(slot)}:${tag}`;
    const handle = this.timerHandles.get(key);
    if (handle === undefined) return;
    this.timerHandles.delete(key);
    try {
      this.timers.cancel(handle);
    } catch (error) {
      this.errors.push(error);
    }
  }

  private fireTimer(slot: Slot, tag: string): void {
    if (this.closed) return;
    this.timerHandles.delete(`${slotKey(slot)}:${tag}`);
    const now = this.clock();
    if (slot.kind === 'delivery') {
      if (tag === 'renew' || tag === 'store-retry' || tag === 'wait' || tag === 'relay') {
        void this.dispatch(slot, async () => {
          const result = this.deliveryFold(this.delivery, {type: 'timer.elapsed', tag});
          this.delivery = result.model;
          await this.execute(slot, result.cmds);
        });
      }
      return;
    }
    if (slot.kind === 'watch') {
      const id = slot.id;
      if (tag === 'retry') {
        void this.dispatch(slot, async () => {
          const current = this.watches.get(id) ?? initialWatch();
          const result = watchLifecycleFold(current, {type: 'retry.elapsed', nowMs: now});
          this.watches.set(id, result.model);
          this.settleWatchWaiters(id);
          await this.execute(slot, result.cmds);
        });
      } else if (tag === 'expiry') {
        void this.dispatch(slot, async () => {
          const current = this.watches.get(id) ?? initialWatch();
          const result = watchLifecycleFold(current, {type: 'expiry.fired', nowMs: now});
          this.watches.set(id, result.model);
          this.settleWatchWaiters(id);
          await this.execute(slot, result.cmds);
        });
      }
      return;
    }
    if (slot.kind === 'client') {
      const id = slot.id;
      void this.dispatch(slot, async () => {
        const current = this.clients.get(id) ?? initialClient(this.maxSeen === undefined ? undefined : {maxSeen: this.maxSeen});
        const result = protocolFold(current, {type: 'tick', nowMs: now});
        this.clients.set(id, result.model);
        this.settleClientWaiters(id);
        await this.execute(slot, result.cmds);
      });
    }
  }

  private async callHost(work: () => void | Promise<void>): Promise<void> {
    try {
      await work();
    } catch (error) {
      this.errors.push(error);
    }
  }

  private async runOp<T>(what: string, op: () => Promise<T>): Promise<{ok: true; value: T} | {ok: false; error: unknown}> {
    const timeoutMs = Math.max(0, this.opTimeoutMs * (0.5 + 0.5 * this.rng()));
    return new Promise(resolve => {
      let done = false;
      const handle = this.timers.schedule(`op:${what}`, timeoutMs, () => {
        if (done) return;
        done = true;
        this.opTimers.delete(handle);
        resolve({ok: false as const, error: new Error(`store op timed out: ${what}`)});
      });
      this.opTimers.add(handle);
      const settle = (outcome: {ok: true; value: T} | {ok: false; error: unknown}): void => {
        if (done) return;
        done = true;
        this.opTimers.delete(handle);
        try {
          this.timers.cancel(handle);
        } catch {}
        resolve(outcome);
      };
      op().then(
        value => settle({ok: true as const, value}),
        error => settle({ok: false as const, error}),
      );
    });
  }

  /**
   * Evidence-based recovery: a store arm that succeeds while the fold is
   * degraded proves writability again, so report ready. The fold clears
   * the retry timer; the pending claim (if any) resolves through its own
   * items.stored round trip.
   */
  private async maybeRecover(): Promise<void> {
    if (this.delivery.kind !== 'open' || this.delivery.persistence.kind !== 'degraded') return;
    await this.dispatch({kind: 'delivery'}, async () => {
      const result = this.deliveryFold(this.delivery, {type: 'store.ready'});
      this.delivery = result.model;
      await this.execute({kind: 'delivery'}, result.cmds);
    });
  }

  private async readReadableQueue(): Promise<PendingItemV1[]> {
    try {
      return this.store.readPending().items ?? [];
    } catch {
      return [];
    }
  }

  private claimIdFor(owner: string, items: PendingItemV1[]): string | undefined {
    const ids = items.map(item => item.id);
    return this.store
      .readPending()
      .inflight?.find(claim => claim.owner === owner && ids.every(id => claim.itemIds.includes(id)))?.id;
  }

  private async onStoreFailure(error: unknown, op: 'claim' | 'renew' | 'ack' | 'dropStatus' | 'reseed'): Promise<void> {
    const readableQueue = await this.readReadableQueue();
    await this.dispatch({kind: 'delivery'}, async () => {
      const message = error instanceof Error ? error.message : String(error);
      const result = this.deliveryFold(this.delivery, {
        type: 'store.failed',
        error: message,
        readableQueue,
        op,
      });
      this.delivery = result.model;
      await this.execute({kind: 'delivery'}, result.cmds);
    });
  }

  private async onProbeFailure(claimId: ClaimId): Promise<void> {
    await this.dispatch({kind: 'delivery'}, async () => {
      const result = this.deliveryFold(this.delivery, {type: 'claim.probeFailed', claimId});
      this.delivery = result.model;
      await this.execute({kind: 'delivery'}, result.cmds);
    });
  }

  private async execute(
    slot: Slot,
    cmds: ReadonlyArray<DeliveryCmd | NoticeCmd | WatchLifecycleCmd | ClientCmd>,
  ): Promise<void> {
    for (const cmd of cmds) {
      if (this.closed) return;
      switch (cmd.type) {
        case 'store.claim': {
          const result = await this.runOp('claim', () =>
            this.store.claimPending({
              owner: cmd.owner,
              max: cmd.max,
              ceilingMs: cmd.ceilingMs,
              ...(cmd.watchKey === undefined ? {} : {watchKey: cmd.watchKey}),
            }),
          );
          if (!result.ok) {
            await this.onStoreFailure(result.error, 'claim');
            break;
          }
          if (result.value.length === 0) {
            // Nothing claimable: report the empty round trip so an open
            // demand resolves instead of hanging on a silent claim.
            await this.dispatch({kind: 'delivery'}, async () => {
              const next = this.deliveryFold(this.delivery, {type: 'items.stored', items: [], claimId: null});
              this.delivery = next.model;
              await this.execute({kind: 'delivery'}, next.cmds);
            });
            await this.maybeRecover();
            break;
          }
          let claimId: string | undefined;
          try {
            claimId = this.claimIdFor(cmd.owner, result.value);
          } catch (error) {
            await this.onStoreFailure(error, 'claim');
            break;
          }
          if (claimId === undefined) {
            await this.onStoreFailure(new Error('claim record missing after claimPending'), 'claim');
            break;
          }
          const items = result.value;
          await this.dispatch({kind: 'delivery'}, async () => {
            const next = this.deliveryFold(this.delivery, {
              type: 'items.stored',
              items: items.map(describeItem),
              claimId: claimId as ClaimId,
            });
            this.delivery = next.model;
            await this.execute({kind: 'delivery'}, next.cmds);
          });
          await this.maybeRecover();
          break;
        }
        case 'store.ack':
        case 'store.dropStatus': {
          const result = await this.runOp(cmd.type, () =>
            this.store.acknowledgeClaim(cmd.claimId as string, {itemIds: [...cmd.itemIds], owner: this.owner}),
          );
          if (!result.ok) {
            if (isFenceError(result.error)) await this.onProbeFailure(cmd.claimId);
            else await this.onStoreFailure(result.error, cmd.type === 'store.dropStatus' ? 'dropStatus' : 'ack');
          } else {
            await this.maybeRecover();
          }
          break;
        }
        case 'store.release': {
          const result = await this.runOp('release', () => this.store.releaseClaim(cmd.claimId as string, this.owner));
          if (!result.ok) this.errors.push(result.error);
          break;
        }
        case 'store.renew': {
          const result = await this.runOp('renew', () => this.store.renewClaim(this.owner, cmd.claimId as string));
          if (!result.ok) {
            if (isFenceError(result.error)) await this.onProbeFailure(cmd.claimId);
            else await this.onStoreFailure(result.error, 'renew');
          } else {
            await this.maybeRecover();
            await this.dispatch({kind: 'delivery'}, async () => {
              const next = this.deliveryFold(this.delivery, {type: 'claim.renewed', claimId: cmd.claimId});
              this.delivery = next.model;
              await this.execute({kind: 'delivery'}, next.cmds);
            });
          }
          break;
        }
        case 'store.reseed': {
          const result = await this.runOp('reseed', () => this.store.replacePendingItems([...cmd.items]));
          if (!result.ok) {
            // A failed reseed still reports: the fold decides (re-arm only),
            // the interpreter never swallows a store outcome.
            await this.onStoreFailure(result.error, 'reseed');
          }
          break;
        }
        case 'timer.schedule': {
          this.armTimer(slot, cmd.tag, cmd.ms, () => this.fireTimer(slot, cmd.tag));
          break;
        }
        case 'timer.cancel': {
          this.disarmTimer(slot, cmd.tag);
          break;
        }
        case 'notify.text': {
          await this.callHost(() => this.arms.notifyText(cmd.text));
          break;
        }
        case 'notify.emit': {
          for (const text of cmd.texts) {
            if (this.closed) return;
            await this.callHost(() => this.arms.notifyText(text));
          }
          break;
        }
        case 'notify.status': {
          await this.callHost(() => this.arms.notifyStatus(cmd.status, slot.kind === 'client' ? slot.id : undefined));
          break;
        }
        case 'respond.batch': {
          await this.callHost(() => this.arms.respondBatch(cmd.batch));
          break;
        }
        case 'respond.empty': {
          await this.callHost(() => this.arms.respondEmpty(cmd.reason));
          break;
        }
        case 'notify.coalesced': {
          await this.callHost(() => this.arms.coalesceElapsed?.(cmd.tag));
          break;
        }
        case 'notify.deadlineElapsed': {
          await this.callHost(() => this.arms.deadlineElapsed?.(cmd.tag));
          break;
        }
        case 'persist.phase': {
          if (slot.kind !== 'watch') break;
          await this.callHost(() => this.arms.persistPhase(slot.id, cmd.phase, cmd.status));
          break;
        }
        case 'client.start': {
          if (slot.kind !== 'watch') break;
          await this.callHost(() => this.arms.clientStart(slot.id));
          break;
        }
        case 'client.stop': {
          if (slot.kind !== 'watch') break;
          await this.callHost(() => this.arms.clientStop(slot.id));
          break;
        }
        // Transport commands run detached: streams and long polls outlive the
        // dispatch that armed them, and the runner reports back through new
        // dispatches. Awaiting them here would stall the queue behind an
        // open stream. Failures still land in errors via callHost.
        case 'transport.fetchPage': {
          const runner = slot.kind === 'client' ? this.transports.get(slot.id) : undefined;
          if (runner) void this.callHost(() => runner.fetchPage(cmd.cursor));
          else await this.callHost(() => this.arms.transportFetchPage(cmd.cursor));
          break;
        }
        case 'transport.openStream': {
          const runner = slot.kind === 'client' ? this.transports.get(slot.id) : undefined;
          if (runner) void this.callHost(() => runner.openStream(cmd.cursor));
          else await this.callHost(() => this.arms.transportOpenStream(cmd.cursor));
          break;
        }
        case 'transport.relist': {
          const runner = slot.kind === 'client' ? this.transports.get(slot.id) : undefined;
          if (runner) void this.callHost(() => runner.relist());
          break;
        }
        case 'transport.stop': {
          const runner = slot.kind === 'client' ? this.transports.get(slot.id) : undefined;
          if (runner) void this.callHost(() => runner.stop(cmd.reason, cmd.replayComplete));
          break;
        }
        case 'deliver.observation': {
          await this.callHost(() => this.arms.deliverObservation(cmd.observation));
          break;
        }
        case 'checkpoint.write': {
          await this.callHost(() => this.arms.checkpointWrite(cmd.cursor, slot.kind === 'client' ? slot.id : undefined));
          break;
        }
      }
    }
  }
}
