import {describe, expect, it, vi} from 'vitest';
import {EventsClientError, EventsClientErrorCode} from '../../src/errors.js';
import type {StateStore} from '../../src/state/store.js';
import type {PendingItemV1} from '../../src/state/types.js';
import {
  EventsInterpreter,
  systemTimers,
  type HostArms,
  type TimerControl,
} from '../../src/fold/interpreter.js';
import type {BatchView} from '../../src/fold/delivery.js';
import type {ClientModel} from '../../src/fold/client-protocol.js';

const fenceError = (message = 'unknown claim'): EventsClientError =>
  new EventsClientError(EventsClientErrorCode.InvalidOptions, message);
const writeError = (message = 'write failed'): EventsClientError =>
  new EventsClientError(EventsClientErrorCode.StateWriteFailed, message);

type OpName = 'initialize' | 'claim' | 'ack' | 'renew' | 'release' | 'reseed';

function pendingItem(id: string): PendingItemV1 {
  return {
    id,
    watchKey: 'w1',
    observation: {type: 'event', event: {eventId: id, name: 'test', timestamp: '2026-01-01T00:00:00.000Z', data: {}}},
    enqueuedAt: '2026-01-01T00:00:00.000Z',
  };
}

class ScriptStore {
  calls: Array<{op: OpName; detail?: unknown}> = [];
  pending: PendingItemV1[] = [];
  inflight: Array<{id: string; owner: string; itemIds: string[]}> = [];
  behavior: Partial<Record<OpName, 'ok' | 'throw' | 'hang'>> = {};
  throwError: Partial<Record<OpName, unknown>> = {};
  private hung: Array<() => void> = [];
  private claimSeq = 0;

  private gate(op: OpName): Promise<'go'> {
    const mode = this.behavior[op] ?? 'ok';
    if (mode === 'hang') {
      return new Promise<'go'>(resolve => {
        this.hung.push(() => resolve('go'));
      });
    }
    if (mode === 'throw') throw this.throwError[op] ?? new Error(`no scripted error for ${op}`);
    return Promise.resolve('go');
  }

  releaseHung(): void {
    const waiting = this.hung.splice(0);
    for (const resolve of waiting) resolve();
  }

  asStore(): StateStore {
    return this as unknown as StateStore;
  }

  async initialize(): Promise<void> {
    this.calls.push({op: 'initialize'});
    await this.gate('initialize');
  }

  readPending(): {items: PendingItemV1[]; inflight: Array<{id: string; owner: string; itemIds: string[]}>} {
    return {items: [...this.pending], inflight: [...this.inflight]};
  }

  async claimPending(options: {owner: string; max: number}): Promise<PendingItemV1[]> {
    this.calls.push({op: 'claim', detail: {owner: options.owner, max: options.max}});
    await this.gate('claim');
    const claimedIds = new Set(this.inflight.flatMap(c => c.itemIds));
    const items = this.pending.filter(item => !claimedIds.has(item.id)).slice(0, Math.max(0, options.max));
    if (items.length === 0) return [];
    const id = `claim-${++this.claimSeq}`;
    this.inflight.push({id, owner: options.owner, itemIds: items.map(item => item.id)});
    return items;
  }

  async acknowledgeClaim(claimId: string, options?: {itemIds?: readonly string[]}): Promise<void> {
    const ids = [...(options?.itemIds ?? [])];
    this.calls.push({op: 'ack', detail: {claimId, itemIds: ids}});
    await this.gate('ack');
    this.pending = this.pending.filter(item => !ids.includes(item.id));
    for (const claim of this.inflight) claim.itemIds = claim.itemIds.filter(id => !ids.includes(id));
  }

  async renewClaim(_owner: string, claimId: string): Promise<void> {
    this.calls.push({op: 'renew', detail: {claimId}});
    await this.gate('renew');
  }

  async releaseClaim(claimId: string): Promise<boolean> {
    this.calls.push({op: 'release', detail: {claimId}});
    await this.gate('release');
    const before = this.inflight.length;
    this.inflight = this.inflight.filter(claim => claim.id !== claimId);
    return this.inflight.length < before;
  }

  async replacePendingItems(items: PendingItemV1[]): Promise<void> {
    this.calls.push({op: 'reseed', detail: {count: items.length}});
    await this.gate('reseed');
    this.pending = [...items];
  }
}

function fakeTimers(): {
  control: TimerControl;
  pending: Map<number, {tag: string; ms: number; fire: () => void}>;
  fireTag(tag: string): number;
  fireAll(): void;
} {
  let nextId = 1;
  const pending = new Map<number, {tag: string; ms: number; fire: () => void}>();
  return {
    control: {
      schedule: (tag: string, ms: number, fire: () => void) => {
        const id = nextId++;
        pending.set(id, {tag, ms, fire});
        return id;
      },
      cancel: (handle: unknown) => {
        pending.delete(handle as number);
      },
    },
    pending,
    fireTag(tag: string): number {
      const due = [...pending.entries()].filter(([, timer]) => timer.tag === tag);
      for (const [id, timer] of due) {
        pending.delete(id);
        timer.fire();
      }
      return due.length;
    },
    fireAll(): void {
      const all = [...pending.values()];
      pending.clear();
      for (const timer of all) timer.fire();
    },
  };
}

type ArmCalls = {
  notifyText: string[];
  notifyStatus: ClientModel['status'][];
  respondBatch: BatchView[];
  respondEmpty: string[];
  persistPhase: Array<{watchId: string; phase: string; status: string}>;
  clientStart: string[];
  clientStop: string[];
  transportFetchPage: Array<string | null>;
  transportOpenStream: Array<string | null>;
  deliverObservation: unknown[];
  checkpointWrite: Array<string | null>;
  coalesceElapsed: string[];
  deadlineElapsed: string[];
  /** Cross-arm order log for deliver-then-advance proofs. */
  order: string[];
};

function recordingArms(): {arms: HostArms; calls: ArmCalls} {
  const calls: ArmCalls = {
    notifyText: [],
    notifyStatus: [],
    respondBatch: [],
    respondEmpty: [],
    persistPhase: [],
    clientStart: [],
    clientStop: [],
    transportFetchPage: [],
    transportOpenStream: [],
    deliverObservation: [],
    checkpointWrite: [],
    coalesceElapsed: [],
    deadlineElapsed: [],
    order: [],
  };
  const arms: HostArms = {
    notifyText: async text => {
      calls.notifyText.push(text);
    },
    notifyStatus: async status => {
      calls.notifyStatus.push(status);
    },
    respondBatch: async batch => {
      calls.respondBatch.push(batch);
    },
    respondEmpty: async reason => {
      calls.respondEmpty.push(reason);
    },
    persistPhase: async (watchId, phase, status) => {
      calls.persistPhase.push({watchId, phase, status});
    },
    clientStart: async watchId => {
      calls.clientStart.push(watchId);
    },
    clientStop: async watchId => {
      calls.clientStop.push(watchId);
    },
    transportFetchPage: async cursor => {
      calls.transportFetchPage.push(cursor);
      calls.order.push(`fetch:${cursor ?? 'null'}`);
    },
    transportOpenStream: async cursor => {
      calls.transportOpenStream.push(cursor);
      calls.order.push(`stream:${cursor ?? 'null'}`);
    },
    deliverObservation: async observation => {
      calls.deliverObservation.push(observation);
      calls.order.push(`deliver:${JSON.stringify(observation)}`);
    },
    checkpointWrite: async cursor => {
      calls.checkpointWrite.push(cursor);
      calls.order.push(`checkpoint:${cursor ?? 'null'}`);
    },
    coalesceElapsed: async tag => {
      calls.coalesceElapsed.push(tag);
    },
    deadlineElapsed: async tag => {
      calls.deadlineElapsed.push(tag);
    },
  };
  return {arms, calls};
}

function setup(options?: {store?: ScriptStore; opTimeoutMs?: number; maxSeen?: number}) {
  const store = options?.store ?? new ScriptStore();
  const timers = fakeTimers();
  let now = 1000;
  const {arms, calls} = recordingArms();
  const interp = new EventsInterpreter({
    store: store.asStore(),
    arms,
    owner: 'owner-1',
    clock: () => now,
    timers: timers.control,
    rng: () => 1,
    opTimeoutMs: options?.opTimeoutMs ?? 5000,
    ...(options?.maxSeen === undefined ? {} : {maxSeen: options.maxSeen}),
  });
  return {
    store,
    timers,
    arms,
    calls,
    interp,
    setNow: (value: number) => {
      now = value;
    },
  };
}

const ops = (store: ScriptStore, op: OpName): number => store.calls.filter(call => call.op === op).length;

describe('system timers', () => {
  it('keeps retry timers referenced so an idle loop still wakes for them', () => {
    const timers = systemTimers();
    const retry = timers.schedule('retry', 60_000, () => {}) as {hasRef?: () => boolean};
    const other = timers.schedule('renew', 60_000, () => {}) as {hasRef?: () => boolean};
    expect(retry.hasRef?.()).not.toBe(false);
    expect(other.hasRef?.()).toBe(false);
    timers.cancel(retry);
    timers.cancel(other);
  });
});

describe('store interpreter', () => {
  it('runs the demand round trip: claim, serve, ack, quiet', async () => {
    const {store, timers, calls, interp} = setup();
    store.pending = [pendingItem('e1'), pendingItem('e2')];
    await interp.start();
    // The drain claims; the fresh claim proves liveness, so the batch
    // serves in the same round trip — no second demand needed.
    await interp.dispatchDelivery({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(ops(store, 'claim')).toBe(1);
    expect(calls.respondBatch).toHaveLength(1);
    const batch = calls.respondBatch[0]!;
    expect(batch.itemIds).toEqual(['e1', 'e2']);
    expect(ops(store, 'renew')).toBe(0);
    await interp.dispatchDelivery({type: 'batch.acked', batchId: batch.batchId});
    expect(ops(store, 'ack')).toBe(1);
    expect(store.pending).toEqual([]);
    expect(interp.errors).toEqual([]);
    expect(timers.pending.size).toBe(0);
    interp.close();
    expect(timers.pending.size).toBe(0);
  });

  it('degrades on write failure, retries the pending claim, recovers on success', async () => {
    const {store, timers, calls, interp} = setup();
    store.behavior.claim = 'throw';
    store.throwError.claim = writeError('disk full');
    await interp.start();
    await interp.dispatchDelivery({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(ops(store, 'claim')).toBe(1);
    // A failed claim never produces a batch for the host: only the empty
    // answer to the demand itself goes out.
    expect(calls.respondBatch).toHaveLength(0);
    expect(calls.respondEmpty).toEqual(['empty']);
    expect(interp.deliveryModel.kind).toBe('open');
    if (interp.deliveryModel.kind !== 'open') throw new Error('unreachable');
    expect(interp.deliveryModel.persistence.kind).toBe('degraded');
    expect(calls.notifyText).toHaveLength(1);
    expect(ops(store, 'reseed')).toBe(1);
    const retryTimers = [...timers.pending.values()].filter(timer => timer.tag === 'store-retry');
    expect(retryTimers).toHaveLength(1);
    // Recovery: the store works again; the retry re-emits the pending claim.
    store.behavior.claim = 'ok';
    store.pending = [pendingItem('e9')];
    timers.fireTag('store-retry');
    await vi.waitFor(() => expect(ops(store, 'claim')).toBe(2));
    // The successful claim proves writability: durable again, timer cancelled.
    await vi.waitFor(() => {
      if (interp.deliveryModel.kind !== 'open') throw new Error('unreachable');
      expect(interp.deliveryModel.persistence).toEqual({kind: 'durable'});
    });
    expect(interp.errors).toEqual([]);
    interp.close();
    expect(timers.pending.size).toBe(0);
  });

  it('feeds a failed reseed back as store.failed without reordering reseed', async () => {
    const {store, timers, calls, interp} = setup();
    store.behavior.claim = 'throw';
    store.throwError.claim = writeError('disk full');
    store.behavior.reseed = 'throw';
    store.throwError.reseed = writeError('still down');
    await interp.start();
    await interp.dispatchDelivery({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    // Claim failed once, reseed failed once: the host was told once, the
    // retry timer is armed once, and nothing loops.
    expect(ops(store, 'claim')).toBe(1);
    expect(ops(store, 'reseed')).toBe(1);
    expect(calls.notifyText).toHaveLength(1);
    expect(calls.respondBatch).toHaveLength(0);
    expect([...timers.pending.values()].filter(timer => timer.tag === 'store-retry')).toHaveLength(1);
    if (interp.deliveryModel.kind !== 'open') throw new Error('unreachable');
    expect(interp.deliveryModel.persistence.kind).toBe('degraded');
    expect(interp.errors).toEqual([]);
    interp.close();
    expect(timers.pending.size).toBe(0);
  });

  it('abandons a hanging op on timeout and ignores its late settlement', async () => {
    const {store, timers, calls, interp} = setup({opTimeoutMs: 1000});
    store.behavior.claim = 'hang';
    await interp.start();
    const drained = interp.dispatchDelivery({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    await vi.waitFor(() => expect(ops(store, 'claim')).toBe(1));
    expect(calls.respondBatch).toHaveLength(0);
    expect([...timers.pending.values()].some(timer => timer.tag === 'op:claim')).toBe(true);
    // Hang timeout fires: translated as a store failure, host answered.
    store.pending = [pendingItem('e1')];
    timers.fireTag('op:claim');
    await drained;
    expect(calls.respondEmpty).toEqual(['empty']);
    if (interp.deliveryModel.kind !== 'open') throw new Error('unreachable');
    expect(interp.deliveryModel.persistence.kind).toBe('degraded');
    // The hung claim finally resolves: ignored, no duplicate round trip.
    const claimsBefore = ops(store, 'claim');
    store.releaseHung();
    await new Promise(resolve => setTimeout(resolve, 0));
    expect(ops(store, 'claim')).toBe(claimsBefore);
    expect(interp.deliveryModel.kind).toBe('open');
    if (interp.deliveryModel.kind !== 'open') throw new Error('unreachable');
    expect(interp.deliveryModel.held).toEqual([]);
    interp.close();
    expect(timers.pending.size).toBe(0);
  });

  it('never renews: probe failures drop everything, nothing is acked', async () => {
    const {store, timers, calls, interp} = setup();
    store.behavior.renew = 'throw';
    store.throwError.renew = fenceError('claim gone');
    store.pending = [pendingItem('e1')];
    await interp.start();
    // Fresh claims serve without probing, so the batch goes out.
    await interp.dispatchDelivery({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(calls.respondBatch).toHaveLength(1);
    const batch = calls.respondBatch[0]!;
    // The renewal timer probes the live claim and fails: the batch drops.
    timers.fireTag('renew');
    await vi.waitFor(() => expect(calls.notifyText.length).toBeGreaterThanOrEqual(1));
    // Acking the dropped batch is a silent no-op: no store ack is attempted.
    await interp.dispatchDelivery({type: 'batch.acked', batchId: batch.batchId});
    expect(ops(store, 'ack')).toBe(0);
    // The dead claim still holds the items in the store, so nothing is
    // claimable until it expires; simulate expiry and confirm redelivery.
    expect(store.inflight).toHaveLength(1);
    store.inflight = [];
    await interp.dispatchDelivery({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(ops(store, 'claim')).toBe(2);
    expect(calls.respondBatch).toHaveLength(2);
    expect(interp.errors).toEqual([]);
    interp.close();
    expect(timers.pending.size).toBe(0);
  });

  it('survives a failure storm without unhandled rejections and recovers after', async () => {
    const {store, timers, calls, interp} = setup();
    const storm = writeError('everything is on fire');
    store.behavior.claim = 'throw';
    store.throwError.claim = storm;
    store.behavior.renew = 'throw';
    store.throwError.renew = storm;
    store.behavior.ack = 'throw';
    store.throwError.ack = storm;
    store.behavior.reseed = 'throw';
    store.throwError.reseed = storm;
    await interp.start();
    await interp.dispatchDelivery({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(ops(store, 'claim')).toBe(1);
    expect(ops(store, 'reseed')).toBe(1);
    if (interp.deliveryModel.kind !== 'open') throw new Error('unreachable');
    expect(interp.deliveryModel.persistence.kind).toBe('degraded');
    // The retry tick re-emits the pending claim into the storm.
    const armed = (): boolean => [...timers.pending.values()].some(timer => timer.tag === 'store-retry');
    timers.fireTag('store-retry');
    await vi.waitFor(() => expect(ops(store, 'claim')).toBe(2));
    await vi.waitFor(() => expect(armed()).toBe(true));
    // The storm passes: the next retry succeeds and the loop recovers.
    store.behavior.claim = 'ok';
    store.behavior.renew = 'ok';
    store.behavior.ack = 'ok';
    store.behavior.reseed = 'ok';
    store.pending = [pendingItem('e7')];
    timers.fireTag('store-retry');
    await vi.waitFor(() => expect(ops(store, 'claim')).toBe(3));
    await vi.waitFor(() => {
      if (interp.deliveryModel.kind !== 'open') throw new Error('unreachable');
      expect(interp.deliveryModel.persistence).toEqual({kind: 'durable'});
    });
    // Reseed failures feed back as store.failed (schedule-only): nothing is
    // recorded, nothing is thrown, the loop stays bounded per tick.
    expect(interp.errors).toEqual([]);
    expect(calls.respondEmpty.length).toBeGreaterThanOrEqual(1);
    interp.close();
    expect(timers.pending.size).toBe(0);
  });

  it('fails construction cleanly when initialize throws', async () => {
    const {store, timers, interp} = setup();
    store.behavior.initialize = 'throw';
    store.throwError.initialize = new Error('no store');
    await expect(interp.start()).rejects.toThrow('no store');
    expect(timers.pending.size).toBe(0);
    expect(ops(store, 'claim')).toBe(0);
    interp.close();
    await interp.dispatchDelivery({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(ops(store, 'claim')).toBe(0);
  });

  it('routes watch and client messages to their folds and arms', async () => {
    const {calls, interp} = setup();
    await interp.start();
    await interp.dispatchWatch('w1', {type: 'start.requested', nowMs: 100});
    await interp.dispatchWatch('w1', {type: 'client.connected', nowMs: 200});
    expect(calls.clientStart).toEqual(['w1']);
    expect(calls.persistPhase).toContainEqual({watchId: 'w1', phase: 'active', status: 'active'});
    await interp.dispatchClient('w1', {type: 'poll.page-requested', nowMs: 300});
    expect(calls.transportFetchPage).toEqual([null]);
    await interp.dispatchNotice({type: 'notice.queued', text: 'hello'});
    await interp.dispatchNotice({type: 'notices.taken'});
    expect(calls.notifyText).toEqual(['hello']);
    expect(interp.errors).toEqual([]);
    interp.close();
  });
});

describe('watchSettled', () => {
  it('resolves immediately when the watch never started', async () => {
    const {interp} = setup();
    await interp.start();
    await expect(interp.watchSettled('w1', {timeoutMs: 2000})).resolves.toBeUndefined();
    expect(interp.errors).toEqual([]);
    interp.close();
  });

  it('resolves when the watch leaves starting for running', async () => {
    const {interp} = setup();
    await interp.start();
    await interp.dispatchWatch('w1', {type: 'start.requested', nowMs: 100});
    expect(interp.watchModel('w1')?.state).toBe('starting');
    const settled = interp.watchSettled('w1', {timeoutMs: 2000});
    await interp.dispatchWatch('w1', {type: 'client.connected', nowMs: 200});
    await expect(settled).resolves.toMatchObject({state: 'running'});
    expect(interp.errors).toEqual([]);
    interp.close();
  });

  it('resolves with the failed model on terminal failure', async () => {
    const {interp} = setup();
    await interp.start();
    await interp.dispatchWatch('w1', {type: 'start.requested', nowMs: 100});
    const settled = interp.watchSettled('w1', {timeoutMs: 2000});
    await interp.dispatchWatch('w1', {type: 'client.failed', reason: 'nope', retryable: false, nowMs: 200, jitter01: 0});
    await expect(settled).resolves.toMatchObject({state: 'failed'});
    expect(interp.errors).toEqual([]);
    interp.close();
  });

  it('resolves with the still-starting model when the caller timeout fires', async () => {
    const {timers, interp} = setup();
    await interp.start();
    await interp.dispatchWatch('w1', {type: 'start.requested', nowMs: 100});
    const settled = interp.watchSettled('w1', {timeoutMs: 2000});
    expect(timers.pending.size).toBeGreaterThanOrEqual(1);
    timers.fireTag('watch.settled');
    await expect(settled).resolves.toMatchObject({state: 'starting'});
    expect(interp.errors).toEqual([]);
    interp.close();
    expect(timers.pending.size).toBe(0);
  });

  it('reads the model only after a start queued behind a busy dispatch has folded', async () => {
    const {arms, interp} = setup();
    await interp.start();
    // Hold the queue inside another watch's client.start arm, as a restored
    // watch's open does while a new start_watch arrives.
    let release!: () => void;
    const held = new Promise<void>(resolve => {
      release = resolve;
    });
    arms.clientStart = async watchId => {
      if (watchId === 'busy') await held;
    };
    const busy = interp.dispatchWatch('busy', {type: 'start.requested', nowMs: 50});
    await interp.dispatchWatch('w1', {type: 'start.requested', nowMs: 100});
    expect(interp.watchModel('w1')).toBeUndefined();
    let resolved = false;
    const settled = interp.watchSettled('w1', {timeoutMs: 2000}).then(model => {
      resolved = true;
      return model;
    });
    await new Promise(resolve => setTimeout(resolve, 10));
    expect(resolved).toBe(false);
    release();
    await busy;
    expect(interp.watchModel('w1')?.state).toBe('starting');
    expect(resolved).toBe(false);
    await interp.dispatchWatch('w1', {type: 'client.connected', nowMs: 200});
    await expect(settled).resolves.toMatchObject({state: 'running'});
    expect(interp.errors).toEqual([]);
    interp.close();
  });

  it('times out on a queue held past the caller bound', async () => {
    const {arms, timers, interp} = setup();
    await interp.start();
    arms.clientStart = () => new Promise<void>(() => {});
    void interp.dispatchWatch('busy', {type: 'start.requested', nowMs: 50});
    await interp.dispatchWatch('w1', {type: 'start.requested', nowMs: 100});
    const settled = interp.watchSettled('w1', {timeoutMs: 2000});
    timers.fireTag('watch.settled');
    await expect(settled).resolves.toBeUndefined();
    interp.close();
  });

  it('resolves pending waiters on close instead of hanging entry.start', async () => {
    const {interp} = setup();
    await interp.start();
    await interp.dispatchWatch('w1', {type: 'start.requested', nowMs: 100});
    const settled = interp.watchSettled('w1', {timeoutMs: 2000});
    interp.close();
    await expect(settled).resolves.toMatchObject({state: 'starting'});
  });
});

describe('client loop proof', () => {
  const evt = (eventId: string, cursor: string, watch = 'w1'): {eventId: string; cursor: string; watch: string; kind: 'event'} => ({
    eventId,
    cursor,
    watch,
    kind: 'event',
  });

  it('fetches pages, delivers before advancing, and dedupes by seen id', async () => {
    const {calls, interp} = setup();
    await interp.start();
    await interp.dispatchClient('w1', {type: 'poll.page-requested', nowMs: 100});
    expect(calls.transportFetchPage).toEqual([null]);
    await interp.dispatchClient('w1', {type: 'stream.active', next: 'c1', truncated: false, nowMs: 200});
    await interp.dispatchClient('w1', {type: 'stream.event', event: evt('e1', 'c2')});
    await interp.dispatchClient('w1', {type: 'stream.event', event: evt('e1', 'c3')});
    // One delivery for e1 despite two sightings; every advance checkpoints.
    expect(calls.deliverObservation).toHaveLength(1);
    expect(calls.checkpointWrite).toEqual(['c1', 'c2', 'c3']);
    const order = calls.order;
    const deliverIdx = order.findIndex(entry => entry.startsWith('deliver:'));
    const checkpointIdx = order.findIndex(entry => entry === 'checkpoint:c2');
    expect(deliverIdx).toBeGreaterThanOrEqual(0);
    expect(checkpointIdx).toBeGreaterThan(deliverIdx);
    expect(interp.errors).toEqual([]);
    interp.close();
  });

  it('backs off on retryable failure, then reopens the stream on tick', async () => {
    const {calls, timers, interp, setNow} = setup();
    await interp.start();
    await interp.dispatchClient('w1', {type: 'poll.page-requested', nowMs: 100});
    await interp.dispatchClient('w1', {type: 'failed', error: 'reset', retryable: true, nowMs: 100, jitter01: 1});
    expect(calls.notifyStatus.at(-1)).toMatchObject({state: 'retrying'});
    expect([...timers.pending.values()].some(timer => timer.tag === 'retry')).toBe(true);
    setNow(5000);
    timers.fireTag('retry');
    // A polled page was already fetched, so the retry re-fetches it.
    await vi.waitFor(() => expect(calls.transportFetchPage).toEqual([null, null]));
    expect(interp.clientModel('w1')?.status).toMatchObject({state: 'starting'});
    expect(interp.errors).toEqual([]);
    interp.close();
    expect(timers.pending.size).toBe(0);
  });

  it('fails terminally on non-retryable errors with no retry timer', async () => {
    const {calls, timers, interp} = setup();
    await interp.start();
    await interp.dispatchClient('w1', {type: 'failed', error: 'bad schema', retryable: false, nowMs: 100, jitter01: 0});
    expect(calls.notifyStatus.at(-1)).toMatchObject({state: 'failed'});
    expect([...timers.pending.values()]).toHaveLength(0);
    expect(interp.errors).toEqual([]);
    interp.close();
  });

  it('delivers truncated-stream gaps before advancing past them', async () => {
    const {calls, interp} = setup();
    await interp.start();
    await interp.dispatchClient('w1', {type: 'stream.active', next: 'c1', truncated: false, nowMs: 100});
    await interp.dispatchClient('w1', {type: 'stream.active', next: 'c9', truncated: true, nowMs: 200});
    const gap = calls.deliverObservation.find(obs => (obs as {kind: string}).kind === 'gap');
    expect(gap).toBeDefined();
    const order = calls.order;
    const gapIdx = order.findIndex(entry => entry.startsWith('deliver:') && entry.includes('gap'));
    const checkpointIdx = order.findIndex(entry => entry === 'checkpoint:c9');
    expect(gapIdx).toBeGreaterThanOrEqual(0);
    expect(checkpointIdx).toBeGreaterThan(gapIdx);
    expect(interp.errors).toEqual([]);
    interp.close();
  });
});

describe('transport attach', () => {
  it('routes transport commands to the attached runner, arms when detached', async () => {
    const {calls, interp} = setup();
    await interp.start();
    const routed: string[] = [];
    interp.attachTransport('w1', {
      fetchPage: async cursor => {
        routed.push(`fetch:${cursor ?? 'null'}`);
      },
      openStream: async cursor => {
        routed.push(`stream:${cursor ?? 'null'}`);
      },
      relist: async () => {
        routed.push('relist');
      },
      stop: async () => {
        routed.push('stop');
      },
    });
    await interp.dispatchClient('w1', {type: 'poll.page-requested', nowMs: 100});
    await interp.dispatchClient('w1', {type: 'stream.requested', nowMs: 200});
    await interp.dispatchClient('w1', {type: 'catalog.stale', reason: 'not-found', nowMs: 300});
    expect(routed).toEqual(['fetch:null', 'stream:null', 'relist']);
    expect(calls.transportFetchPage).toEqual([]);
    interp.detachTransport('w1');
    expect(interp.clientModel('w1')).toBeUndefined();
    await interp.dispatchClient('w1', {type: 'poll.page-requested', nowMs: 400});
    expect(calls.transportFetchPage).toEqual([null]);
    expect(interp.errors).toEqual([]);
    interp.close();
  });
});

describe('clientSettled', () => {
  it('resolves immediately when the client never started', async () => {
    const {interp} = setup();
    await interp.start();
    await expect(interp.clientSettled('w1')).resolves.toBeUndefined();
    expect(interp.errors).toEqual([]);
    interp.close();
  });

  it('resolves when the client leaves starting for active', async () => {
    const {interp} = setup();
    await interp.start();
    await interp.dispatchClient('w1', {type: 'stream.requested', nowMs: 100});
    expect(interp.clientModel('w1')?.status).toMatchObject({state: 'starting'});
    const settled = interp.clientSettled('w1');
    await interp.dispatchClient('w1', {type: 'stream.active', next: 'c1', truncated: false, nowMs: 200});
    await expect(settled).resolves.toMatchObject({status: {state: 'active'}});
    expect(interp.errors).toEqual([]);
    interp.close();
  });

  it('resolves with the failed model on terminal failure', async () => {
    const {interp} = setup();
    await interp.start();
    await interp.dispatchClient('w1', {type: 'stream.requested', nowMs: 100});
    const settled = interp.clientSettled('w1');
    await interp.dispatchClient('w1', {type: 'failed', error: 'nope', retryable: false, nowMs: 200, jitter01: 0});
    await expect(settled).resolves.toMatchObject({status: {state: 'failed'}});
    expect(interp.errors).toEqual([]);
    interp.close();
  });

  it('reads the model only after a request queued behind a busy dispatch has folded', async () => {
    const {arms, interp} = setup();
    await interp.start();
    let release!: () => void;
    const held = new Promise<void>(resolve => {
      release = resolve;
    });
    arms.clientStart = async () => {
      await held;
    };
    const busy = interp.dispatchWatch('busy', {type: 'start.requested', nowMs: 50});
    await interp.dispatchClient('w1', {type: 'stream.requested', nowMs: 100});
    expect(interp.clientModel('w1')).toBeUndefined();
    const settled = interp.clientSettled('w1');
    release();
    await busy;
    expect(interp.clientModel('w1')?.status).toMatchObject({state: 'starting'});
    await interp.dispatchClient('w1', {type: 'stream.active', next: 'c1', truncated: false, nowMs: 200});
    await expect(settled).resolves.toMatchObject({status: {state: 'active'}});
    expect(interp.errors).toEqual([]);
    interp.close();
  });

  it('keeps waiting through retrying; close resolves it', async () => {
    const {calls, interp} = setup();
    await interp.start();
    await interp.dispatchClient('w1', {type: 'poll.page-requested', nowMs: 100});
    await interp.dispatchClient('w1', {type: 'failed', error: 'reset', retryable: true, nowMs: 100, jitter01: 1});
    expect(interp.clientModel('w1')?.status.state).toBe('retrying');
    let resolved = false;
    const settled = interp.clientSettled('w1').then(model => {
      resolved = true;
      return model;
    });
    await new Promise(resolve => setTimeout(resolve, 20));
    expect(resolved).toBe(false);
    expect(calls.transportFetchPage).toHaveLength(1);
    interp.close();
    await expect(settled).resolves.toMatchObject({status: {state: 'retrying'}});
  });
});

describe('coalesce timer arm (bd-alfv0 item 1)', () => {
  it('arms the fold timer and wakes the host arm when it elapses', async () => {
    const {timers, calls, interp} = setup();
    await interp.start();
    await interp.dispatchDelivery({type: 'coalesce.request', tag: 'wait', ms: 40});
    const armed = [...timers.pending.values()].filter(timer => timer.tag === 'wait');
    expect(armed).toHaveLength(1);
    expect(armed[0]!.ms).toBe(40);
    timers.fireTag('wait');
    await vi.waitFor(() => expect(calls.coalesceElapsed).toEqual(['wait']));
    expect(interp.errors).toEqual([]);
    interp.close();
  });
});

describe('deadline timer arm (bd-alfv0 item a)', () => {
  it('routes the fold-owned deadline elapsed to the host deadline arm', async () => {
    const {timers, calls, interp} = setup();
    await interp.start();
    await interp.dispatchDelivery({type: 'deadline.request', tag: 'wait', nowMs: 1000, waitMs: 40});
    const armed = [...timers.pending.values()].filter(timer => timer.tag === 'wait');
    expect(armed).toHaveLength(1);
    expect(armed[0]!.ms).toBe(40);
    timers.fireTag('wait');
    await vi.waitFor(() => expect(calls.deadlineElapsed).toEqual(['wait']));
    expect(calls.coalesceElapsed).toEqual([]);
    expect(interp.errors).toEqual([]);
    interp.close();
  });
});
