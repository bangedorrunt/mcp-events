import {mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {SessionState} from '../src/core/index.js';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {Delivery, isBatchId, type ChannelPush, type DeliveryRoute} from '../src/delivery.js';
import {FakeClock, event, ids, settle, status} from './support.js';

const dirs: string[] = [];
afterEach(() => { for (const d of dirs.splice(0)) rmSync(d, {recursive: true, force: true}); });
function tempDir() { const d = mkdtempSync(join(tmpdir(), 'claude-delivery-')); dirs.push(d); return d; }

function setup(route: DeliveryRoute = {kind: 'lease'}) {
  const state = new SessionState(tempDir());
  const clock = new FakeClock();
  const delivery = new Delivery({state, route, clock});
  const accept = async (n: number) => { await state.accept(event(n)); delivery.accepted(); };
  return {state, clock, delivery, accept};
}

describe('Delivery', () => {
  it('wakes a waiting consumer and batches events that land within the settle window', async () => {
    const {clock, delivery, accept} = setup();
    const waiting = delivery.next(5000);
    await settle();
    await accept(1);
    await clock.advance(50);
    await accept(2);
    await accept(3);
    await clock.advance(200);
    expect(ids((await waiting).batch?.events ?? [])).toEqual(['e1', 'e2', 'e3']);
    delivery.close();
  });

  it('returns no batch when the wait runs out', async () => {
    const {clock, delivery} = setup();
    const waiting = delivery.next(1000);
    await clock.advance(1000);
    expect((await waiting).batch).toBeUndefined();
    delivery.close();
  });

  it('stops waiting when the request is cancelled', async () => {
    const {clock, delivery} = setup();
    const abort = new AbortController();
    const waiting = delivery.next(10_000, abort.signal);
    await settle();
    abort.abort();
    expect(await waiting).toEqual({batch: undefined, notices: []});
    delivery.close();
  });

  it('read_events skips the batch offered to the mod, then acks it away', async () => {
    const {state, delivery, accept} = setup();
    await accept(1);
    const {batch} = await delivery.next(0);
    expect(batch).toBeDefined();
    expect(isBatchId(batch!.batchId)).toBe(true);
    await accept(2);
    await accept(3);
    const read = await delivery.drain();
    expect(read.kind === 'batch' ? ids(read.batch.events) : read.kind).toEqual(['e2', 'e3']);
    // The drained batch is acked inline (the host holds it in the tool
    // result), so a second drain finds nothing left.
    expect((await delivery.drain()).kind).toBe('empty');
    expect(await delivery.ack(batch!.batchId)).toBe(true);
    expect(await delivery.ack(batch!.batchId)).toBe(false);
    expect(state.size).toBe(0);
    delivery.close();
  });

  it('a released batch is offered again under the same stable id', async () => {
    const {delivery, accept} = setup();
    await accept(1);
    const first = await delivery.next(0);
    expect(await delivery.release(first.batch!.batchId)).toBe(true);
    expect(await delivery.ack(first.batch!.batchId)).toBe(false);
    const again = await delivery.next(0);
    // Fold batch ids are deterministic in owner + item ids: the re-claimed
    // items serve under the same id, unlike the old uuid batches.
    expect(again.batch?.batchId).toBe(first.batch?.batchId);
    expect(ids(again.batch?.events ?? [])).toEqual(['e1']);
    delivery.close();
  });

  it('drops status-only observations without a batch and acks nothing', async () => {
    const {state, delivery} = setup();
    await state.accept({...status});
    await state.accept({...status});
    delivery.accepted();
    const {batch} = await delivery.next(0);
    expect(batch).toBeUndefined();
    expect(state.size).toBe(0);
    delivery.close();
  });

  it('a channel push keeps its batch in the inbox until the write succeeds', async () => {
    let finish!: () => void;
    const pushed: string[] = [];
    const push: ChannelPush = async content => { pushed.push(content); await new Promise<void>(resolve => { finish = resolve; }); };
    const {state, clock, delivery, accept} = setup({kind: 'channel', push});
    await accept(1);
    await clock.advance(100);
    expect(pushed).toHaveLength(1);
    expect(state.size).toBe(1);
    expect((await delivery.drain()).kind).toBe('empty');
    finish();
    await settle();
    expect(state.size).toBe(0);
    delivery.close();
  });

  it('a failed channel push leaves the events queued and retries with backoff', async () => {
    let failures = 2;
    const pushed: number[] = [];
    const push: ChannelPush = async () => { pushed.push(Date.length); if (failures-- > 0) throw new Error('stdout closed'); };
    const {state, clock, delivery, accept} = setup({kind: 'channel', push});
    await accept(1);
    await clock.advance(100);
    expect(pushed).toHaveLength(1);
    await clock.advance(999);
    expect(pushed).toHaveLength(1);
    await clock.advance(1);
    expect(pushed).toHaveLength(2);
    expect(state.size).toBe(1);
    await clock.advance(2000);
    expect(pushed).toHaveLength(3);
    expect(state.size).toBe(0);
    delivery.close();
  });
});

describe('claimed batch (P5)', () => {
  function leasedSetup() {
    const dir = tempDir();
    const state = new SessionState(dir);
    const clock = new FakeClock();
    const delivery = new Delivery({state, route: {kind: 'lease'}, clock});
    return {dir, state, clock, delivery};
  }

  it('does not offer items claimed by another bridge', async () => {
    const {state, delivery} = leasedSetup();
    try {
      await state.accept({server: 's', watch: 'w', observation: event(1).observation});
      const store = (state as any).store;
      await state.initialize();
      await store.claimPending({owner: 'other-owner', max: 10});
      const res = await delivery.next(0);
      expect(res.batch).toBeUndefined();
    } finally {
      delivery.close();
    }
  });

  it('acks the offered batch by claim id, not by position', async () => {
    const {state, delivery} = leasedSetup();
    try {
      await state.accept({server: 's', watch: 'w', observation: event(1).observation});
      await state.accept({server: 's', watch: 'w', observation: event(2).observation});
      const first = await delivery.next(0);
      expect(first.batch).toBeDefined();
      expect(ids(first.batch!.events)).toEqual(['e1', 'e2']);
      const store = (state as any).store;
      const ackClaim = vi.spyOn(store, 'acknowledgeClaim');
      const ackIds = vi.spyOn(store, 'acknowledgePending');
      expect(await delivery.ack(first.batch!.batchId)).toBe(true);
      expect(ackClaim).toHaveBeenCalledTimes(1);
      expect(ackIds).not.toHaveBeenCalled();
      const [claimId, opts] = ackClaim.mock.calls[0] as [string, {itemIds: string[]}];
      expect(typeof claimId).toBe('string');
      expect(opts.itemIds).toHaveLength(2);
      expect(state.size).toBe(0);
      expect(store.readPending().items).toHaveLength(0);
    } finally {
      delivery.close();
    }
  });
});
