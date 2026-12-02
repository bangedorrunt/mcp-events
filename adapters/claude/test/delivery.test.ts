import {spawnSync} from 'node:child_process';
import {mkdtempSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {SessionState} from '../src/core/index.js';
import {describe, expect, it, vi} from 'vitest';
import {step, type DeliveryMsg, type DeliveryModel} from '../src/delivery-core.js';
import {Delivery, type ChannelPush, type DeliveryRoute, type TraceObservation} from '../src/delivery.js';
import {FakeClock, batchIds, event, ids, settle} from './support.js';

function setup(route: DeliveryRoute = {kind: 'lease'}, fold?: typeof step) {
  const state = new SessionState(undefined, {inbox: {maxItems: 1000}});
  const clock = new FakeClock();
  const trace: TraceObservation[] = [];
  const delivery = new Delivery({state, route, clock, newBatchId: batchIds(), trace: observation => trace.push(observation), fold});
  const accept = async (n: number) => { await state.accept(event(n)); delivery.accepted(); };
  return {state, clock, delivery, trace, accept};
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
  });

  it('returns no batch when the wait runs out', async () => {
    const {clock, delivery} = setup();
    const waiting = delivery.next(1000);
    await clock.advance(1000);
    expect((await waiting).batch).toBeUndefined();
    expect(clock.waiting).toBe(0);
  });

  it('stops waiting when the request is cancelled', async () => {
    const {clock, delivery} = setup();
    const abort = new AbortController();
    const waiting = delivery.next(10_000, abort.signal);
    await settle();
    abort.abort();
    expect(await waiting).toEqual({notices: []});
    expect(clock.waiting).toBe(0);
  });

  it('read_events skips the batch offered to the mod, so the prompt does not repeat it', async () => {
    const {state, delivery, accept} = setup();
    await accept(1);
    const {batch} = await delivery.next(0);
    await accept(2);
    await accept(3);
    const read = await await delivery.drain();
    expect(read.kind === 'batch' ? ids(read.batch.events) : read.kind).toEqual(['e2', 'e3']);
    expect((await delivery.drain()).kind).toBe('empty');
    expect(await delivery.ack(batch!.batchId)).toBe(true);
    expect(state.size).toBe(0);
  });

  it('a released batch is offered again with its events still at the head', async () => {
    const {delivery, accept} = setup();
    await accept(1);
    const first = await delivery.next(0);
    expect(await delivery.release(first.batch!.batchId)).toBe(true);
    expect(await delivery.ack(first.batch!.batchId)).toBe(false);
    const again = await delivery.next(0);
    expect(again.batch?.batchId).not.toBe(first.batch?.batchId);
    expect(ids(again.batch?.events ?? [])).toEqual(['e1']);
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

const root = fileURLToPath(new URL('..', import.meta.url));
const spec = join(root, 'verification/delivery/MC_conform.tla');
const everystate = spawnSync('everystate', ['--help'], {encoding: 'utf8'}).status !== null;

function conform(trace: readonly TraceObservation[], config: string) {
  const dir = mkdtempSync(join(tmpdir(), 'mcp-events-trace-'));
  const path = join(dir, 'run.jsonl');
  writeFileSync(path, [{state: {inbox: [], offered: {id: 0, items: []}, push: {id: 0, items: []}, settledId: 0}}, ...trace].map(line => JSON.stringify(line)).join('\n'));
  const result = spawnSync('everystate', ['conform', '-hidden', '3', '-json', '-config', join(root, 'verification/delivery', config), '-trace', path, spec], {encoding: 'utf8'});
  return {status: result.status, output: result.stdout + result.stderr};
}

async function leaseRun(fold?: typeof step) {
  const {delivery, trace, accept} = setup({kind: 'lease'}, fold);
  await accept(1);
  const held = await delivery.next(0);
  await delivery.release(held.batch!.batchId);
  const offered = await delivery.next(0);
  await accept(2);
  await delivery.drain();
  await accept(3);
  await delivery.ack(offered.batch!.batchId);
  const last = await delivery.next(0);
  await delivery.ack(last.batch!.batchId);
  return trace;
}

function drainCancelsOffer(model: DeliveryModel, msg: DeliveryMsg) {
  return step(msg.kind === 'drain' ? {...model, offered: undefined} : model, msg);
}

describe.skipIf(!everystate)('trace conformance with Delivery.tla', () => {
  it('a lease run with a release, a read_events and acks is a behaviour of the spec', async () => {
    const result = conform(await leaseRun(), 'conform-lease.cfg');
    expect(result.output).toContain('"status":"conforms"');
    expect(result.status).toBe(0);
  });

  it('a channel run with a failed push is a behaviour of the spec', async () => {
    let failures = 1;
    const {clock, delivery, trace, accept} = setup({kind: 'channel', push: async () => { if (failures-- > 0) throw new Error('stdout closed'); }});
    await accept(1);
    await accept(2);
    await clock.advance(100);
    await clock.advance(1000);
    await accept(3);
    await clock.advance(100);
    delivery.close();
    const result = conform(trace, 'conform-channel.cfg');
    expect(result.output).toContain('"status":"conforms"');
    expect(result.status).toBe(0);
  });

  it('a run of the old read_events, which cancelled the offer, does not conform', async () => {
    const result = conform(await leaseRun(drainCancelsOffer), 'conform-lease.cfg');
    expect(result.status).toBe(20);
  });
});

describe('claimed batch (P5)', () => {
  function leasedSetup() {
    const dir = mkdtempSync(join(tmpdir(), 'claude-claimed-batch-'));
    const state = new SessionState(dir);
    const clock = new FakeClock();
    const delivery = new Delivery({state, route: {kind: 'lease'}, clock, newBatchId: batchIds()});
    return {dir, state, clock, delivery};
  }

  it('does not offer items already claimed by another bridge', async () => {
    const {dir, state, delivery} = leasedSetup();
    try {
      await state.accept({server: 's', watch: 'w', observation: event(1).observation});
      await state.claimForDelivery('other-owner', 10);
      const res = await delivery.next(0);
      expect(res.batch).toBeUndefined();
    } finally {
      delivery.close();
      rmSync(dir, {recursive: true, force: true});
    }
  });

  it('acks the offered batch by claim id, not by position', async () => {
    const {dir, state, delivery} = leasedSetup();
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
      rmSync(dir, {recursive: true, force: true});
    }
  });
});
