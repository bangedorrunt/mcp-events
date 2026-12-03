import {describe, expect, it} from 'vitest';
import type {
  ClaimId,
  DeliveryCmd,
  DeliveryModel,
  DeliveryMsg,
  ItemDescriptor,
  ItemId,
} from '../../src/fold/delivery.js';
import {createDeliveryFold, initialDelivery} from '../../src/fold/delivery.js';
import type {PendingItemV1} from '../../src/state/types.js';

const fold = createDeliveryFold({owner: 'test-owner'});

function step(model: DeliveryModel, msg: DeliveryMsg): {model: DeliveryModel; cmds: DeliveryCmd[]} {
  return fold(model, msg);
}

const item = (id: string, bytes = 10, kind: ItemDescriptor['kind'] = 'event', watch = 'w1'): ItemDescriptor => ({
  id: id as ItemId,
  watch,
  kind,
  byteLength: bytes,
});
const c = (id: string): ClaimId => id as ClaimId;
const prow = (id: string): PendingItemV1 => ({
  id,
  watchKey: 'w1',
  observation: {type: 'event', event: {eventId: id, name: 'test', timestamp: '2026-01-01T00:00:00.000Z', data: {}}},
  enqueuedAt: '2026-01-01T00:00:00.000Z',
});

const stored = (ids: string[], claim: string, kind: ItemDescriptor['kind'] = 'event'): DeliveryMsg => ({
  type: 'items.stored',
  items: ids.map(id => item(id, 10, kind)),
  claimId: c(claim),
});

function batches(cmds: DeliveryCmd[]): Array<{batchId: string; itemIds: string[]; claims: Array<{claimId: string; itemIds: string[]}>}> {
  return cmds.flatMap(cmd => {
    if (cmd.type !== 'respond.batch') return [];
    return [{
      batchId: cmd.batch.batchId,
      itemIds: cmd.batch.itemIds.map(String),
      claims: cmd.batch.claims.map(cl => ({claimId: cl.claimId as string, itemIds: cl.itemIds.map(String)})),
    }];
  });
}

function acks(cmds: DeliveryCmd[]): Array<{claimId: string; itemIds: string[]}> {
  return cmds.flatMap(cmd => {
    if (cmd.type !== 'store.ack') return [];
    return [{claimId: cmd.claimId as string, itemIds: cmd.itemIds.map(String)}];
  });
}

function open(model: DeliveryModel): Extract<DeliveryModel, {kind: 'open'}> {
  if (model.kind !== 'open') throw new Error('expected an open model');
  return model;
}

/** Stateful driver: ask sends one message; confirmProbes answers every
 * pending probe confirmation, completing the split-phase serve. */
function rig(start: DeliveryModel = initialDelivery()) {
  let model = start;
  const seen: DeliveryCmd[][] = [];
  const ask = (msg: DeliveryMsg): DeliveryCmd[] => {
    const r = step(model, msg);
    model = r.model;
    seen.push(r.cmds);
    return r.cmds;
  };
  const confirmProbes = (): DeliveryCmd[] => {
    const out: DeliveryCmd[] = [];
    for (;;) {
      if (model.kind !== 'open' || model.pendingServe === null || model.pendingServe.awaiting.length === 0) break;
      const claimId = model.pendingServe.awaiting[0] as ClaimId;
      out.push(...ask({type: 'claim.renewed', claimId}));
    }
    return out;
  };
  const get = (): DeliveryModel => model;
  return {ask, confirmProbes, get, seen};
}

describe('delivery fold', () => {
  it('scopes claims and retries to the requested watch key', () => {
    const t = rig();
    // A watch-scoped drain claims only its watch's items; the retry tick
    // re-emits the same scope instead of widening to the whole store.
    const demanded = t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000, watchKey: 'w1'});
    expect(demanded).toContainEqual({type: 'store.claim', owner: 'test-owner', max: 10, ceilingMs: 60_000, watchKey: 'w1'});
    const failed = t.ask({type: 'store.failed', error: 'disk full', readableQueue: [], op: 'claim'});
    expect(failed).toContainEqual({type: 'respond.empty', reason: 'empty'});
    const retried = t.ask({type: 'timer.elapsed', tag: 'store-retry'});
    expect(retried).toContainEqual({type: 'store.claim', owner: 'test-owner', max: 10, ceilingMs: 60_000, watchKey: 'w1'});
    // An unscoped drain claims everything, as before.
    const t2 = rig();
    const demandedAll = t2.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(demandedAll).toContainEqual({type: 'store.claim', owner: 'test-owner', max: 10, ceilingMs: 60_000});
    expect(demandedAll.find(cmd => cmd.type === 'store.claim' && 'watchKey' in cmd)).toBeUndefined();
  });

  it('holds stored items and serves them on drain, renewing first', () => {    const t = rig();
    expect(t.ask(stored(['e1', 'e2'], 'c1'))).toEqual([{type: 'timer.schedule', tag: 'renew', ms: 20_000}]);
    // The drain probes first; no batch is served yet.
    const probed = t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(probed).toEqual([{type: 'store.renew', claimId: 'c1'}]);
    expect(batches(probed)).toHaveLength(0);
    // Each probe confirmation moves the serve forward; the last one responds.
    const served = t.confirmProbes();
    expect(batches(served)).toHaveLength(1);
    expect(batches(served)[0]!.itemIds).toEqual(['e1', 'e2']);
    expect(batches(served)[0]!.claims).toEqual([{claimId: 'c1', itemIds: ['e1', 'e2']}]);
    const m = open(t.get());
    expect(m.held).toEqual([]);
    expect(m.handedOff).toHaveLength(1);
  });

  it('never emits respond.batch in the same list as a depended-on store arm', () => {
    const t = rig();
    t.ask(stored(['e1'], 'c1'));
    // The probe fails instead of confirming: the batch is dropped and no
    // respond.batch ever reaches the host.
    const probed = t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(probed).toEqual([{type: 'store.renew', claimId: 'c1'}]);
    const dropped = t.ask({type: 'claim.probeFailed', claimId: c('c1')});
    expect(dropped.some(cmd => cmd.type === 'respond.batch')).toBe(false);
    // The aborted serve still answers (empty) so the host re-demands.
    expect(dropped).toContainEqual({type: 'respond.empty', reason: 'empty'});
    expect(open(t.get()).held).toEqual([]);
    // A re-demand probes again and serves once a claim confirms.
    const reask = t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(reask).toContainEqual({type: 'store.claim', owner: 'test-owner', max: 10, ceilingMs: 60_000});
  });

  it('drops status items immediately and never offers them', () => {
    const t = rig();
    expect(t.ask(stored(['s1'], 'c1', 'status'))).toEqual([{type: 'store.dropStatus', claimId: 'c1', itemIds: ['s1']}]);
    expect(open(t.get()).held).toEqual([]);
    // An empty drain claims first and answers once the round trip lands.
    expect(t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000})).toEqual([
      {type: 'store.claim', owner: 'test-owner', max: 10, ceilingMs: 60_000},
    ]);
    expect(t.ask({type: 'items.stored', items: [], claimId: null})).toEqual([
      {type: 'respond.empty', reason: 'empty'},
    ]);
    expect(t.ask({type: 'offer.requested'})).toEqual([
      {type: 'store.claim', owner: 'test-owner', max: 100, ceilingMs: 60_000},
    ]);
    expect(t.ask({type: 'items.stored', items: [], claimId: null})).toEqual([
      {type: 'respond.empty', reason: 'empty'},
    ]);
  });

  it('trims to maxBytes and keeps leftovers held', () => {
    const t = rig();
    t.ask(stored(['e1', 'e2', 'e3'], 'c1'));
    t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 25});
    const served = t.confirmProbes();
    // 10 + 10 fit in 25; the third stays held even though maxEvents allows it.
    expect(batches(served)[0]!.itemIds).toEqual(['e1', 'e2']);
    expect(open(t.get()).held.map(h => String(h.item.id))).toEqual(['e3']);
    t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 25});
    const again = t.confirmProbes();
    expect(batches(again)[0]!.itemIds).toEqual(['e3']);
    expect(open(t.get()).held).toEqual([]);
  });

  it('offer-while-two-handed-off-then-ack-one fans out per claim subset', () => {
    const t = rig();
    t.ask(stored(['e1'], 'c1'));
    t.ask(stored(['e2'], 'c2'));
    t.ask({type: 'offer.requested'});
    const offered = t.confirmProbes();
    expect(batches(offered)).toHaveLength(1);
    expect(batches(offered)[0]!.itemIds).toEqual(['e1', 'e2']);
    expect(batches(offered)[0]!.claims).toEqual([{claimId: 'c1', itemIds: ['e1']}, {claimId: 'c2', itemIds: ['e2']}]);
    t.ask(stored(['e3', 'e4'], 'c3'));
    t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    const first = t.confirmProbes();
    t.ask(stored(['e5'], 'c4'));
    t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    const second = t.confirmProbes();
    expect(batches(first)).toHaveLength(1);
    expect(batches(second)).toHaveLength(1);
    const m = open(t.get());
    expect(m.offer.kind).toBe('offered');
    expect(m.handedOff).toHaveLength(2);
    // Ack exactly one handed-off batch: per-claim-subset acks, rest retained.
    const acked = t.ask({type: 'batch.acked', batchId: batches(first)[0]!.batchId});
    expect(acks(acked)).toEqual([{claimId: 'c3', itemIds: ['e3', 'e4']}]);
    const after = open(t.get());
    expect(after.handedOff.map(b => b.batchId)).toEqual([batches(second)[0]!.batchId]);
    expect(after.offer.kind).toBe('offered');
  });

  it('probeFailed drops dead-claim items everywhere and never re-serves them', () => {
    const t = rig();
    t.ask(stored(['e1'], 'c1'));
    t.ask({type: 'offer.requested'});
    const offered = t.confirmProbes();
    expect(offered).toHaveLength(1);
    t.ask(stored(['e2'], 'c2'));
    t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    t.confirmProbes();
    const dropped = t.ask({type: 'claim.probeFailed', claimId: c('c1')});
    // The dead offer is cleared silently; the live handed-off batch stays.
    expect(dropped).toEqual([]);
    const m = open(t.get());
    expect(m.offer).toEqual({kind: 'none'});
    expect(m.held).toEqual([]);
    expect(m.handedOff).toHaveLength(1);
    const acked = t.ask({type: 'batch.acked', batchId: m.handedOff[0]!.batchId});
    expect(acks(acked)).toEqual([{claimId: 'c2', itemIds: ['e2']}]);
    // A late ack for the dropped offer is a silent no-op.
    const late = t.ask({type: 'batch.acked', batchId: batches(offered)[0]!.batchId});
    expect(late).toEqual([]);
  });

  it('probeFailed on a handed-off batch tells the host its ack will never arrive', () => {
    const t = rig();
    t.ask(stored(['e1'], 'c1'));
    t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    t.confirmProbes();
    const dropped = t.ask({type: 'claim.probeFailed', claimId: c('c1')});
    expect(dropped).toContainEqual({
      type: 'notify.text',
      text: expect.stringContaining('no longer live'),
    });
    expect(open(t.get()).handedOff).toEqual([]);
    // The store stays the source of truth: re-claimed items arrive as a new
    // stored batch and serve normally.
    t.ask(stored(['e1'], 'c9'));
    t.ask({type: 'offer.requested'});
    const reoffered = t.confirmProbes();
    expect(batches(reoffered)[0]!.itemIds).toEqual(['e1']);
    expect(batches(reoffered)[0]!.claims).toEqual([{claimId: 'c9', itemIds: ['e1']}]);
  });

  it('arms the renewal timer while outstanding and disarms when quiet', () => {
    const t = rig();
    const flat: DeliveryCmd[] = [];
    const ask = (msg: Parameters<typeof t.ask>[0]): DeliveryCmd[] => {
      const cmds = t.ask(msg);
      flat.push(...cmds);
      return cmds;
    };
    ask(stored(['e1'], 'c1'));
    ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    t.confirmProbes();
    ask(stored(['e2'], 'c2'));
    ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    t.confirmProbes();
    // Outstanding throughout: exactly one schedule, no cancel.
    expect(flat.filter(cmd => cmd.type === 'timer.schedule')).toHaveLength(1);
    expect(flat.filter(cmd => cmd.type === 'timer.cancel')).toHaveLength(0);
    const m = open(t.get());
    for (const batch of m.handedOff) ask({type: 'batch.acked', batchId: batch.batchId});
    // Quiet again: exactly one cancel.
    expect(flat.filter(cmd => cmd.type === 'timer.cancel')).toHaveLength(1);
  });

  it('timer.elapsed renews every outstanding claim', () => {
    const t = rig();
    t.ask(stored(['e1'], 'c1'));
    t.ask({type: 'offer.requested'});
    t.confirmProbes();
    t.ask(stored(['e2'], 'c2'));
    t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    t.confirmProbes();
    const renewed = t.ask({type: 'timer.elapsed', tag: 'renew'});
    const ids = renewed.flatMap(cmd => (cmd.type === 'store.renew' ? [cmd.claimId as string] : [])).sort();
    expect(ids).toEqual(['c1', 'c2']);
  });

  it('release drops the batch and releases the claim for re-claim', () => {
    const t = rig();
    t.ask(stored(['e1', 'e2'], 'c1'));
    t.ask({type: 'offer.requested'});
    const offered = t.confirmProbes();
    const released = t.ask({type: 'batch.released', batchId: batches(offered)[0]!.batchId});
    expect(released).toContainEqual({type: 'store.release', claimId: 'c1'});
    const m = open(t.get());
    expect(m.offer).toEqual({kind: 'none'});
    expect(m.held).toEqual([]);
    // Re-offering finds nothing held and claims anew; the re-claimed items
    // serve straight away because the demand is still open.
    const reoffered = t.ask({type: 'offer.requested'});
    expect(reoffered).toEqual([
      {type: 'store.claim', owner: 'test-owner', max: 100, ceilingMs: 60_000},
    ]);
    const restocked = t.ask(stored(['e1', 'e2'], 'c9'));
    expect(batches(restocked)).toHaveLength(1);
    expect(batches(restocked)[0]!.claims).toEqual([{claimId: 'c9', itemIds: ['e1', 'e2']}]);
  });

  it('acks the newest generation when redelivery duplicates a batch id', () => {
    const t = rig();
    // First generation serves and stays unacked (host write pending).
    t.ask(stored(['e1'], 'c1'));
    t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    const first = t.confirmProbes();
    const id = batches(first)[0]!.batchId;
    // The claim lapses; the same items re-enter through a fresh claim and
    // serve again under the same deterministic id.
    t.ask(stored(['e1'], 'c2'));
    t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    const second = t.confirmProbes();
    expect(batches(second)[0]!.batchId).toBe(id);
    // One ack resolves every generation through the live claim only.
    const done = t.ask({type: 'batch.acked', batchId: id});
    expect(acks(done)).toEqual([{claimId: 'c2', itemIds: ['e1']}]);
    expect(open(t.get()).handedOff).toEqual([]);
  });

  it('releases the newest generation when redelivery duplicates a batch id', () => {
    const t = rig();
    t.ask(stored(['e1'], 'c1'));
    t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    const first = t.confirmProbes();
    const id = batches(first)[0]!.batchId;
    t.ask(stored(['e1'], 'c2'));
    t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    t.confirmProbes();
    // The live claim is released so the items re-enter; no same-id batch
    // lingers holding it.
    const done = t.ask({type: 'batch.released', batchId: id});
    expect(done).toContainEqual({type: 'store.release', claimId: 'c2'});
    expect(done.filter(cmd => cmd.type === 'store.release')).toHaveLength(1);
    expect(open(t.get()).handedOff).toEqual([]);
  });
  it('closed ignores messages and close disarms the timer', () => {
    const t = rig();
    const quiet = t.ask({type: 'closed'});
    expect(quiet).toEqual([]);
    expect(t.get()).toEqual({kind: 'closed'});
    expect(t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000})).toEqual([]);
    const t2 = rig();
    t2.ask(stored(['e1'], 'c1'));
    const closed = t2.ask({type: 'closed'});
    expect(t2.get()).toEqual({kind: 'closed'});
    expect(closed).toEqual([{type: 'timer.cancel', tag: 'renew'}]);
  });

  it('replays deterministically: same log, same commands', () => {
    const log: DeliveryMsg[] = [
      stored(['e1', 'e2'], 'c1'),
      {type: 'drain.requested', maxEvents: 10, maxBytes: 1000},
      {type: 'claim.renewed', claimId: c('c1')},
      {type: 'offer.requested'},
      {type: 'claim.renewed', claimId: c('c1')},
      {type: 'waiter.parked'},
      {type: 'claim.probeFailed', claimId: c('c9')},
    ];
    const replay = (): DeliveryCmd[][] => {
      let model = initialDelivery();
      const out: DeliveryCmd[][] = [];
      for (const msg of log) {
        const r = step(model, msg);
        model = r.model;
        out.push(r.cmds);
      }
      return out;
    };
    expect(replay()).toEqual(replay());
  });

  it('serves held items without probing while degraded', () => {
    const t = rig();
    t.ask(stored(['e1', 'e2'], 'c1'));
    // The store breaks with items held: degrade, then demand.
    const failed = t.ask({type: 'store.failed', error: 'disk gone', readableQueue: [], op: 'claim'});
    expect(failed).toContainEqual({type: 'notify.text', text: expect.stringContaining('disk gone')});
    // No probe is emitted: the batch serves straight from memory, and the
    // renewal timer keeps running for a possible recovery.
    const served = t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(served.filter(cmd => cmd.type === 'store.renew')).toHaveLength(0);
    expect(batches(served)).toHaveLength(1);
    expect(batches(served)[0]!.itemIds).toEqual(['e1', 'e2']);
    expect(batches(served)[0]!.claims).toEqual([{claimId: 'c1', itemIds: ['e1', 'e2']}]);
    expect(open(t.get()).handedOff).toHaveLength(1);
  });

  it('re-serves the memoized offer without probing while degraded', () => {
    const t = rig();
    t.ask(stored(['e1'], 'c1'));
    t.ask({type: 'offer.requested'});
    const memo = t.confirmProbes();
    expect(batches(memo)).toHaveLength(1);
    t.ask({type: 'store.failed', error: 'disk gone', readableQueue: [], op: 'claim'});
    const reoffered = t.ask({type: 'offer.requested'});
    expect(reoffered.filter(cmd => cmd.type === 'store.renew')).toHaveLength(0);
    expect(batches(reoffered)).toHaveLength(1);
    expect(batches(reoffered)[0]!.itemIds).toEqual(['e1']);
  });

  it('aborts an in-flight probe when the store fails mid-serve', () => {
    const t = rig();
    t.ask(stored(['e1'], 'c1'));
    // The drain probes; the backing store dies before confirming.
    const probed = t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(probed).toEqual([{type: 'store.renew', claimId: 'c1'}]);
    expect(open(t.get()).pendingServe).not.toBe(null);
    const failed = t.ask({type: 'store.failed', error: 'disk gone', readableQueue: [], op: 'renew'});
    // The serve is answered (empty) instead of hanging on confirmations
    // that will never arrive; the host re-demands after recovery.
    expect(failed).toContainEqual({type: 'respond.empty', reason: 'empty'});
    expect(open(t.get()).pendingServe).toBe(null);
  });

  it('degrades on store.failed, retries the pending claim, recovers on store.ready', () => {
    const t = rig();
    const demanded = t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(demanded).toContainEqual({
      type: 'store.claim', owner: 'test-owner', max: 10, ceilingMs: 60_000,
    });
    // The failed demand is answered immediately (empty) so no waiter hangs;
    // the pending claim (not the demand) is what the retry tick re-emits.
    const failed = t.ask({type: 'store.failed', error: 'disk full', readableQueue: [prow('e9')], op: 'claim'});
    expect(failed).toContainEqual({type: 'notify.text', text: expect.stringContaining('disk full')});
    expect(failed).toContainEqual({type: 'store.reseed', items: [prow('e9')]});
    expect(failed).toContainEqual({type: 'timer.schedule', tag: 'store-retry', ms: expect.any(Number)});
    expect(failed).toContainEqual({type: 'respond.empty', reason: 'empty'});
    const degraded = open(t.get());
    expect(degraded.persistence).toEqual({
      kind: 'degraded',
      warning: {code: 'PERSISTENCE_UNAVAILABLE', operation: 'write', message: 'disk full'},
    });
    expect(degraded.pendingDemand).toBe(null);
    const retried = t.ask({type: 'timer.elapsed', tag: 'store-retry'});
    expect(retried).toContainEqual({
      type: 'store.claim', owner: 'test-owner', max: 10, ceilingMs: 60_000,
    });
    expect(retried.filter(cmd => cmd.type === 'timer.schedule')).toHaveLength(1);
    const ready = t.ask({type: 'store.ready'});
    expect(open(t.get()).persistence).toEqual({kind: 'durable'});
    expect(ready).toContainEqual({type: 'timer.cancel', tag: 'store-retry'});
    // No open demand anymore: arrivals just wait for the next drain.
    const storedCmds = t.ask({type: 'items.stored', items: [item('e1')], claimId: c('c1')});
    expect(storedCmds).toEqual([{type: 'timer.schedule', tag: 'renew', ms: 20_000}]);
    expect(t.ask({type: 'timer.elapsed', tag: 'store-retry'})).toEqual([]);
  });

  it('reseed failure re-arms without reordering reseed or notifying again', () => {
    const t = rig();
    t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    t.ask({type: 'store.failed', error: 'x', readableQueue: [], op: 'claim'});
    // The storm bound: a failed reseed only re-arms the retry timer.
    const retry = t.ask({type: 'store.failed', error: 'still down', readableQueue: [], op: 'reseed'});
    expect(retry).toEqual([{type: 'timer.schedule', tag: 'store-retry', ms: expect.any(Number)}]);
    // And the pending claim still retries on the tick.
    const ticked = t.ask({type: 'timer.elapsed', tag: 'store-retry'});
    expect(ticked).toContainEqual({type: 'store.claim', owner: 'test-owner', max: 10, ceilingMs: 60_000});
  });

  it('does not pile new claims onto a degraded store', () => {
    const t = rig();
    t.ask({type: 'store.failed', error: 'x', readableQueue: [], op: 'claim'});
    const demanded = t.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(demanded).toEqual([{type: 'respond.empty', reason: 'empty'}]);
    expect(demanded.some(cmd => cmd.type === 'store.claim')).toBe(false);
  });

  it('probes a quiet degraded store on the retry tick instead of going dark', () => {
    const t = rig();
    t.ask({type: 'store.failed', error: 'x', readableQueue: [], op: 'claim'});
    const probed = t.ask({type: 'timer.elapsed', tag: 'store-retry'});
    expect(probed).toContainEqual({type: 'store.claim', owner: 'test-owner', max: 1, ceilingMs: 60_000});
    expect(probed.filter(cmd => cmd.type === 'timer.schedule')).toHaveLength(1);
  });

  it('keeps batch ids stable across re-claims of the same items', () => {
    const first = rig();
    first.ask(stored(['e1', 'e2'], 'c1'));
    first.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    const one = first.confirmProbes();
    // Re-claimed under a new claim id, same owner: identical batch id.
    const second = rig();
    second.ask(stored(['e1', 'e2'], 'c9'));
    second.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    const two = second.confirmProbes();
    expect(batches(two)[0]!.batchId).toBe(batches(one)[0]!.batchId);
    // Different items: different batch id.
    const third = rig();
    third.ask(stored(['e3'], 'c1'));
    third.ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    const three = third.confirmProbes();
    expect(batches(three)[0]!.batchId).not.toBe(batches(one)[0]!.batchId);
  });

  it('derives the renewal cadence from the instance claim ceiling', () => {
    const fast = createDeliveryFold({owner: 'test-owner', claimCeilingMs: 300});
    let model = initialDelivery();
    const ask = (msg: DeliveryMsg): DeliveryCmd[] => {
      const r = fast(model, msg);
      model = r.model;
      return r.cmds;
    };
    // min(floor(300/3), 30000) = 100ms: expiry redelivery stays observable.
    expect(ask(stored(['e1'], 'c1'))).toEqual([{type: 'timer.schedule', tag: 'renew', ms: 100}]);
  });
});

describe('coalesce timer (bd-alfv0 item 1)', () => {
  it('arms one timer per waiter kind on coalesce.request', () => {
    const t = rig();
    expect(t.ask({type: 'coalesce.request', tag: 'wait', ms: 40})).toEqual([
      {type: 'timer.schedule', tag: 'wait', ms: 40},
    ]);
    // The relay arms independently: re-arming one kind never shifts the other.
    expect(t.ask({type: 'coalesce.request', tag: 'relay', ms: 25})).toEqual([
      {type: 'timer.schedule', tag: 'relay', ms: 25},
    ]);
  });

  it('wakes only the elapsed waiter kind', () => {
    const t = rig();
    t.ask({type: 'coalesce.request', tag: 'wait', ms: 40});
    t.ask({type: 'coalesce.request', tag: 'relay', ms: 25});
    expect(t.ask({type: 'timer.elapsed', tag: 'relay'})).toEqual([
      {type: 'notify.coalesced', tag: 'relay'},
    ]);
  });

  it('ignores coalesce requests once closed', () => {
    const t = rig();
    t.ask({type: 'closed'});
    expect(t.get().kind).toBe('closed');
    expect(t.ask({type: 'coalesce.request', tag: 'wait', ms: 40})).toEqual([]);
  });
});

describe('deadline timer (bd-alfv0 item a)', () => {
  it('arms one timer from nowMs + waitMs and records the fold-owned deadline', () => {
    const t = rig();
    expect(t.ask({type: 'deadline.request', tag: 'wait', nowMs: 1000, waitMs: 150})).toEqual([
      {type: 'timer.schedule', tag: 'wait', ms: 150},
    ]);
    expect(open(t.get()).deadlines).toEqual({wait: 1150});
  });

  it('floors a negative wait at zero instead of scheduling the past', () => {
    const t = rig();
    expect(t.ask({type: 'deadline.request', tag: 'relay', nowMs: 1000, waitMs: -5})).toEqual([
      {type: 'timer.schedule', tag: 'relay', ms: 0},
    ]);
    expect(open(t.get()).deadlines).toEqual({relay: 1000});
  });

  it('replaces the deadline on re-arm so the latest wait wins', () => {
    const t = rig();
    t.ask({type: 'deadline.request', tag: 'wait', nowMs: 1000, waitMs: 150});
    expect(t.ask({type: 'deadline.request', tag: 'wait', nowMs: 1100, waitMs: 50})).toEqual([
      {type: 'timer.schedule', tag: 'wait', ms: 50},
    ]);
    expect(open(t.get()).deadlines).toEqual({wait: 1150});
  });

  it('emits elapsed once when the owned deadline fires, then clears it', () => {
    const t = rig();
    t.ask({type: 'deadline.request', tag: 'wait', nowMs: 1000, waitMs: 150});
    t.ask({type: 'deadline.request', tag: 'relay', nowMs: 1000, waitMs: 25});
    expect(t.ask({type: 'timer.elapsed', tag: 'wait'})).toEqual([
      {type: 'notify.deadlineElapsed', tag: 'wait'},
    ]);
    expect(open(t.get()).deadlines).toEqual({relay: 1025});
    // The cleared tag falls back to the coalesce path; the other tag is untouched.
    expect(t.ask({type: 'timer.elapsed', tag: 'wait'})).toEqual([
      {type: 'notify.coalesced', tag: 'wait'},
    ]);
    expect(t.ask({type: 'timer.elapsed', tag: 'relay'})).toEqual([
      {type: 'notify.deadlineElapsed', tag: 'relay'},
    ]);
  });

  it('ignores deadline requests once closed', () => {
    const t = rig();
    t.ask({type: 'closed'});
    expect(t.get().kind).toBe('closed');
    expect(t.ask({type: 'deadline.request', tag: 'wait', nowMs: 1000, waitMs: 150})).toEqual([]);
  });
});
