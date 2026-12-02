import {describe, expect, it} from 'vitest';
import type {
  ClaimId,
  DeliveryCmd,
  DeliveryModel,
  DeliveryMsg,
  ItemDescriptor,
  ItemId,
} from '../../src/fold/delivery.js';
import type {PendingItemV1} from '../../src/state/types.js';
import {createDeliveryFold, initialDelivery} from '../../src/fold/delivery.js';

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

describe('delivery fold', () => {
  it('holds stored items and serves them on drain, renewing first', () => {
    let model = initialDelivery();
    let r = step(model, stored(['e1', 'e2'], 'c1'));
    // Storing makes the fold outstanding: the renewal timer arms.
    expect(r.cmds).toEqual([{type: 'timer.schedule', tag: 'renew', ms: 20_000}]);
    model = r.model;
    r = step(model, {type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    const [renew, respond] = r.cmds;
    expect(renew).toEqual({type: 'store.renew', claimId: 'c1'});
    expect(respond?.type).toBe('respond.batch');
    const served = batches(r.cmds);
    expect(served).toHaveLength(1);
    expect(served[0]!.itemIds).toEqual(['e1', 'e2']);
    expect(served[0]!.claims).toEqual([{claimId: 'c1', itemIds: ['e1', 'e2']}]);
    const m = open(r.model);
    expect(m.held).toEqual([]);
    expect(m.handedOff).toHaveLength(1);
  });

  it('drops status items immediately and never offers them', () => {
    let model = initialDelivery();
    let r = step(model, stored(['s1'], 'c1', 'status'));
    expect(r.cmds).toEqual([{type: 'store.dropStatus', claimId: 'c1', itemIds: ['s1']}]);
    model = r.model;
    expect(open(model).held).toEqual([]);
    r = step(model, {type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(r.cmds).toEqual([
      {type: 'store.claim', owner: 'test-owner', max: 10, ceilingMs: 60_000},
      {type: 'respond.empty', reason: 'empty'},
    ]);
    r = step(r.model, {type: 'offer.requested'});
    expect(r.cmds).toEqual([
      {type: 'store.claim', owner: 'test-owner', max: 100, ceilingMs: 60_000},
      {type: 'respond.empty', reason: 'empty'},
    ]);
  });

  it('trims to maxBytes and keeps leftovers held', () => {
    let model = initialDelivery();
    let r = step(model, stored(['e1', 'e2', 'e3'], 'c1'));
    model = r.model;
    r = step(model, {type: 'drain.requested', maxEvents: 10, maxBytes: 25});
    // 10 + 10 fit in 25; the third stays held even though maxEvents allows it.
    expect(batches(r.cmds)[0]!.itemIds).toEqual(['e1', 'e2']);
    expect(open(r.model).held.map(h => String(h.item.id))).toEqual(['e3']);
    r = step(r.model, {type: 'drain.requested', maxEvents: 10, maxBytes: 25});
    expect(batches(r.cmds)[0]!.itemIds).toEqual(['e3']);
    expect(open(r.model).held).toEqual([]);
  });

  it('offer-while-two-handed-off-then-ack-one fans out per claim subset', () => {
    let model = initialDelivery();
    const ask = (msg: DeliveryMsg): DeliveryCmd[] => {
      const r = step(model, msg);
      model = r.model;
      return r.cmds;
    };
    ask(stored(['e1'], 'c1'));
    ask(stored(['e2'], 'c2'));
    const offered = batches(ask({type: 'offer.requested'}));
    expect(offered).toHaveLength(1);
    expect(offered[0]!.itemIds).toEqual(['e1', 'e2']);
    expect(offered[0]!.claims).toEqual([{claimId: 'c1', itemIds: ['e1']}, {claimId: 'c2', itemIds: ['e2']}]);
    ask(stored(['e3', 'e4'], 'c3'));
    const first = batches(ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000}));
    ask(stored(['e5'], 'c4'));
    const second = batches(ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000}));
    expect(first).toHaveLength(1);
    expect(second).toHaveLength(1);
    const m = open(model);
    expect(m.offer?.kind).toBe('offered');
    expect(m.handedOff).toHaveLength(2);
    // Ack exactly one handed-off batch: per-claim-subset acks, rest retained.
    const acked = ask({type: 'batch.acked', batchId: first[0]!.batchId});
    expect(acks(acked)).toEqual([{claimId: 'c3', itemIds: ['e3', 'e4']}]);
    const after = open(model);
    expect(after.handedOff.map(b => b.batchId)).toEqual([second[0]!.batchId]);
    expect(after.offer?.kind).toBe('offered');
  });

  it('probeFailed drops dead-claim items everywhere and never re-serves them', () => {
    let model = initialDelivery();
    const ask = (msg: DeliveryMsg): DeliveryCmd[] => {
      const r = step(model, msg);
      model = r.model;
      return r.cmds;
    };
    ask(stored(['e1'], 'c1'));
    const offered = batches(ask({type: 'offer.requested'}));
    expect(offered).toHaveLength(1);
    ask(stored(['e2'], 'c2'));
    ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    // Dead offered batch: cleared silently; the next offer re-serves fresh.
    // Live handed-off batch: retained, still acks by its own claim.
    const droppedOffer = ask({type: 'claim.probeFailed', claimId: c('c1')});
    expect(droppedOffer).toEqual([]);
    const m = open(model);
    expect(m.offer).toEqual({kind: 'none'});
    expect(m.held).toEqual([]);
    expect(m.handedOff).toHaveLength(1);
    const acked = ask({type: 'batch.acked', batchId: m.handedOff[0]!.batchId});
    expect(acks(acked)).toEqual([{claimId: 'c2', itemIds: ['e2']}]);
    // A late ack for the dropped offer is a silent no-op.
    const late = ask({type: 'batch.acked', batchId: offered[0]!.batchId});
    expect(late).toEqual([]);
  });

  it('probeFailed on a handed-off batch tells the host its ack will never arrive', () => {
    let model = initialDelivery();
    const ask = (msg: DeliveryMsg): DeliveryCmd[] => {
      const r = step(model, msg);
      model = r.model;
      return r.cmds;
    };
    ask(stored(['e1'], 'c1'));
    ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    const dropped = ask({type: 'claim.probeFailed', claimId: c('c1')});
    expect(dropped).toEqual([
      {
        type: 'notify.text',
        text: expect.stringContaining('no longer live'),
      },
      {type: 'timer.cancel', tag: 'renew'},
    ]);
    expect(open(model).handedOff).toEqual([]);
    // The store stays the source of truth: re-claimed items arrive as a new
    // stored batch and serve normally.
    ask(stored(['e1'], 'c9'));
    const reoffered = batches(ask({type: 'offer.requested'}));
    expect(reoffered[0]!.itemIds).toEqual(['e1']);
    expect(reoffered[0]!.claims).toEqual([{claimId: 'c9', itemIds: ['e1']}]);
  });

  it('arms the renewal timer while outstanding and disarms when quiet', () => {
    let model = initialDelivery();
    const ask = (msg: DeliveryMsg): DeliveryCmd[] => {
      const r = step(model, msg);
      model = r.model;
      return r.cmds;
    };
    const count = (cmds: DeliveryCmd[][], type: DeliveryCmd['type']): number =>
      cmds.flat().filter(cmd => cmd.type === type).length;
    const seen: DeliveryCmd[][] = [];
    seen.push(ask(stored(['e1'], 'c1')));
    seen.push(ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000}));
    seen.push(ask(stored(['e2'], 'c2')));
    seen.push(ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000}));
    // Outstanding throughout: exactly one schedule, no cancel.
    expect(count(seen, 'timer.schedule')).toBe(1);
    expect(count(seen, 'timer.cancel')).toBe(0);
    const m = open(model);
    const ackAll = [...m.handedOff.map(b => b.batchId)];
    for (const id of ackAll) seen.push(ask({type: 'batch.acked', batchId: id}));
    // Quiet again: exactly one cancel.
    expect(count(seen, 'timer.cancel')).toBe(1);
  });

  it('timer.elapsed renews every outstanding claim', () => {
    let model = initialDelivery();
    const ask = (msg: DeliveryMsg): DeliveryCmd[] => {
      const r = step(model, msg);
      model = r.model;
      return r.cmds;
    };
    ask(stored(['e1'], 'c1'));
    ask({type: 'offer.requested'});
    ask(stored(['e2'], 'c2'));
    ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    const renewed = ask({type: 'timer.elapsed', tag: 'renew'});
    const ids = renewed.flatMap(cmd => (cmd.type === 'store.renew' ? [cmd.claimId as string] : [])).sort();
    expect(ids).toEqual(['c1', 'c2']);
  });

  it('release drops the batch and releases the claim for re-claim', () => {
    let model = initialDelivery();
    const ask = (msg: DeliveryMsg): DeliveryCmd[] => {
      const r = step(model, msg);
      model = r.model;
      return r.cmds;
    };
    ask(stored(['e1', 'e2'], 'c1'));
    const offered = batches(ask({type: 'offer.requested'}));
    const released = ask({type: 'batch.released', batchId: offered[0]!.batchId});
    expect(released).toContainEqual({type: 'store.release', claimId: 'c1'});
    const m = open(model);
    expect(m.offer).toEqual({kind: 'none'});
    // No descriptor cache in the fold: released items re-enter only through
    // a fresh store.claim → items.stored round trip.
    expect(m.held).toEqual([]);
    const reoffered = ask({type: 'offer.requested'});
    expect(reoffered).toContainEqual({type: 'store.claim', owner: 'test-owner', max: 100, ceilingMs: 60_000});
    expect(batches(reoffered)).toHaveLength(0);
    ask(stored(['e1', 'e2'], 'c9'));
    const served = batches(ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000}));
    expect(served[0]!.claims).toEqual([{claimId: 'c9', itemIds: ['e1', 'e2']}]);
  });

  it('closed ignores messages and close disarms the timer', () => {
    const quiet = step(initialDelivery(), {type: 'closed'});
    expect(quiet.model).toEqual({kind: 'closed'});
    expect(quiet.cmds).toEqual([]);
    const ignored = step(quiet.model, {type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(ignored.cmds).toEqual([]);
    let model = initialDelivery();
    const ask = (msg: DeliveryMsg): DeliveryCmd[] => {
      const r = step(model, msg);
      model = r.model;
      return r.cmds;
    };
    ask(stored(['e1'], 'c1'));
    const closed = ask({type: 'closed'});
    expect(model).toEqual({kind: 'closed'});
    expect(closed).toEqual([{type: 'timer.cancel', tag: 'renew'}]);
  });

  it('replays deterministically: same log, same commands', () => {
    const log: DeliveryMsg[] = [
      stored(['e1', 'e2'], 'c1'),
      {type: 'offer.requested'},
      stored(['e3'], 'c2'),
      {type: 'drain.requested', maxEvents: 1, maxBytes: 1000},
      {type: 'waiter.parked'},
      {type: 'claim.renewed', claimId: c('c1')},
    ];
    const first: DeliveryCmd[][] = [];
    let a = initialDelivery();
    for (const msg of log) {
      const r = step(a, msg);
      a = r.model;
      first.push(r.cmds);
    }
    const second: DeliveryCmd[][] = [];
    let b = initialDelivery();
    for (const msg of log) {
      const r = step(b, msg);
      b = r.model;
      second.push(r.cmds);
    }
    expect(second).toEqual(first);
    expect(b).toEqual(a);
  });

  it('degrades on store.failed, retries the pending claim, recovers on store.ready', () => {
    let model = initialDelivery();
    const ask = (msg: DeliveryMsg): DeliveryCmd[] => {
      const r = step(model, msg);
      model = r.model;
      return r.cmds;
    };
    // A demand claim goes out and stays pending until items.stored.
    const demanded = ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(demanded).toContainEqual({
      type: 'store.claim', owner: 'test-owner', max: 10, ceilingMs: 60_000,
    });
    // The store write fails: degrade, reseed from the salvaged queue,
    // notify, and schedule the store-retry timer.
    const failed = ask({type: 'store.failed', error: 'disk full', readableQueue: [prow('e9')]});
    expect(failed).toContainEqual({type: 'notify.text', text: expect.stringContaining('disk full')});
    expect(failed).toContainEqual({type: 'store.reseed', items: [prow('e9')]});
    expect(failed).toContainEqual({type: 'timer.schedule', tag: 'store-retry', ms: expect.any(Number)});
    if (model.kind !== 'open') throw new Error('unreachable');
    expect(model.persistence).toEqual({
      kind: 'degraded',
      warning: {code: 'PERSISTENCE_UNAVAILABLE', operation: 'write', message: 'disk full'},
    });
    // The retry tick re-emits the pending claim and re-arms the timer.
    const retried = ask({type: 'timer.elapsed', tag: 'store-retry'});
    expect(retried).toContainEqual({
      type: 'store.claim', owner: 'test-owner', max: 10, ceilingMs: 60_000,
    });
    expect(retried.filter(cmd => cmd.type === 'timer.schedule')).toHaveLength(1);
    // Recovery returns to durable; the pending claim still awaits items.
    const ready = ask({type: 'store.ready'});
    if (model.kind !== 'open') throw new Error('unreachable');
    expect(model.persistence).toEqual({kind: 'durable'});
    expect(ready).toContainEqual({type: 'timer.cancel', tag: 'store-retry'});
    const stored = ask({type: 'items.stored', items: [item('e1')], claimId: c('c1')});
    // Held items arm the renewal window again.
    expect(stored).toEqual([{type: 'timer.schedule', tag: 'renew', ms: 20_000}]);
    // A stale retry tick after recovery is a silent no-op.
    expect(ask({type: 'timer.elapsed', tag: 'store-retry'})).toEqual([]);
  });

  it('does not pile new claims onto a degraded store', () => {
    let model = initialDelivery();
    const ask = (msg: DeliveryMsg): DeliveryCmd[] => {
      const r = step(model, msg);
      model = r.model;
      return r.cmds;
    };
    ask({type: 'store.failed', error: 'x', readableQueue: []});
    const demanded = ask({type: 'drain.requested', maxEvents: 10, maxBytes: 1000});
    expect(demanded).toEqual([{type: 'respond.empty', reason: 'empty'}]);
    expect(demanded.some(cmd => cmd.type === 'store.claim')).toBe(false);
  });

  it('probes a quiet degraded store on the retry tick instead of going dark', () => {
    let model = initialDelivery();
    const ask = (msg: DeliveryMsg): DeliveryCmd[] => {
      const r = step(model, msg);
      model = r.model;
      return r.cmds;
    };
    // Degraded with no pending claim: the tick probes with a minimal claim
    // so recovery is automatic instead of stalling on gated demands.
    ask({type: 'store.failed', error: 'x', readableQueue: []});
    const probed = ask({type: 'timer.elapsed', tag: 'store-retry'});
    expect(probed).toContainEqual({type: 'store.claim', owner: 'test-owner', max: 1, ceilingMs: 60_000});
    expect(probed.filter(cmd => cmd.type === 'timer.schedule')).toHaveLength(1);
  });
});
