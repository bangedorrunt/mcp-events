import {describe, expect, it} from 'vitest';
import type {TimerControl} from '@mcp-events/core';
import {SessionState, type InboxItem} from '../../src/state/index.js';
import {Delivery, INBOX_LIMITS, MAX_BATCH_BYTES, MAX_BATCH_ITEMS} from '../../src/host/delivery.js';

function makeEvent(id: number, data: Record<string, unknown> = {n: id}): InboxItem {
  return {
    server: 'srv',
    watch: 'w1',
    observation: {
      type: 'event',
      event: {
        eventId: `evt-${id}`,
        name: 'demo.tick',
        timestamp: '2026-11-26T00:00:00Z',
        data,
        cursor: String(id),
      },
    },
  };
}

function makeStatus(): InboxItem {
  return {server: 'srv', watch: 'w1', observation: {type: 'status', status: 'retrying'}};
}

/** Timers that never fire: freezes renewal so claims lapse on schedule. */
function neverTimers(): TimerControl {
  return {schedule: () => 0, cancel: () => {}};
}

/** Controllable clock: claim expiry follows fake time, never wall sleeps. */
function fakeClock(startMs = 1_700_000_000_000) {
  let nowMs = startMs;
  return {
    now: () => new Date(nowMs),
    advance: (ms: number) => { nowMs += ms; },
  };
}

/** Scripted timers: renewal fires only when the test fires it. Firing then
 * awaiting any delivery round trip flushes the interpreter queue (single
 * global dispatch order), so no wall-clock sleep is needed. */
function scriptedTimers() {
  const pending: Array<{tag: string; fire: () => void}> = [];
  return {
    control: {
      schedule: (tag: string, _ms: number, fire: () => void): unknown => {
        const entry = {tag, fire};
        pending.push(entry);
        return entry;
      },
      cancel: (handle: unknown): void => {
        const i = pending.indexOf(handle as {tag: string; fire: () => void});
        if (i >= 0) pending.splice(i, 1);
      },
    } satisfies TimerControl,
    pending,
  };
}

/** Event wait: poll until ready without wall-clock sleeps. setImmediate ticks
 * only pump the event loop; the iteration cap fails fast when broken. */
async function pollUntil<T>(fn: () => Promise<T | undefined>, ready: (v: T | undefined) => boolean, cap = 2000): Promise<T | undefined> {
  let v: T | undefined;
  for (let i = 0; i < cap; i++) {
    v = await fn();
    if (ready(v)) return v;
    await new Promise<void>(resolve => setImmediate(resolve));
  }
  return v;
}

describe('Delivery', () => {
  it('uses stable fold batch ids and filters out status-only observations', async () => {
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS});
    const delivery = new Delivery(state, {scope: 'conv-1'});

    await state.accept(makeStatus());
    await state.accept(makeStatus());
    expect(await delivery.offerForRelay()).toBeUndefined();
    expect(state.size).toBe(0);

    const e1 = makeEvent(1);
    const e2 = makeEvent(2);
    await state.accept(makeStatus());
    await state.accept(e1);
    await state.accept(e2);

    const offered = await delivery.offerForRelay();
    expect(offered).toBeDefined();
    expect(offered!.events).toHaveLength(2);
    // Fold batch ids are deterministic (owner + item ids): re-offering the
    // memoized batch keeps the same id.
    expect(offered!.batchId).toMatch(/^b:[0-9a-f]{8}$/);
    const again = (await delivery.offerForRelay())!;
    expect(again.batchId).toBe(offered!.batchId);
    expect(offered!.count).toBe(2);
  });

  it('implements offered -> claimed -> done and re-serves released batches promptly', async () => {
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS});
    const delivery = new Delivery(state, {scope: 'conv-1', claimCeilingMs: 60_000});
    await state.accept(makeEvent(1));

    const first = (await delivery.offerForRelay())!;
    expect(state.size).toBe(1);
    // Repeated offer returns the exact same frozen batch.
    expect((await delivery.offerForRelay())!.batchId).toBe(first.batchId);

    // Release while offered keeps the item; the next offer re-serves it (same id).
    expect(delivery.release(first.batchId)).toBe(true);
    expect(state.size).toBe(1);
    const second = (await delivery.offerForRelay())!;
    expect(second.batchId).toBe(first.batchId);

    // Offer -> claim keeps the item; release while claimed also re-serves it.
    expect(delivery.claim(second.batchId)).toBe(true);
    expect(state.size).toBe(1);
    expect(delivery.release(second.batchId)).toBe(true);
    const third = (await delivery.offerForRelay())!;
    expect(third.batchId).toBe(first.batchId);

    // Offer -> ack completes and empties the queue.
    expect(await delivery.ack(third.batchId)).toBe(true);
    expect(state.size).toBe(0);
    expect(await delivery.ack(third.batchId)).toBe(false);
  });

  it('a released batch is immediately claimable by another bridge', async () => {
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS});
    const first = new Delivery(state, {scope: 'conv-release-a', claimCeilingMs: 300});
    const second = new Delivery(state, {scope: 'conv-release-b', claimCeilingMs: 300});
    await state.accept(makeEvent(1));

    const offered = (await first.offerForRelay())!;
    expect(offered.events).toHaveLength(1);
    expect(first.release(offered.batchId)).toBe(true);

    // Released claims are claimable again right away: poll until the async
    // core release lands.
    const taken = await pollUntil(() => second.offerForRelay(), v => v !== undefined);
    expect(taken?.events).toHaveLength(1);
    expect(await second.ack(taken!.batchId)).toBe(true);
    expect(state.size).toBe(0);
    first.close();
    second.close();
  }, 30000);

  it('an unreleased batch waits for the claim ceiling before another bridge takes it', async () => {
    const clock = fakeClock();
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS, now: clock.now});
    // Frozen timers: the first bridge never renews, so its claim lapses as
    // soon as fake time passes the ceiling; the second bridge takes over.
    const first = new Delivery(state, {scope: 'conv-expire-a', claimCeilingMs: 300, timers: neverTimers()});
    const second = new Delivery(state, {scope: 'conv-expire-b', claimCeilingMs: 300});
    await state.accept(makeEvent(2));

    const offered = (await first.offerForRelay())!;
    expect(offered.events).toHaveLength(1);
    // Without release the second bridge cannot take the batch yet.
    expect(await second.offerForRelay()).toBeUndefined();

    // Past the ceiling the lapsed claim frees the items; the second bridge
    // takes over once. No wall sleep: expiry follows the fake clock.
    clock.advance(500);
    const retaken = await pollUntil(() => second.offerForRelay(), v => v !== undefined);
    expect(retaken?.events).toHaveLength(1);
    expect(await second.ack(retaken!.batchId)).toBe(true);
    expect(state.size).toBe(0);
    first.close();
    second.close();
  }, 30000);

  it('renews a held offer past the claim ceiling so no second bridge can take it', async () => {
    const clock = fakeClock();
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS, now: clock.now});
    // Scripted renewal: the test fires each renew tick while fake time crosses
    // several ceilings, so no wall sleep is needed and load cannot starve it.
    const scripted = scriptedTimers();
    const first = new Delivery(state, {scope: 'conv-hold-a', claimCeilingMs: 500, timers: scripted.control});
    const second = new Delivery(state, {scope: 'conv-hold-b', claimCeilingMs: 500, timers: scripted.control});
    await state.accept(makeEvent(1));

    const offered = (await first.offerForRelay())!;
    expect(offered.events).toHaveLength(1);

    // Cross three ceilings one renew period at a time: each fired tick
    // refreshes claimedAt to fake now, so the hold stays live throughout and
    // no second bridge can take it. A fired timer queues interpreter work
    // without waiting for it, so the next demand may resolve instantly while
    // the renew is still queued (the late serve stashes); poll until a
    // demand gets a full drain and re-serves the memo.
    for (let i = 0; i < 9; i++) {
      clock.advance(500 / 3);
      for (const entry of scripted.pending.splice(0).filter(e => e.tag === 'renew')) entry.fire();
      const re = await pollUntil(() => first.offerForRelay(), v => v?.batchId === offered.batchId);
      expect(re?.batchId).toBe(offered.batchId);
      expect(await second.offerForRelay()).toBeUndefined();
    }

    // Once acked the items are gone for everyone.
    expect(await first.ack(offered.batchId)).toBe(true);
    expect(state.size).toBe(0);
    expect(await second.offerForRelay()).toBeUndefined();
    first.close();
    second.close();
  }, 30000);

  it('drops an offered batch whose core claim lapsed and claims fresh instead', async () => {
    const clock = fakeClock();
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS, now: clock.now});
    const delivery = new Delivery(state, {scope: 'conv-stale', claimCeilingMs: 100, timers: neverTimers()});
    await state.accept(makeEvent(1));

    const offered = (await delivery.offerForRelay())!;
    expect(offered.events).toHaveLength(1);
    // No renewal runs, so advancing fake time past the ceiling lapses the
    // claim. The next offer probes the memo, finds the backing claim dead,
    // and drops it (answering empty); the one after claims the freed items
    // fresh.
    clock.advance(250);
    const dropped = await pollUntil(() => delivery.offerForRelay(), v => v === undefined);
    expect(dropped).toBeUndefined();
    const fresh = (await delivery.offerForRelay())!;
    expect(fresh.events).toHaveLength(1);
    expect(await delivery.ack(fresh.batchId)).toBe(true);
    expect(state.size).toBe(0);
    delivery.close();
  }, 30000);

  it('caps batches at 100 items or 256 KiB, always taking at least 1 oversized item', async () => {
    // Roomy inbox: this tests the fold's per-batch caps, not inbox limits.
    const state = new SessionState(undefined, {inbox: {maxItems: 1000, maxBytes: 8 * 1024 * 1024}});
    const delivery = new Delivery(state, {scope: 'conv-cap'});

    for (let i = 1; i <= 110; i++) await state.accept(makeEvent(i));
    const batch1 = (await delivery.drain())!;
    expect(batch1.events).toHaveLength(MAX_BATCH_ITEMS);
    // The caller owns the ack: items stay queued until the host write succeeds.
    expect(state.size).toBe(110);
    expect(await delivery.ack(batch1.batchId)).toBe(true);
    expect(state.size).toBe(10);
    const batch2 = (await delivery.drain())!;
    expect(batch2.events).toHaveLength(10);
    expect(await delivery.ack(batch2.batchId)).toBe(true);

    // Single oversized event > 256 KiB is still taken alone.
    const bigPayload = 'x'.repeat(MAX_BATCH_BYTES + 2048);
    await state.accept(makeEvent(200, {blob: bigPayload}));
    await state.accept(makeEvent(201, {blob: 'small'}));
    const bigBatch = (await delivery.drain())!;
    expect(bigBatch.events).toHaveLength(1);
    expect(state.size).toBe(2);
    expect(await delivery.ack(bigBatch.batchId)).toBe(true);
    expect(state.size).toBe(1);
    const smallBatch = (await delivery.drain())!;
    expect(smallBatch.events).toHaveLength(1);
    expect(await delivery.ack(smallBatch.batchId)).toBe(true);
    expect(state.size).toBe(0);
  }, 120_000);

  it('drain() skips an offered prefix without disturbing it', async () => {
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS});
    const delivery = new Delivery(state, {scope: 'conv-skip'});

    await state.accept(makeEvent(1));
    const offered = (await delivery.offerForRelay())!;
    expect(offered.events).toHaveLength(1);

    await state.accept(makeEvent(2));
    await state.accept(makeEvent(3));

    const drained = (await delivery.drain(1))!;
    expect(drained.events).toHaveLength(1);
    expect(drained.text).toContain('evt-2');
    expect(drained.text).not.toContain('evt-1');
    expect(state.size).toBe(3);

    // Offered batch is still intact and acks cleanly.
    expect(await delivery.ack(offered.batchId)).toBe(true);
    expect(await delivery.ack(drained.batchId)).toBe(true);
    const last = (await delivery.drain())!;
    expect(last.text).toContain('evt-3');
    expect(await delivery.ack(last.batchId)).toBe(true);
    expect(state.size).toBe(0);
  });

  it('drains past an offered prefix atomically even above 500 queued items', async () => {
    // Roomy inbox: this tests drain/offer isolation, not inbox limits.
    const state = new SessionState(undefined, {inbox: {maxItems: 1000, maxBytes: 8 * 1024 * 1024}});
    const delivery = new Delivery(state, {scope: 'conv-large'});

    await state.accept(makeEvent(1));
    const offered = (await delivery.offerForRelay())!;
    expect(offered.events).toHaveLength(1);

    for (let i = 2; i <= 600; i++) await state.accept(makeEvent(i));
    expect(state.size).toBe(600);

    const drained = (await delivery.drain(50))!;
    expect(drained.events).toHaveLength(50);
    expect(drained.text).toContain('evt-2');
    expect(drained.text).not.toContain('"evt-1"');
    expect(state.size).toBe(600);
    expect(await delivery.ack(drained.batchId)).toBe(true);
    expect(state.size).toBe(550);
    expect(await delivery.ack(offered.batchId)).toBe(true);
    expect(state.size).toBe(549);
  }, 120_000);

  it('prevents hooks and relay from stealing batches while wait_events is parked and coalesces bursts', async () => {
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS});
    const delivery = new Delivery(state, {scope: 'conv-wait'});

    const waitPromise = delivery.wait(2000);
    expect(delivery.hasParkedWaiter).toBe(true);
    expect(delivery.parkedWaiterCount).toBe(1);

    // Events arrive in a burst while waiter is parked.
    await state.accept(makeEvent(10));
    await state.accept(makeEvent(11));
    delivery.schedule();
    delivery.schedule();

    // Neither hook nor relay may steal the batch while waiter is parked.
    expect(await delivery.claimForHook()).toBeUndefined();
    expect(await delivery.offerForRelay()).toBeUndefined();

    const result = await waitPromise;
    expect(delivery.hasParkedWaiter).toBe(false);
    expect(result.batch?.events).toHaveLength(2);
    expect(result.batch?.text).toContain('evt-10');
    expect(result.batch?.text).toContain('evt-11');
    // wait() claims; the caller acks after the host write.
    expect(state.size).toBe(2);
    expect(await delivery.ack(result.batch!.batchId)).toBe(true);
    expect(state.size).toBe(0);

    // Once waiter is no longer parked, claimForHook works normally.
    await state.accept(makeEvent(12));
    const hookBatch = await delivery.claimForHook();
    expect(hookBatch?.text).toContain('evt-12');
    expect(state.size).toBe(1);
    expect(await delivery.ack(hookBatch!.batchId)).toBe(true);
    expect(state.size).toBe(0);
  });

  it('wait resolves at the deadline on the fold coalesce timer with no arrivals', async () => {
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS});
    const delivery = new Delivery(state, {scope: 'conv-deadline'});
    const start = Date.now();
    const result = await delivery.wait(150);
    const elapsed = Date.now() - start;
    expect(result.batch).toBeUndefined();
    // Deadline, not instant and not hanging: the fold timer owns the wait.
    expect(elapsed).toBeGreaterThanOrEqual(120);
    expect(elapsed).toBeLessThan(10_000);
    expect(delivery.hasParkedWaiter).toBe(false);
    delivery.close();
  }, 30_000);

  it('wait honors a frozen clock: the fold owns the deadline, not Date.now', async () => {
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS});
    const delivery = new Delivery(state, {scope: 'conv-frozen'});
    // Freeze the host clock for the whole wait: remaining computed from
    // Date.now would never decrease and the loop would hang. The fold timer
    // fires on real time, so the wait still ends at the deadline.
    const frozen = Date.now();
    const realNow = Date.now;
    Date.now = () => frozen;
    try {
      const result = await delivery.wait(150);
      expect(result.batch).toBeUndefined();
    } finally {
      Date.now = realNow;
    }
    expect(delivery.hasParkedWaiter).toBe(false);
    delivery.close();
  }, 30_000);

  it('redelivers an unacked drain after the claim ceiling but never an acked one', async () => {
    const clock = fakeClock();
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS, now: clock.now});
    // Frozen timers: nothing renews, so every claim lapses when fake time
    // passes the ceiling and redelivery is deterministic.
    const delivery = new Delivery(state, {scope: 'conv-redeliver', claimCeilingMs: 150, timers: neverTimers()});
    await state.accept(makeEvent(1));

    // Acked drain is gone for good.
    const first = (await delivery.drain())!;
    expect(first.text).toContain('evt-1');
    expect(state.size).toBe(1);
    expect(await delivery.ack(first.batchId)).toBe(true);
    expect(state.size).toBe(0);

    // Unacked drain keeps the items queued until the host write is acked.
    await state.accept(makeEvent(2));
    const unacked = (await delivery.drain())!;
    expect(unacked.text).toContain('evt-2');
    expect(state.size).toBe(1);

    // Past the ceiling the lapsed claim frees the items; the next drain
    // re-serves them under the same deterministic batch id.
    clock.advance(400);
    const redelivered = await pollUntil(() => delivery.drain(), v => v?.batchId === unacked.batchId);
    expect(redelivered?.text).toContain('evt-2');
    expect(redelivered!.batchId).toBe(unacked.batchId);
    expect(await delivery.ack(redelivered!.batchId)).toBe(true);
    expect(state.size).toBe(0);
  }, 30000);
});
