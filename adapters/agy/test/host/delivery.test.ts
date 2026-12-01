import {describe, expect, it} from 'vitest';
import {SessionState, type InboxItem} from '../../src/state/index.js';
import {computeBatchId, Delivery, INBOX_LIMITS, MAX_BATCH_BYTES, MAX_BATCH_ITEMS} from '../../src/host/delivery.js';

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

describe('Delivery', () => {
  it('computes deterministic batchId and filters out status-only observations', () => {
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS});
    const delivery = new Delivery(state, {scope: 'conv-1', coalesceMs: 10});

    state.accept(makeStatus());
    state.accept(makeStatus());
    expect(delivery.offerForRelay()).toBeUndefined();
    expect(state.size).toBe(0);

    const e1 = makeEvent(1);
    const e2 = makeEvent(2);
    state.accept(makeStatus());
    state.accept(e1);
    state.accept(e2);

    const offered = delivery.offerForRelay();
    expect(offered).toBeDefined();
    expect(offered!.events).toHaveLength(2);
    expect(offered!.batchId).toBe(computeBatchId('conv-1', [e1, e2]));
    expect(offered!.count).toBe(3);
  });

  it('implements offered -> claimed -> done and release semantics', () => {
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS});
    const delivery = new Delivery(state, {scope: 'conv-1', coalesceMs: 10});
    state.accept(makeEvent(1));

    const first = delivery.offerForRelay()!;
    expect(state.size).toBe(1);
    // Repeated offer returns the exact same frozen batch.
    expect(delivery.offerForRelay()!.batchId).toBe(first.batchId);

    // Release while offered leaves item in inbox.
    expect(delivery.release(first.batchId)).toBe(true);
    expect(state.size).toBe(1);

    // Offer -> claim removes from inbox; release while claimed puts it back.
    const second = delivery.offerForRelay()!;
    expect(delivery.claim(second.batchId)).toBe(true);
    expect(state.size).toBe(0);
    expect(delivery.release(second.batchId)).toBe(true);
    expect(state.size).toBe(1);

    // Offer -> ack completes and empties inbox.
    const third = delivery.offerForRelay()!;
    expect(delivery.ack(third.batchId)).toBe(true);
    expect(state.size).toBe(0);
    expect(delivery.ack(third.batchId)).toBe(false);
  });

  it('caps batches at 100 items or 256 KiB, always taking at least 1 oversized item', () => {
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS});
    const delivery = new Delivery(state, {scope: 'conv-cap', coalesceMs: 10});

    for (let i = 1; i <= 110; i++) state.accept(makeEvent(i));
    const batch1 = delivery.drain()!;
    expect(batch1.events).toHaveLength(MAX_BATCH_ITEMS);
    expect(state.size).toBe(10);
    const batch2 = delivery.drain()!;
    expect(batch2.events).toHaveLength(10);

    // Single oversized event > 256 KiB is still taken alone.
    const bigPayload = 'x'.repeat(MAX_BATCH_BYTES + 2048);
    state.accept(makeEvent(200, {blob: bigPayload}));
    state.accept(makeEvent(201, {blob: 'small'}));
    const bigBatch = delivery.drain()!;
    expect(bigBatch.events).toHaveLength(1);
    expect(state.size).toBe(1);
    const smallBatch = delivery.drain()!;
    expect(smallBatch.events).toHaveLength(1);
  });

  it('drain() skips an offered prefix without disturbing it', () => {
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS});
    const delivery = new Delivery(state, {scope: 'conv-skip', coalesceMs: 10});

    state.accept(makeEvent(1));
    const offered = delivery.offerForRelay()!;
    expect(offered.events).toHaveLength(1);

    state.accept(makeEvent(2));
    state.accept(makeEvent(3));

    const drained = delivery.drain(1)!;
    expect(drained.events).toHaveLength(1);
    expect(drained.text).toContain('evt-2');
    expect(drained.text).not.toContain('evt-1');

    // Offered batch is still intact and acks cleanly.
    expect(delivery.ack(offered.batchId)).toBe(true);
    const last = delivery.drain()!;
    expect(last.text).toContain('evt-3');
    expect(state.size).toBe(0);
  });

  it('drains past an offered prefix atomically even above 500 queued items', () => {
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS});
    const delivery = new Delivery(state, {scope: 'conv-large', coalesceMs: 10});

    state.accept(makeEvent(1));
    const offered = delivery.offerForRelay()!;
    expect(offered.events).toHaveLength(1);

    for (let i = 2; i <= 600; i++) state.accept(makeEvent(i));
    expect(state.size).toBe(600);

    const drained = delivery.drain(50)!;
    expect(drained.events).toHaveLength(50);
    expect(drained.text).toContain('evt-2');
    expect(drained.text).not.toContain('"evt-1"');
    expect(state.size).toBe(550);
    expect(delivery.ack(offered.batchId)).toBe(true);
    expect(state.size).toBe(549);
  });

  it('prevents hooks and relay from stealing batches while wait_events is parked and coalesces bursts', async () => {
    const state = new SessionState(undefined, {inbox: INBOX_LIMITS});
    const delivery = new Delivery(state, {scope: 'conv-wait', coalesceMs: 40});

    const waitPromise = delivery.wait(2000);
    expect(delivery.hasParkedWaiter).toBe(true);
    expect(delivery.parkedWaiterCount).toBe(1);

    // Events arrive in a burst while waiter is parked.
    state.accept(makeEvent(10));
    delivery.schedule();

    // Neither hook nor relay may steal the batch while waiter is parked.
    expect(delivery.claimForHook()).toBeUndefined();
    expect(delivery.offerForRelay()).toBeUndefined();

    setTimeout(() => {
      state.accept(makeEvent(11));
      delivery.schedule();
    }, 10);

    const result = await waitPromise;
    expect(delivery.hasParkedWaiter).toBe(false);
    expect(result.batch?.events).toHaveLength(2);
    expect(result.batch?.text).toContain('evt-10');
    expect(result.batch?.text).toContain('evt-11');
    expect(state.size).toBe(0);

    // Once waiter is no longer parked, claimForHook works normally.
    state.accept(makeEvent(12));
    const hookBatch = delivery.claimForHook();
    expect(hookBatch?.text).toContain('evt-12');
    expect(state.size).toBe(0);
  });
});
