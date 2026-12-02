import type {JSONRPCRequest} from '@modelcontextprotocol/client';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {ConsumerError, EventsClient, type ClientOptions, type Observation} from '../../../src/client.ts';
import {EventsClientErrorCode as ErrorCode} from '../../../src/errors.ts';
import {EventsWire} from '../../../src/wire.ts';
import {TestTransport} from './transport.ts';

const descriptor = {
  name: 'example.changed', delivery: ['poll', 'push'], inputSchema: true, payloadSchema: true,
};
const options = {name: descriptor.name, arguments: {}, cursor: 'saved'};
const event = (eventId: string, cursor: string | null = eventId) => ({
  eventId, cursor, name: descriptor.name, timestamp: '2026-10-29T12:00:00Z', data: {value: 1},
});
const cleanups: Array<() => Promise<void>> = [];
const flush = () => vi.advanceTimersByTimeAsync(0);

beforeEach(() => {
  vi.useFakeTimers();
  vi.spyOn(Math, 'random').mockReturnValue(0);
});
afterEach(async () => {
  for (const close of cleanups.splice(0).reverse()) await close();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

async function setup(mode: 'poll' | 'push', settings: ClientOptions = {}) {
  const transport = new TestTransport();
  const client = new EventsClient(new EventsWire(transport), {retryMs: 10, pollFloorMs: 10, heartbeatMs: 100, maxRetries: 2, ...settings});
  cleanups.push(() => client.close());
  const requests: JSONRPCRequest[] = [];
  transport.handle = request => {
    if (request.method === 'events/list') transport.respond(request, {events: [{...descriptor, delivery: [mode]}]});
    else requests.push(request);
  };
  await client.connect();
  return {client, transport, requests};
}

describe('poll watches', () => {
  it('delivers events and advances the checkpoint only after acceptance', async () => {
    const {client, transport, requests} = await setup('poll');
    const accepted: Observation[] = [];
    const checkpoint = vi.fn();
    const watch = client.watch({...options, mode: 'poll', maxAgeMs: 500, maxEvents: 2}, item => { accepted.push(item); }, checkpoint);
    await flush();
    expect(requests[0]?.params).toMatchObject({name: descriptor.name, cursor: 'saved', maxAgeMs: 500, maxEvents: 2});
    transport.respond(requests[0]!, {events: [event('e')], cursor: 'next', truncated: false, hasMore: false, nextPollMs: 60_000});
    await watch.ready;
    expect(accepted).toEqual([{type: 'event', event: event('e')}]);
    expect(checkpoint.mock.calls.map(([cursor]) => cursor)).toEqual(['next']);
    expect(watch.cursor).toBe('next');
    expect(watch.status).toBe('active');
    await watch.stop();
  });

  it('delivers a repeated truncated cursor only once per watch', async () => {
    const {client, transport, requests} = await setup('poll');
    transport.handle = request => {
      if (request.method === 'events/list') transport.respond(request, {events: [{...descriptor, delivery: ['poll']}]});
      else {
        requests.push(request);
        const first = requests.length === 1;
        transport.respond(request, {
          events: [event(first ? 'a' : 'b')], cursor: 'gap', truncated: true,
          hasMore: first, nextPollMs: 60_000,
        });
      }
    };
    const accepted: Observation[] = [];
    const watch = client.watch({...options, mode: 'poll'}, item => { accepted.push(item); });
    await watch.ready;
    await vi.waitFor(() => expect(requests).toHaveLength(2));
    await vi.waitFor(() => expect(watch.cursor).toBe('gap'));
    expect(accepted.filter(item => item.type === 'gap')).toEqual([{type: 'gap', cursor: 'gap'}]);
    expect(accepted.filter(item => item.type === 'event').map(item => item.event.eventId)).toEqual(['a', 'b']);
    await watch.stop();
  });
});

describe('callback failures', () => {
  it.each([
    {name: 'unknown accept exceptions', failure: new Error('consumer bug')},
    {name: 'non-retryable ConsumerError accept exceptions', failure: new ConsumerError('consumer stopped', {retryable: false})},
  ])('does not retry $name', async ({failure}) => {
    const {client, transport, requests} = await setup('poll');
    const accept = vi.fn((observation: Observation) => {
      if (observation.type === 'event') throw failure;
    });
    const watch = client.watch({...options, mode: 'poll'}, accept);
    const closed = watch.closed.catch(reason => reason);
    await flush();
    transport.respond(requests[0]!, {events: [event('e')], cursor: 'next', truncated: false, hasMore: false, nextPollMs: 60_000});
    await vi.advanceTimersByTimeAsync(100);
    expect(await closed).toMatchObject({code: ErrorCode.ConsumerFailed, cause: failure});
    expect(accept.mock.calls.filter(([observation]) => observation.type === 'event')).toHaveLength(1);
  });

  it.each([
    {name: 'unknown checkpoint exceptions', failure: new Error('checkpoint bug')},
    {name: 'non-retryable ConsumerError checkpoint exceptions', failure: new ConsumerError('checkpoint stopped', {retryable: false})},
  ])('does not retry $name', async ({failure}) => {
    const {client, transport, requests} = await setup('poll');
    const checkpoint = vi.fn(() => { throw failure; });
    const watch = client.watch({...options, mode: 'poll'}, () => {}, checkpoint);
    const closed = watch.closed.catch(reason => reason);
    await flush();
    transport.respond(requests[0]!, {events: [], cursor: 'next', truncated: false, hasMore: false, nextPollMs: 60_000});
    await vi.advanceTimersByTimeAsync(100);
    expect(await closed).toMatchObject({code: ErrorCode.CheckpointFailed, cause: failure, retryable: false});
    expect(checkpoint).toHaveBeenCalledOnce();
  });

  it('retries an explicitly retryable ConsumerError from accept', async () => {
    const {client, transport, requests} = await setup('poll');
    let eventAttempts = 0;
    const accepted: Observation[] = [];
    const watch = client.watch({...options, mode: 'poll'}, observation => {
      accepted.push(observation);
      if (observation.type !== 'event') return;
      if (++eventAttempts === 1) throw new ConsumerError('consumer busy', {retryable: true});
    });
    const ready = watch.ready.catch(reason => reason);
    await flush();
    transport.respond(requests[0]!, {events: [event('e')], cursor: 'next', truncated: false, hasMore: false, nextPollMs: 60_000});
    await vi.advanceTimersByTimeAsync(10);
    expect(await ready).toBeUndefined();
    expect(eventAttempts).toBe(2);
    expect(accepted).toContainEqual({type: 'status', status: 'retrying'});
    await watch.stop();
  });

  it('retries an explicitly retryable ConsumerError from checkpoint', async () => {
    const {client, transport, requests} = await setup('poll');
    const checkpoint = vi.fn()
      .mockRejectedValueOnce(new ConsumerError('checkpoint busy', {retryable: true}))
      .mockResolvedValue(undefined);
    const watch = client.watch({...options, mode: 'poll'}, () => {}, checkpoint);
    const ready = watch.ready.catch(reason => reason);
    await flush();
    transport.respond(requests[0]!, {events: [], cursor: 'next', truncated: false, hasMore: false, nextPollMs: 60_000});
    await vi.advanceTimersByTimeAsync(10);
    expect(await ready).toBeUndefined();
    expect(checkpoint).toHaveBeenCalledTimes(2);
    expect(watch.cursor).toBe('next');
    await watch.stop();
  });
});

describe('callback cancellation', () => {
  it.each(['accept', 'checkpoint'] as const)('passes a signal and settles stop when %s ignores cancellation', async target => {
    const {client, transport, requests} = await setup('poll');
    const pending = Promise.withResolvers<void>();
    let callbackSignal: AbortSignal | undefined;
    const accept = vi.fn((observation: Observation, signal?: AbortSignal) => {
      if (target === 'accept' && observation.type === 'event') {
        callbackSignal = signal;
        return pending.promise;
      }
    });
    const checkpoint = vi.fn((_cursor: string | null, signal?: AbortSignal) => {
      if (target === 'checkpoint') {
        callbackSignal = signal;
        return pending.promise;
      }
    });
    const watch = client.watch({...options, mode: 'poll'}, accept, checkpoint);
    await flush();
    transport.respond(requests[0]!, {
      events: target === 'accept' ? [event('e')] : [], cursor: 'next', truncated: false, hasMore: false, nextPollMs: 60_000,
    });
    await vi.waitFor(() => expect(target === 'accept' ? accept : checkpoint).toHaveBeenCalled());
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => { unhandled.push(reason); };
    process.on('unhandledRejection', onUnhandled);
    try {
      expect(callbackSignal).toBeInstanceOf(AbortSignal);
      let stopped = false;
      const stopping = watch.stop().then(() => { stopped = true; });
      await flush();
      const stoppedWithoutCallback = stopped;
      pending.reject(new Error('late callback rejection'));
      await flush();
      await stopping;
      expect(stoppedWithoutCallback).toBe(true);
      expect(callbackSignal?.aborted).toBe(true);
      expect(unhandled).toEqual([]);
    } finally {
      process.off('unhandledRejection', onUnhandled);
      pending.resolve();
      await watch.stop();
    }
  });
});

describe('push watches', () => {
  it('checkpoints active, event, and heartbeat cursors in order', async () => {
    const {client, transport, requests} = await setup('push');
    const accepted: Observation[] = [];
    const checkpoint = vi.fn();
    const watch = client.watch({...options, mode: 'push'}, item => { accepted.push(item); }, checkpoint);
    await flush();
    transport.notify(requests[0]!, 'active', {cursor: 'active', truncated: false});
    await watch.ready;
    transport.notify(requests[0]!, 'event', event('e'));
    transport.notify(requests[0]!, 'heartbeat', {cursor: 'heartbeat'});
    await flush();
    expect(accepted).toEqual([{type: 'event', event: expect.objectContaining(event('e'))}]);
    expect(checkpoint.mock.calls.map(([cursor]) => cursor)).toEqual(['active', 'e', 'heartbeat']);
    expect(watch.cursor).toBe('heartbeat');
    expect(requests).toHaveLength(1);
    await watch.stop();
  });

  it('bounds delivered gap history by maxTrackedEventIds', async () => {
    const {client, transport, requests} = await setup('push', {maxTrackedEventIds: 1});
    const accepted: Observation[] = [];
    const watch = client.watch({...options, mode: 'push'}, item => { accepted.push(item); });
    await flush();
    for (const cursor of ['first', 'second', 'first']) {
      transport.notify(requests[0]!, 'active', {cursor, truncated: true});
    }
    await watch.ready;
    await flush();
    expect(accepted.filter(item => item.type === 'gap')).toEqual([
      {type: 'gap', cursor: 'first'}, {type: 'gap', cursor: 'second'}, {type: 'gap', cursor: 'first'},
    ]);
    await watch.stop();
  });

  it('deduplicates repeated active gap observations by cursor', async () => {
    const {client, transport, requests} = await setup('push');
    const accepted: Observation[] = [];
    const watch = client.watch({...options, mode: 'push'}, item => { accepted.push(item); });
    await flush();
    transport.notify(requests[0]!, 'active', {cursor: 'gap', truncated: true});
    transport.notify(requests[0]!, 'active', {cursor: 'gap', truncated: true});
    await watch.ready;
    await flush();
    expect(accepted.filter(item => item.type === 'gap')).toEqual([{type: 'gap', cursor: 'gap'}]);
    expect(watch.cursor).toBe('gap');
    await watch.stop();
  });
});

describe('push silence watchdog', () => {
  it('reconnects on heartbeat silence using the granted interval, keeping the last cursor', async () => {
    // Granted 500 ms heartbeats go silent: the watchdog must fire from the
    // granted interval (not the requested 30 s) and reconnect the stream
    // from the last delivered cursor.
    const {client, transport, requests} = await setup('push', {heartbeatMs: 30_000});
    const accepted: Observation[] = [];
    const checkpoint = vi.fn();
    const watch = client.watch({...options, mode: 'push'}, item => { accepted.push(item); }, checkpoint);
    await flush();
    transport.notify(requests[0]!, 'active', {cursor: 'a', heartbeatMs: 500});
    await watch.ready;
    await flush();
    for (const cursor of ['b', 'c', 'd', 'e']) {
      transport.notify(requests[0]!, 'heartbeat', {cursor});
      await flush();
    }
    expect(watch.cursor).toBe('e');
    // Still connected just inside the watchdog window (2 x 500 ms).
    await vi.advanceTimersByTimeAsync(900);
    await flush();
    expect(requests.length).toBe(1);
    // Past the window with no heartbeat: the stream is dead, the client
    // reconnects from the last cursor.
    await vi.advanceTimersByTimeAsync(400);
    await flush();
    expect(requests.length).toBe(2);
    expect((requests[1]!.params as {cursor?: unknown}).cursor).toBe('e');
    await watch.stop();
  });
});
