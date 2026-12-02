import type {JSONRPCRequest} from '@modelcontextprotocol/client';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {EventsClient, type ClientOptions, type Observation} from '../../src/client.ts';
import {EventsWire} from '../../src/wire.ts';
import {TestTransport} from './opencode/transport.ts';

const DAY_MS = 24 * 60 * 60_000;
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

describe('bounded restart replay', () => {
  it('a resume with a saved cursor sends the default maxAgeMs', async () => {
    const {client, requests} = await setup('poll');
    const accepted: Observation[] = [];
    const watch = client.watch({...options, mode: 'poll'}, item => { accepted.push(item); });
    await flush();
    expect(requests[0]?.params).toMatchObject({cursor: 'saved', maxAgeMs: DAY_MS});
    expect(watch.options.maxAgeMs).toBe(DAY_MS);
    await watch.stop();
  });

  it('an explicit maxAgeMs wins over the resume default', async () => {
    const {client, requests} = await setup('poll');
    const watch = client.watch({...options, mode: 'poll', maxAgeMs: 500}, () => {});
    await flush();
    expect(requests[0]?.params).toMatchObject({cursor: 'saved', maxAgeMs: 500});
    expect(watch.options.maxAgeMs).toBe(500);
    await watch.stop();
  });

  it('a custom resumeMaxAgeMs setting is honored', async () => {
    const {client, requests} = await setup('poll', {resumeMaxAgeMs: 3_600_000});
    const watch = client.watch({...options, mode: 'poll'}, () => {});
    await flush();
    expect(requests[0]?.params).toMatchObject({cursor: 'saved', maxAgeMs: 3_600_000});
    await watch.stop();
  });

  it('a fresh watch sends no maxAgeMs', async () => {
    const {client, requests} = await setup('poll');
    const watch = client.watch({name: descriptor.name, arguments: {}, mode: 'poll'}, () => {});
    await flush();
    expect(requests[0]?.params).not.toHaveProperty('maxAgeMs');
    expect(watch.options.maxAgeMs).toBeUndefined();
    await watch.stop();
  });

  it('a truncated poll replay yields one gap', async () => {
    const {client, transport, requests} = await setup('poll');
    transport.handle = request => {
      if (request.method === 'events/list') transport.respond(request, {events: [{...descriptor, delivery: ['poll']}]});
      else {
        requests.push(request);
        transport.respond(request, {
          events: [event('a')], cursor: 'gap', truncated: true, hasMore: false, nextPollMs: 60_000,
        });
      }
    };
    const accepted: Observation[] = [];
    const watch = client.watch({...options, mode: 'poll'}, item => { accepted.push(item); });
    await watch.ready;
    expect(requests[0]?.params).toMatchObject({maxAgeMs: DAY_MS});
    expect(accepted.filter(item => item.type === 'gap')).toEqual([{type: 'gap', cursor: 'gap'}]);
    await watch.stop();
  });

  it('a truncated push replay yields one gap', async () => {
    const {client, transport, requests} = await setup('push');
    const accepted: Observation[] = [];
    const watch = client.watch({...options, mode: 'push'}, item => { accepted.push(item); });
    await flush();
    expect(requests[0]?.params).toMatchObject({maxAgeMs: DAY_MS});
    transport.notify(requests[0]!, 'active', {cursor: 'gap', truncated: true});
    transport.notify(requests[0]!, 'event', event('a'));
    await watch.ready;
    await flush();
    expect(accepted.filter(item => item.type === 'gap')).toEqual([{type: 'gap', cursor: 'gap'}]);
    await watch.stop();
  });

  it('a bounded resume completes where an unbounded replay throws', async () => {
    const big = Array.from({length: 3000}, (_, i) => event(`e${i}`));
    const serve = (transport: TestTransport, requests: JSONRPCRequest[]) => {
      transport.handle = request => {
        if (request.method === 'events/list') transport.respond(request, {events: [{...descriptor, delivery: ['poll']}]});
        else {
          requests.push(request);
          const params = request.params as {maxAgeMs?: number};
          if (params.maxAgeMs === undefined) transport.respond(request, {events: big, cursor: 'end', truncated: false, hasMore: false, nextPollMs: 60_000});
          else transport.respond(request, {events: [event('fresh')], cursor: 'fresh', truncated: true, hasMore: false, nextPollMs: 60_000});
        }
      };
    };
    // Resume: bounded by default, server truncates, one gap, no throw.
    {
      const {client, transport, requests} = await setup('poll');
      serve(transport, requests);
      const accepted: Observation[] = [];
      const watch = client.watch({...options, mode: 'poll'}, item => { accepted.push(item); });
      await watch.ready;
      expect(accepted.filter(item => item.type === 'gap')).toEqual([{type: 'gap', cursor: 'fresh'}]);
      expect(accepted.filter(item => item.type === 'event')).toHaveLength(1);
      await watch.stop();
    }
    // Fresh: unbounded, the backlog dump exceeds the client caps and fails fast.
    {
      const {client, transport, requests} = await setup('poll');
      serve(transport, requests);
      const watch = client.watch({name: descriptor.name, arguments: {}, mode: 'poll'}, () => {});
      await expect(watch.ready).rejects.toThrow();
      await watch.closed.catch(() => {});
    }
  });
});
