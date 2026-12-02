import type {JSONRPCRequest} from '@modelcontextprotocol/client';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {
  EventsClient,
  EventsClientErrorCode as ErrorCode,
  EventMethod,
  EventProtocolErrorCode,
  EventsWire,
  SUBSCRIPTION_ID,
  type ClientOptions,
  type Observation,
} from '../../../src/index.js';
import {TestTransport} from './transport.js';

const baseDescriptor = {
  name: 'example.changed',
  delivery: ['poll', 'push'] as const,
  inputSchema: true,
  payloadSchema: {type: 'object', properties: {value: {type: 'number'}}, required: ['value']},
};
const makeEvent = (eventId: string, cursor: string | null = eventId, data: Record<string, unknown> = {value: 1}) => ({
  eventId,
  cursor,
  name: baseDescriptor.name,
  timestamp: '2026-10-29T12:00:00Z',
  data,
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

async function setup(mode: 'poll' | 'push', settings: ClientOptions = {}, listChanged = false) {
  const transport = new TestTransport();
  transport.listChanged = listChanged;
  const client = new EventsClient(new EventsWire(transport), {
    retryMs: 10,
    pollFloorMs: 10,
    heartbeatMs: 100,
    maxRetries: 2,
    ...settings,
  });
  cleanups.push(() => client.close());
  const requests: JSONRPCRequest[] = [];
  let catalog = [{...baseDescriptor, delivery: [mode]}];
  transport.handle = request => {
    if (request.method === EventMethod.List) transport.respond(request, {events: catalog});
    else requests.push(request);
  };
  await client.connect();
  return {
    client,
    transport,
    requests,
    setCatalog: (next: typeof catalog) => { catalog = next; },
  };
}

describe('EventsClient catalog pagination, isolation, and live updates', () => {
  it('paginates events/list, isolates invalid schemas into catalogIssues, and listens to list_changed', async () => {
    const transport = new TestTransport();
    transport.hasPerRequestStream = true;
    transport.listChanged = true;
    const client = new EventsClient(new EventsWire(transport), {retryMs: 10, catalogAckTimeoutMs: 500});
    cleanups.push(() => client.close());

    let revision = 1;
    let listenReq: JSONRPCRequest | undefined;
    transport.handle = request => {
      if (request.method === EventMethod.List) {
        const cursor = (request.params as {cursor?: string} | undefined)?.cursor;
        if (!cursor) {
          transport.respond(request, {
            events: [
              {name: 'good.one', delivery: ['poll'], inputSchema: true, payloadSchema: true},
              {name: 'bad.schema', delivery: ['poll'], inputSchema: {$async: true}, payloadSchema: true},
              {name: 'bad.header', delivery: ['poll'], inputSchema: {type: 'object', 'x-mcp-header': 'Root'}, payloadSchema: true},
            ],
            nextCursor: 'page-2',
          });
        } else {
          transport.respond(request, {
            events: [{name: revision === 1 ? 'good.two' : 'good.three', delivery: ['push'], inputSchema: true, payloadSchema: true}],
          });
        }
      } else if (request.method === 'subscriptions/listen') {
        listenReq = request;
        transport.onmessage?.({
          jsonrpc: '2.0',
          method: 'notifications/subscriptions/acknowledged',
          params: {notifications: {eventsListChanged: true}, _meta: {[SUBSCRIPTION_ID]: request.id}},
        });
      }
    };

    await client.connect();
    await client.catalogUpdates!.ready;

    // bad.header is excluded from list(), bad.schema stays visible in list() but is recorded in catalogIssues.
    expect(client.list().map(d => d.name)).toEqual(['good.one', 'bad.schema', 'good.two']);
    expect(client.catalogIssues.map(i => i.name)).toEqual(['bad.schema', 'bad.header']);

    revision = 2;
    transport.notify(listenReq!, 'list_changed', {});
    await vi.waitFor(() => expect(client.list().map(d => d.name)).toContain('good.three'));
  });

  it('refreshes stale catalog once when payload mismatches an additive schema change', async () => {
    const {client, transport, requests, setCatalog} = await setup('poll');
    const accepted: Observation[] = [];
    const watch = client.watch({name: baseDescriptor.name, arguments: {}, mode: 'poll', cursor: 'c0'}, item => { accepted.push(item); });
    await flush();

    // Update server catalog to accept string value before delivering the new payload.
    setCatalog([{
      ...baseDescriptor,
      delivery: ['poll'],
      payloadSchema: {type: 'object', properties: {value: {type: 'string'}}, required: ['value']} as never,
    }]);
    transport.respond(requests[0]!, {
      events: [makeEvent('e1', 'c1', {value: 'updated'})],
      cursor: 'c1',
      truncated: false,
      hasMore: false,
      nextPollMs: 60_000,
    });
    await watch.ready;
    expect(accepted).toEqual([{type: 'event', event: makeEvent('e1', 'c1', {value: 'updated'})}]);
    await watch.stop();
  });
});

describe('EventsClient poll mode hardening', () => {
  it('delivers gaps before events, advances checkpoint after acceptance, and detects stalled polls', async () => {
    const {client, transport, requests} = await setup('poll', {maxRetries: 1});
    const order: string[] = [];
    const watch = client.watch(
      {name: baseDescriptor.name, arguments: {}, mode: 'poll', cursor: 'saved'},
      item => { order.push(item.type === 'event' ? `event:${item.event.eventId}` : item.type); },
      cursor => { order.push(`checkpoint:${cursor}`); },
    );
    await flush();
    transport.respond(requests[0]!, {
      events: [makeEvent('e1', 'c1')],
      cursor: 'c1',
      truncated: true,
      hasMore: true,
      nextPollMs: 1000,
    });
    await watch.ready;
    expect(order).toEqual(['gap', 'event:e1', 'checkpoint:c1']);

    // Next two polls stall (hasMore: true, same cursor, duplicate event) -> exhausts retries.
    await vi.waitFor(() => expect(requests).toHaveLength(2));
    transport.respond(requests[1]!, {events: [makeEvent('e1', 'c1')], cursor: 'c1', truncated: false, hasMore: true, nextPollMs: 0});
    await vi.advanceTimersByTimeAsync(20);
    await vi.waitFor(() => expect(requests).toHaveLength(3));
    transport.respond(requests[2]!, {events: [makeEvent('e1', 'c1')], cursor: 'c1', truncated: false, hasMore: true, nextPollMs: 0});

    await expect(watch.closed).rejects.toMatchObject({code: ErrorCode.RetryExhausted});
  });

  it('backs off on ResourceExhausted in poll mode and recovers', async () => {
    const {client, transport, requests} = await setup('poll', {maxRetries: 2});
    const accepted: Observation[] = [];
    const watch = client.watch({name: baseDescriptor.name, arguments: {}, mode: 'poll', cursor: 'c0'}, item => { accepted.push(item); });
    await flush();
    transport.fail(requests[0]!, EventProtocolErrorCode.ResourceExhausted);
    await vi.advanceTimersByTimeAsync(20);
    await vi.waitFor(() => expect(requests).toHaveLength(2));
    transport.respond(requests[1]!, {events: [makeEvent('e2', 'c2')], cursor: 'c2', truncated: false, hasMore: false, nextPollMs: 60_000});
    await watch.ready;
    expect(accepted.some(obs => obs.type === 'status' && obs.status === 'retrying')).toBe(true);
    expect(accepted.some(obs => obs.type === 'event' && obs.event.eventId === 'e2')).toBe(true);
    await watch.stop();
  });
});

describe('EventsClient push stream mode liveness and recovery', () => {
  it('enforces 2x granted heartbeatMs liveness and resets retry budget after healthy progress', async () => {
    // Requested 5 s keeps the pre-active fuse (2x requested) far outside the
    // test's control loop; the granted 40 ms governs once active arrives.
    const {client, transport, requests} = await setup('push', {heartbeatMs: 5_000, retryMs: 10, maxRetries: 1});
    const accepted: Observation[] = [];
    const checkpoints: Array<string | null> = [];
    const watch = client.watch(
      {name: baseDescriptor.name, arguments: {}, mode: 'push', cursor: 'c0'},
      item => { accepted.push(item); },
      cursor => { checkpoints.push(cursor); },
    );
    await flush();

    // Server grants heartbeatMs: 40 -> liveness timeout is 2 * 40 = 80ms.
    transport.notify(requests[0]!, 'active', {cursor: 'c1', truncated: false, heartbeatMs: 40});
    await watch.ready;
    transport.notify(requests[0]!, 'event', makeEvent('e1', 'c2'));
    await flush();
    await vi.advanceTimersByTimeAsync(70);
    // Heartbeat inside the window marks the stream healthy.
    transport.notify(requests[0]!, 'heartbeat', {cursor: 'c3'});
    await flush();
    expect(checkpoints).toEqual(['c1', 'c2', 'c3']);

    // Let 2x granted heartbeat (80ms) expire -> stream reconnects with fresh retry budget.
    await vi.advanceTimersByTimeAsync(150);
    await vi.waitFor(() => expect(requests).toHaveLength(2));
    await flush();
    transport.notify(requests[1]!, 'active', {cursor: 'c3', truncated: false, heartbeatMs: 40});
    await flush();
    transport.notify(requests[1]!, 'event', makeEvent('e2', 'c4'));
    await flush();
    expect(watch.cursor).toBe('c4');
    expect(accepted.filter(obs => obs.type === 'event').map(obs => obs.event.eventId)).toEqual(['e1', 'e2']);
    await watch.stop();
  });

  it('surfaces source-error and terminates on notifications/events/terminated', async () => {
    const {client, transport, requests} = await setup('push');
    const accepted: Observation[] = [];
    const watch = client.watch({name: baseDescriptor.name, arguments: {}, mode: 'push'}, item => { accepted.push(item); });
    await flush();
    transport.notify(requests[0]!, 'active', {cursor: 'c1', truncated: false});
    await watch.ready;
    transport.notify(requests[0]!, 'error', {error: {code: -32603, message: 'transient source error'}});
    await vi.waitFor(() => expect(accepted.some(obs => obs.type === 'status' && obs.status === 'source-error')).toBe(true));
    transport.notify(requests[0]!, 'terminated', {error: {code: EventProtocolErrorCode.Forbidden, message: 'revoked'}});
    await expect(watch.closed).rejects.toMatchObject({code: ErrorCode.SubscriptionTerminated});
  });
});
