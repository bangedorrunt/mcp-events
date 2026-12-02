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

});
