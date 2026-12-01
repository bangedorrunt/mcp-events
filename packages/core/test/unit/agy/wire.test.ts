import {afterEach, describe, expect, it, vi} from 'vitest';
import {
  clientInfo,
  completeResult,
  createHttpTransport,
  encodeHeaderValue,
  EVENTS_EXTENSION,
  EventMethod,
  EventProtocolErrorCode,
  EventsClientError,
  EventsClientErrorCode as ErrorCode,
  EventsWire,
  PROTOCOL_VERSION,
  SUBSCRIPTION_ID,
} from '../../../src/index.js';
import {TestTransport} from './transport.js';

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
  await Promise.all(cleanups.splice(0).map(close => close()));
  vi.restoreAllMocks();
});

describe('EventsWire protocol, reconnect, and stream validation', () => {
  it('uses static pi-mcp-events identity, pi-events: stream prefix, and rejects servers without MCP Events capability', async () => {
    const unsupported = new TestTransport();
    unsupported.supportsEvents = false;
    const unsupportedWire = new EventsWire(unsupported);
    cleanups.push(() => unsupportedWire.close());
    await expect(unsupportedWire.connect()).rejects.toThrow('Server does not advertise MCP Events');

    const transport = new TestTransport();
    const wire = new EventsWire(transport);
    cleanups.push(() => wire.close());
    await wire.connect();

    const discover = transport.messages.find(({message}) => 'method' in message && message.method === 'server/discover')!.message;
    expect(discover).toMatchObject({params: {_meta: {'io.modelcontextprotocol/clientInfo': clientInfo}}});
    expect(clientInfo).toEqual({name: 'pi-mcp-events', version: '0.0.0-dev'});

    transport.handle = request => { transport.notify(request, 'active', {cursor: null, truncated: false}); };
    const stream = wire.stream(EventMethod.Stream, {name: 'example.changed'}, new AbortController().signal, () => {});
    await vi.waitFor(() => expect(transport.messages.some(({message}) => 'method' in message && message.method === EventMethod.Stream)).toBe(true));
    const request = transport.messages.find(({message}) => 'method' in message && message.method === EventMethod.Stream)!.message;
    expect('id' in request && request.id).toMatch(/^pi-events:/);
    expect(request).toMatchObject({
      params: {
        _meta: {
          'io.modelcontextprotocol/protocolVersion': PROTOCOL_VERSION,
          'io.modelcontextprotocol/clientInfo': clientInfo,
          'io.modelcontextprotocol/clientCapabilities': {extensions: {[EVENTS_EXTENSION]: {}}},
        },
      },
    });
    transport.respond(request as Parameters<TestTransport['respond']>[0], {});
    await stream;
  });

  it('aborts waiting request immediately during a stalled shared reconnect', async () => {
    const first = new TestTransport();
    const second = new TestTransport();
    const wire = new EventsWire(() => first.messages.length ? second : first);
    cleanups.push(() => wire.close());
    await wire.connect();
    await first.close();

    const gate = Promise.withResolvers<void>();
    const connect = vi.spyOn(wire.client, 'connect').mockReturnValue(gate.promise);
    const reconnecting = wire.connect().catch(() => {});
    const controller = new AbortController();
    const reason = new EventsClientError(ErrorCode.Stopped, 'stop this request');
    const request = wire.request(EventMethod.Poll, {name: 'example.changed'}, completeResult, {signal: controller.signal});
    const outcome = request.then(
      value => ({status: 'resolved' as const, value}),
      error => ({status: 'rejected' as const, error}),
    );
    let settled = false;
    void outcome.then(() => { settled = true; });
    try {
      await vi.waitFor(() => expect(connect).toHaveBeenCalledOnce());
      controller.abort(reason);
      await vi.waitFor(() => expect(settled).toBe(true), {timeout: 200});
      expect(await outcome).toEqual({status: 'rejected', error: reason});
      expect(second.messages.some(({message}) => 'method' in message && message.method === EventMethod.Poll)).toBe(false);
    } finally {
      gate.resolve();
      await reconnecting;
    }
  });

  it.each(['error', 'params', 'null-result', 'missing-result-type', 'unsupported-result-type'])(
    'maps malformed correlated stream %s data to InvalidResponse',
    async kind => {
      const transport = new TestTransport();
      const wire = new EventsWire(transport);
      cleanups.push(() => wire.close());
      await wire.connect();
      transport.handle = request => {
        if (kind === 'error') {
          transport.onmessage?.({jsonrpc: '2.0', id: request.id, error: {code: 'invalid', message: 42}} as never);
        } else if (kind === 'params') {
          const params = Object.assign([], {_meta: {[SUBSCRIPTION_ID]: request.id}});
          transport.onmessage?.({jsonrpc: '2.0', method: 'notifications/events/heartbeat', params} as never);
        } else {
          const result = kind === 'null-result' ? null
            : kind === 'missing-result-type' ? {}
              : {resultType: 'input_required'};
          transport.onmessage?.({jsonrpc: '2.0', id: request.id, result} as never);
        }
      };
      const failure = await wire.stream(EventMethod.Stream, {name: 'example.changed'}, new AbortController().signal, () => {}).catch(error => error);
      expect(failure).toBeInstanceOf(Error);
      if (failure instanceof EventsClientError) {
        expect(failure).toMatchObject({code: ErrorCode.InvalidResponse, cause: expect.any(Error)});
      }
    },
  );

  it('recovers once on HTTP HeaderMismatch (-32020) by refreshing headers and retrying', async () => {
    const transport = new TestTransport();
    transport.hasPerRequestStream = true;
    const wire = new EventsWire(transport);
    cleanups.push(() => wire.close());
    await wire.connect();

    let headerValue = 'stale';
    let refreshes = 0;
    wire.setEventHeaders(
      () => ({'Mcp-Param-Station': encodeHeaderValue(headerValue)}),
      async () => { refreshes++; headerValue = 'fresh'; },
    );

    let polls = 0;
    transport.handle = (request, options) => {
      if (request.method === EventMethod.Poll) {
        polls++;
        if (new Headers(options?.headers).get('Mcp-Param-Station') !== 'fresh') {
          transport.fail(request, EventProtocolErrorCode.HeaderMismatch);
          return;
        }
        transport.respond(request, {});
      }
    };

    await wire.request(EventMethod.Poll, {name: 'weather.alert', arguments: {station: 'harbor'}}, completeResult);
    expect(refreshes).toBe(1);
    expect(polls).toBe(2);
    const pollMsgs = transport.messages.filter(({message}) => 'method' in message && message.method === EventMethod.Poll);
    expect(new Headers(pollMsgs[0]?.options?.headers).get('Mcp-Name')).toBe('weather.alert');
    expect(new Headers(pollMsgs[1]?.options?.headers).get('Mcp-Param-Station')).toBe('fresh');
  });

  it('sets Mcp-Name with base64 sentinel and Mcp-Param-* headers on createHttpTransport requests', async () => {
    const captured: Array<{headers: Headers; method: string}> = [];
    const transport = createHttpTransport(new URL('http://127.0.0.1:9999/mcp'), {
      fetch: async (_input, init) => {
        const body = typeof init?.body === 'string' ? JSON.parse(init.body) as {id: unknown; method: string} : undefined;
        if (body) captured.push({headers: new Headers(init?.headers), method: body.method});
        if (body?.method === 'server/discover') {
          return new Response(JSON.stringify({
            jsonrpc: '2.0',
            id: body.id,
            result: {
              resultType: 'complete',
              supportedVersions: [PROTOCOL_VERSION],
              capabilities: {extensions: {[EVENTS_EXTENSION]: {}}},
            },
          }), {status: 200, headers: {'content-type': 'application/json'}});
        }
        return new Response(JSON.stringify({
          jsonrpc: '2.0',
          id: body?.id ?? 1,
          result: {resultType: 'complete'},
        }), {status: 200, headers: {'content-type': 'application/json'}});
      },
    });
    const wire = new EventsWire(transport);
    cleanups.push(() => wire.close());
    wire.setEventHeaders(() => ({'Mcp-Param-Region': encodeHeaderValue('café')}), async () => {});
    await wire.connect();
    await wire.request(EventMethod.Poll, {name: 'alerts café', arguments: {}}, completeResult);

    const poll = captured.find(item => item.method === EventMethod.Poll)!;
    expect(poll.headers.get('mcp-name')).toBe(encodeHeaderValue('alerts café'));
    expect(poll.headers.get('mcp-param-region')).toBe(encodeHeaderValue('café'));
  });
});
