import {afterEach, describe, expect, it, vi} from 'vitest';
import {EventsClientError, EventsClientErrorCode as ErrorCode} from '../../../src/errors.ts';
import {completeResult, EVENTS_EXTENSION, EventProtocolError, SUBSCRIPTION_ID, clientInfo} from '../../../src/protocol.ts';
import {retryable} from '../../../src/retry.ts';
import {streamEvents} from '../../../src/stream.ts';
import {EventsWire} from '../../../src/wire.ts';
import {TestTransport} from './transport.ts';

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
  await Promise.all(cleanups.splice(0).map(close => close()));
  vi.restoreAllMocks();
});

describe('MCP wire adapter', () => {
  it('uses the pi-mcp-events client identity and stream ID prefix', async () => {
    const transport = new TestTransport();
    const wire = new EventsWire(transport);
    cleanups.push(() => wire.close());
    await wire.connect();
    const discover = transport.messages.find(({message}) => 'method' in message && message.method === 'server/discover')!.message;
    expect(discover).toMatchObject({params: {_meta: {'io.modelcontextprotocol/clientInfo': clientInfo}}});
    expect(clientInfo).toEqual({name: 'pi-mcp-events', version: '0.0.0-dev'});

    transport.handle = request => { transport.notify(request, 'active', {cursor: null, truncated: false}); };
    const stream = wire.stream('events/stream', {name: 'example.changed'}, new AbortController().signal, () => {});
    await vi.waitFor(() => expect(transport.messages.some(({message}) => 'method' in message && message.method === 'events/stream')).toBe(true));
    const request = transport.messages.find(({message}) => 'method' in message && message.method === 'events/stream')!.message;
    expect('id' in request && request.id).toMatch(/^pi-events:/);
    expect(request).toMatchObject({params: {_meta: {
      'io.modelcontextprotocol/clientInfo': clientInfo,
      'io.modelcontextprotocol/clientCapabilities': {extensions: {[EVENTS_EXTENSION]: {}}},
    }}});
    transport.respond(request as Parameters<TestTransport['respond']>[0], {});
    await stream;
  });

  it.each(['abort', 'disconnect', 'close'] as const)('settles a %s stream while a notification callback is blocked', async kind => {
    const transport = new TestTransport();
    const wire = new EventsWire(transport);
    cleanups.push(() => wire.close());
    await wire.connect();
    transport.handle = request => { transport.notify(request, 'test', {}); };

    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const controller = new AbortController();
    const reason = new Error(kind === 'abort' ? 'stop this stream' : kind === 'disconnect' ? 'MCP connection closed' : 'MCP Events client closed');
    const unhandled: unknown[] = [];
    const onUnhandled = (error: unknown) => { unhandled.push(error); };
    process.on('unhandledRejection', onUnhandled);
    const outcome = wire.stream('events/stream', {name: 'example.changed'}, controller.signal, async () => {
      entered.resolve();
      await release.promise;
      throw new Error('late callback failure');
    }).then(
      value => ({status: 'resolved' as const, value}),
      error => ({status: 'rejected' as const, error}),
    );
    let settled = false;
    void outcome.then(() => { settled = true; });
    try {
      await entered.promise;
      if (kind === 'abort') controller.abort(reason);
      else if (kind === 'disconnect') void transport.close();
      else void wire.close();
      await vi.waitFor(() => expect(settled).toBe(true), {timeout: 200});
      expect(await outcome).toEqual({status: 'rejected', error: kind === 'abort' ? reason : expect.objectContaining({message: reason.message})});
    } finally {
      release.resolve();
      await new Promise<void>(resolve => setImmediate(resolve));
      process.off('unhandledRejection', onUnhandled);
      await outcome.catch(() => {});
    }
    expect(unhandled).toEqual([]);
  });

  it('drains notifications in order before normal completion', async () => {
    const transport = new TestTransport();
    const wire = new EventsWire(transport);
    cleanups.push(() => wire.close());
    await wire.connect();
    transport.handle = request => {
      transport.notify(request, 'first', {order: 1});
      transport.notify(request, 'second', {order: 2});
      transport.respond(request, {});
    };

    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const calls: string[] = [];
    const stream = wire.stream('events/stream', {name: 'example.changed'}, new AbortController().signal, async (_kind, params) => {
      const order = String(params.order);
      calls.push(`start:${order}`);
      if (order === '1') {
        entered.resolve();
        await release.promise;
      }
      calls.push(`end:${order}`);
    });
    let settled = false;
    void stream.then(() => { settled = true; }, () => { settled = true; });
    try {
      await entered.promise;
      await new Promise<void>(resolve => setImmediate(resolve));
      expect(settled).toBe(false);
      expect(calls).toEqual(['start:1']);
    } finally {
      release.resolve();
      await stream.catch(() => {});
    }
    await stream;
    expect(calls).toEqual(['start:1', 'end:1', 'start:2', 'end:2']);
  });

  it('lets a request abort win while a shared reconnect is stalled', async () => {
    const first = new TestTransport();
    const second = new TestTransport();
    const wire = new EventsWire(() => first.messages.length ? second : first);
    cleanups.push(() => wire.close());
    await wire.connect();
    await first.close();

    const gate = Promise.withResolvers<void>();
    const connect = vi.spyOn(wire.client, 'connect').mockReturnValue(gate.promise);
    const reconnecting = wire.connect();
    const reconnectingFailure = reconnecting.catch(() => {});
    const controller = new AbortController();
    const reason = new EventsClientError(ErrorCode.Stopped, 'stop this request');
    const request = wire.request('events/poll', {name: 'example.changed'}, completeResult, {signal: controller.signal});
    const outcome = request.then(
      value => ({status: 'resolved' as const, value}),
      error => ({status: 'rejected' as const, error}),
    );
    let settled = false;
    void outcome.then(() => { settled = true; });
    try {
      await vi.waitFor(() => expect(connect).toHaveBeenCalledOnce());
      controller.abort(reason);
      await vi.waitFor(() => expect(settled).toBe(true), {timeout: 100});
      expect(await outcome).toEqual({status: 'rejected', error: reason});
      expect(second.messages.some(({message}) => 'method' in message && message.method === 'events/poll')).toBe(false);
    } finally {
      gate.resolve();
      await reconnectingFailure;
    }
  });

  it.each(['error', 'params', 'null-result', 'missing-result-type', 'unsupported-result-type'])('maps malformed correlated stream %s data to InvalidResponse', async kind => {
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
    const failure = await wire.stream('events/stream', {name: 'example.changed'}, new AbortController().signal, () => {}).catch(error => error);
    expect(failure).toBeInstanceOf(EventsClientError);
    expect(failure).toMatchObject({code: ErrorCode.InvalidResponse, cause: expect.any(Error)});
  });

  it('aborts a hung connect and clears the shared attempt for the next transport', async () => {
    const hung = new TestTransport();
    hung.start = () => new Promise<void>(() => {});
    const working = new TestTransport();
    const transports = [hung, working];
    const wire = new EventsWire(() => transports.shift()!);
    cleanups.push(() => wire.close());
    const controller = new AbortController();
    const pending = wire.connect(controller.signal).catch(error => error);
    controller.abort(new Error('stop this connect'));
    const failure = await pending;
    expect(failure).toBeInstanceOf(Error);
    await wire.connect();
    expect(transports).toHaveLength(0);
  });

  it('rejects a stream that ends mid-stream with a retryable disconnect', async () => {
    const transport = new TestTransport();
    const wire = new EventsWire(transport);
    cleanups.push(() => wire.close());
    await wire.connect();
    transport.handle = (request, options) => {
      transport.notify(request, 'active', {cursor: null, truncated: false});
      options?.onRequestStreamEnd?.();
    };
    const failure = await wire.stream('events/stream', {name: 'example.changed'}, new AbortController().signal, () => {}).catch(error => error);
    expect(failure).toBeInstanceOf(EventsClientError);
    expect(failure).toMatchObject({code: ErrorCode.RequestFailed, retryable: true});
    expect(retryable(failure)).toBe(true);
    expect(failure.message).toBe('Event stream disconnected');
  });

  it('keeps a transport send rejection retryable with its cause', async () => {
    const transport = new TestTransport();
    const wire = new EventsWire(transport);
    cleanups.push(() => wire.close());
    await wire.connect();
    const cause = Object.assign(new Error('connect ECONNREFUSED 127.0.0.1:18080'), {code: 'ECONNREFUSED'});
    transport.handle = () => { throw cause; };
    const failure = await wire.stream('events/stream', {name: 'example.changed'}, new AbortController().signal, () => {}).catch(error => error);
    expect(failure).toBeInstanceOf(EventsClientError);
    expect(failure).toMatchObject({code: ErrorCode.RequestFailed, retryable: true, cause});
    expect(retryable(failure)).toBe(true);
  });

  it('names the cause when a stream handler throws a plain error', async () => {
    const transport = new TestTransport();
    const wire = new EventsWire(transport);
    cleanups.push(() => wire.close());
    await wire.connect();
    transport.handle = request => { transport.notify(request, 'test', {}); };
    const failure = await wire
      .stream('events/stream', {name: 'example.changed'}, new AbortController().signal, async () => {
        throw new Error('render boom');
      })
      .catch(error => error);
    expect(failure).toBeInstanceOf(EventsClientError);
    expect(failure.message).toBe('Invalid event stream message: render boom');
  });

  it('rethrows a retryable source error so the watch can reconnect', async () => {
    const transport = new TestTransport();
    const wire = new EventsWire(transport);
    cleanups.push(() => wire.close());
    await wire.connect();
    let attempts = 0;
    transport.handle = request => {
      attempts += 1;
      transport.notify(request, 'active', {cursor: null, truncated: false});
      if (attempts === 1) {
        transport.notify(request, 'error', {error: {code: -32603, message: 'store_unavailable'}});
      } else {
        transport.notify(request, 'event', {
          eventId: 'e1', name: 'example.changed', timestamp: '2026-01-01T00:00:00.000Z', data: {}, cursor: 'c1',
        });
        transport.respond(request, {});
      }
    };
    const delivered: string[] = [];
    const open = () => streamEvents(wire, {name: 'example.changed'}, new AbortController().signal, 1000, {
      active: async () => {},
      event: async event => { delivered.push(event.eventId); },
      heartbeat: async () => {},
      sourceError: async error => { throw error; },
    });
    const first = await open().catch(error => error);
    expect(first).toBeInstanceOf(EventProtocolError);
    expect(first).toMatchObject({code: -32603});
    expect(retryable(first)).toBe(true);
    await open().catch(() => {});
    expect(delivered).toEqual(['e1']);
  });

  it('treats a backlog overflow as a retryable disconnect', async () => {
    const transport = new TestTransport();
    const wire = new EventsWire(transport);
    cleanups.push(() => wire.close());
    await wire.connect();
    const gate = Promise.withResolvers<void>();
    transport.handle = request => {
      transport.notify(request, 'active', {cursor: null, truncated: false});
      for (let i = 1; i <= 120; i += 1) {
        transport.notify(request, 'event', {
          eventId: `e${i}`, name: 'example.changed', timestamp: '2026-01-01T00:00:00.000Z', data: {}, cursor: `c${i}`,
        });
      }
    };
    const failure = await wire
      .stream('events/stream', {name: 'example.changed'}, new AbortController().signal, async () => { await gate.promise; })
      .catch(error => error);
    expect(failure).toBeInstanceOf(EventsClientError);
    expect(failure).toMatchObject({code: ErrorCode.LimitExceeded, retryable: true});
    expect(retryable(failure)).toBe(true);
    gate.resolve();
  });

  it('keeps a non-retryable source error terminal', async () => {
    const transport = new TestTransport();
    const wire = new EventsWire(transport);
    cleanups.push(() => wire.close());
    await wire.connect();
    transport.handle = request => {
      transport.notify(request, 'active', {cursor: null, truncated: false});
      transport.notify(request, 'error', {error: {code: -32602, message: 'invalid params'}});
    };
    const failure = await streamEvents(wire, {name: 'example.changed'}, new AbortController().signal, 1000, {
      active: async () => {},
      event: async () => {},
      heartbeat: async () => {},
      sourceError: async error => { throw error; },
    }).catch(error => error);
    expect(failure).toBeInstanceOf(EventProtocolError);
    expect(failure).toMatchObject({code: -32602});
    expect(retryable(failure)).toBe(false);
  });
});
