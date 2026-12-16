import {describe, expect, it, vi} from 'vitest';
import {EventNotification, EventProtocolError, EventProtocolErrorCode} from '../../src/protocol.js';
import {EventsClientError, EventsClientErrorCode} from '../../src/errors.js';
import {TransportRunner, type RunnerDeps, type RunnerSpec} from '../../src/fold/transport.js';
import type {ClientMsg} from '../../src/fold/client-protocol.js';
import {EventsWire} from '../../src/wire.js';
import {TestTransport} from '../unit/opencode/transport.js';

const occurrence = (eventId: string, cursor: string) => ({
  eventId,
  name: 'example.changed',
  timestamp: '2026-01-01T00:00:00.000Z',
  data: {channel: 'a', value: 1},
  cursor,
});

function fakeWire(scripts: {
  poll?: Array<unknown | {throw: unknown}>;
  subscribe?: unknown;
  streams?: Array<Array<{method: string; value: unknown} | {hang: true} | {throw: unknown}>>;
}): {wire: EventsWire; requests: Array<{method: string; params: Record<string, unknown>}>; receivedFrames: unknown[][]} {
  const requests: Array<{method: string; params: Record<string, unknown>}> = [];
  const receivedFrames: unknown[][] = [];
  const poll = [...(scripts.poll ?? [])];
  const streams = [...(scripts.streams ?? [])];
  const wire = {
    usesHttpHeaders: false,
    request: async (method: string, params: Record<string, unknown>) => {
      requests.push({method, params});
      if (method === 'events/poll') {
        const next = poll.shift();
        if (next !== undefined && typeof next === 'object' && next !== null && 'throw' in next) {
          throw (next as {throw: unknown}).throw;
        }
        return next;
      }
      return scripts.subscribe;
    },
    stream: async (method: string, params: Record<string, unknown>, signal: AbortSignal, onMessage: (method: string, value: unknown) => Promise<void>) => {
      requests.push({method, params});
      const frames = streams.shift() ?? [{hang: true}];
      for (const frame of frames) {
        signal.throwIfAborted();
        if ('hang' in frame) {
          await new Promise<never>((_, reject) => {
            signal.addEventListener('abort', () => reject(signal.reason), {once: true});
          });
        } else if ('throw' in frame) {
          throw (frame as {throw: unknown}).throw;
        } else {
          receivedFrames.push([frame.method, frame.value]);
          await onMessage(frame.method, frame.value);
        }
      }
      // A scripted stream that ends cleanly emulates a server-side close.
      throw new Error('Event stream ended');
    },
  };
  return {wire: wire as unknown as EventsWire, requests, receivedFrames};
}

function fakeReceiver() {
  const accepted: Array<(body: Record<string, unknown>) => Promise<void>> = [];
  const registration = {
    url: 'https://example.test/hook',
    secret: 's3cret',
    routeId: 'route-1',
    bound: [] as string[],
    rotated: 0,
    drained: 0,
    closed: 0,
    bind(id: string) {
      this.bound.push(id);
    },
    rotateSecret() {
      this.rotated += 1;
    },
    async drain() {
      this.drained += 1;
    },
    async close() {
      this.closed += 1;
    },
  };
  return {
    registration,
    accepted,
    receiver: {
      start: async () => {},
      address: () => undefined,
      close: async () => {},
      register: (accept: (body: Record<string, unknown>) => Promise<void>) => {
        accepted.push(accept);
        return registration;
      },
    },
  };
}

function setup(
  spec: Partial<RunnerSpec> & {mode: 'poll' | 'push' | 'webhook'},
  wire: EventsWire,
  extra?: {receiver?: RunnerDeps['receiver']; validate?: RunnerDeps['validateEvent']; onRefresh?: () => void | Promise<void>},
) {
  const reported: ClientMsg[] = [];
  const refreshed: unknown[] = [];
  const validated: unknown[] = [];
  const full: RunnerSpec = {
    watchId: 'w1',
    cursor: null,
    maxEvents: 50,
    heartbeatMs: 1000,
    pollFloorMs: 5,
    maxPollBytes: 1024 * 1024,
    resumeMaxAgeMs: 0,
    push: true,
    name: 'example.changed',
    args: {channel: 'a'},
    ...spec,
  };
  const deps: RunnerDeps = {
    wire,
    receiver: extra?.receiver,
    refreshMs: 60_000,
    unsubscribeTimeoutMs: 50,
    refreshCatalog: async () => {
      refreshed.push(true);
      await extra?.onRefresh?.();
    },
    validateEvent: event => {
      validated.push(event);
      extra?.validate?.(event);
    },
    onListChanged: () => () => {},
  };
  const runner = new TransportRunner(full, deps, async msg => {
    reported.push(msg);
  });
  return {runner, reported, refreshed, validated};
}

const notFound = () => new EventProtocolError({code: EventProtocolErrorCode.NotFound, message: 'gone'});

describe('transport runner', () => {
  it('tells the server when its session cannot take a push', async () => {
    for (const push of [true, false]) {
      const {wire, requests} = fakeWire({streams: [[{method: EventNotification.Active, value: {cursor: null, truncated: false}}, {hang: true}]]});
      const {runner, reported} = setup({mode: 'push', cursor: null, push}, wire);
      void runner.openStream(null);
      await vi.waitFor(() => expect(reported.some(msg => msg.type === 'stream.active')).toBe(true));
      const opened = requests.find(request => request.method === 'events/stream');
      expect(opened?.params.push).toBe(push ? undefined : false);
      await runner.close();
    }
  });

  it('polls pages, reports events before the closing active, and chains while pages remain', async () => {
    const {wire} = fakeWire({
      poll: [
        {events: [occurrence('e1', 'c1')], cursor: 'c1', truncated: false, hasMore: true, nextPollMs: 0},
        {events: [occurrence('e2', 'c2')], cursor: 'c2', truncated: false, hasMore: false, nextPollMs: 0},
      ],
    });
    const {runner, reported} = setup({mode: 'poll', cursor: null}, wire);
    runner.start();
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'poll.page-requested')).toBe(true));
    await runner.fetchPage(null);
    await vi.waitFor(() => expect(reported.filter(msg => msg.type === 'stream.event')).toHaveLength(1));
    const kinds = reported.map(msg => msg.type);
    expect(kinds[0]).toBe('poll.page-requested');
    // Deliver-then-advance: the event precedes the page's closing active.
    const activeIdx = reported.findIndex(msg => msg.type === 'stream.active');
    const eventIdx = reported.findIndex(msg => msg.type === 'stream.event');
    expect(eventIdx).toBeGreaterThanOrEqual(0);
    expect(activeIdx).toBeGreaterThan(eventIdx);
    // hasMore chains the next page through the fold.
    await vi.waitFor(() => expect(reported.filter(msg => msg.type === 'poll.page-requested')).toHaveLength(2));
    await runner.fetchPage('c1');
    await vi.waitFor(() => expect(reported.filter(msg => msg.type === 'stream.event')).toHaveLength(2));
    await runner.close();
  });

  it('opens truncated pages with the gap signal before their events', async () => {
    const {wire} = fakeWire({
      poll: [{events: [occurrence('e1', 'c2')], cursor: 'c2', truncated: true, hasMore: false, nextPollMs: 0}],
    });
    const {runner, reported} = setup({mode: 'poll', cursor: 'c1'}, wire);
    runner.start();
    await vi.waitFor(() => expect(reported.filter(msg => msg.type === 'poll.page-requested')).toHaveLength(1));
    await runner.fetchPage('c1');
    await vi.waitFor(() => expect(reported.filter(msg => msg.type === 'stream.event')).toHaveLength(1));
    const kinds = reported.map(msg => msg.type);
    const firstActive = reported.find(msg => msg.type === 'stream.active') as {truncated?: boolean} | undefined;
    const eventIdx = reported.findIndex(msg => msg.type === 'stream.event');
    const lastActiveIdx = reported.map(msg => msg.type).lastIndexOf('stream.active');
    // Truncated gap first (the fold turns it into a gap delivery), then the
    // page's events, then the closing active that advances the cursor.
    expect(firstActive).toMatchObject({truncated: true});
    expect(eventIdx).toBeGreaterThan(reported.indexOf(firstActive as never));
    expect(lastActiveIdx).toBeGreaterThan(eventIdx);
    expect(reported[lastActiveIdx]).toMatchObject({truncated: false});
    await runner.close();
  });

  it('stops chaining after a complete catch-up page and resolves closed on stop', async () => {
    const {wire} = fakeWire({
      poll: [{events: [occurrence('e1', 'c1')], cursor: 'c1', truncated: false, hasMore: false, nextPollMs: 0}],
    });
    const {runner, reported} = setup({mode: 'poll', cursor: null, catchUp: {untilMs: 9_999_999_999_999, maxPages: 10}}, wire);
    runner.start();
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'poll.page-requested')).toBe(true));
    await runner.fetchPage(null);
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'stream.active' && (msg as {complete?: boolean}).complete === true)).toBe(true));
    const before = reported.length;
    await new Promise(resolve => setTimeout(resolve, 30));
    expect(reported.length).toBe(before);
    await runner.stop('catchup-complete', true);
    await expect(runner.closed).resolves.toEqual({replayComplete: true});
  });

  it('re-lists on not-found, then retries the page', async () => {
    const {wire, requests} = fakeWire({
      poll: [{throw: notFound()}, {events: [occurrence('e1', 'c1')], cursor: 'c1', truncated: false, hasMore: true, nextPollMs: 0}],
    });
    const {runner, reported, refreshed} = setup({mode: 'poll', cursor: 'c0'}, wire);
    const fetched = runner.fetchPage('c0');
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'catalog.stale')).toBe(true));
    await runner.relist();
    await fetched;
    expect(refreshed).toHaveLength(1);
    expect(reported.some(msg => msg.type === 'catalog.fresh')).toBe(true);
    expect(requests.filter(req => req.method === 'events/poll')).toHaveLength(2);
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'stream.event')).toBe(true));
    await runner.close();
  });

  it('reports push frames, then fails retryable on silence and reopens', async () => {
    const {wire} = fakeWire({
      streams: [
        [{hang: true}],
        [
          {method: EventNotification.Active, value: {cursor: 'c0', truncated: false}},
          {method: EventNotification.Event, value: occurrence('e1', 'c1')},
        ],
      ],
    });
    const {runner, reported} = setup({mode: 'push', cursor: null, heartbeatMs: 30}, wire);
    const first = runner.openStream(null);
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'failed' && (msg as {retryable: boolean}).retryable === true)).toBe(true), {timeout: 5000});
    await first;
    // Fold backoff elapses: reopen against the next scripted stream.
    await runner.openStream(null);
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'stream.event')).toBe(true));
    await runner.close();
  });

  it('retries a retryable JSON-RPC stream error and delivers the later events', async () => {
    const transport = new TestTransport();
    const wire = new EventsWire(transport);
    await wire.connect();
    let attempts = 0;
    transport.handle = request => {
      attempts += 1;
      transport.notify(request, 'active', {cursor: null, truncated: false});
      if (attempts === 1) {
        transport.fail(request, EventProtocolErrorCode.InternalError);
      } else {
        transport.notify(request, 'event', occurrence('e1', 'c1'));
      }
    };
    const {runner, reported} = setup({mode: 'push', cursor: null}, wire);
    await runner.openStream(null);
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'failed' && (msg as {retryable: boolean}).retryable === true)).toBe(true));
    const second = runner.openStream(null);
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'stream.event')).toBe(true));
    expect(attempts).toBe(2);
    await runner.close();
    await second;
    await wire.close();
  });

  it('reconnects through a transport outage and delivers the outage event once', async () => {
    const first = new TestTransport();
    const offline = new TestTransport();
    offline.start = async () => { throw Object.assign(new Error('connect ECONNREFUSED 127.0.0.1:18080'), {code: 'ECONNREFUSED'}); };
    const recovered = new TestTransport();
    const transports = [first, offline, recovered];
    const wire = new EventsWire(() => transports.shift()!);
    await wire.connect();
    first.handle = async (request, options) => {
      first.notify(request, 'active', {cursor: 'c1', truncated: false});
      await new Promise<void>(resolve => setImmediate(resolve));
      options?.onRequestStreamEnd?.();
    };
    recovered.handle = request => {
      recovered.notify(request, 'active', {cursor: 'c1', truncated: false});
      recovered.notify(request, 'event', occurrence('e1', 'c2'));
    };
    const {runner, reported} = setup({mode: 'push', cursor: null}, wire);
    await runner.openStream(null);
    expect(reported.filter(msg => msg.type === 'failed')).toEqual([expect.objectContaining({retryable: true})]);
    expect(runner.status).toBe('retrying');
    await first.close();
    await runner.openStream(null);
    expect(reported.filter(msg => msg.type === 'failed')).toHaveLength(2);
    expect(runner.status).toBe('retrying');
    const reconnecting = runner.openStream(null);
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'stream.event')).toBe(true));
    expect(reported.filter(msg => msg.type === 'stream.event')).toHaveLength(1);
    expect(runner.status).toBe('active');
    const streams = recovered.messages.filter(({message}) => 'method' in message && message.method === 'events/stream');
    expect(streams.at(-1)?.message).toMatchObject({params: {cursor: 'c1'}});
    await runner.close();
    await reconnecting;
    await wire.close();
  });

  it('retries a backlog overflow from the last checkpoint and delivers each event once', async () => {
    const first = new TestTransport();
    const recovered = new TestTransport();
    const transports = [first, recovered];
    const wire = new EventsWire(() => transports.shift()!);
    await wire.connect();
    first.handle = request => {
      first.notify(request, 'active', {cursor: 'c0', truncated: false});
      for (let i = 1; i <= 400; i += 1) first.notify(request, 'event', occurrence(`e${i}`, `c${i}`));
    };
    recovered.handle = async request => {
      const cursor = (request.params as {cursor?: string | null}).cursor ?? null;
      const from = cursor === null ? 1 : Number(cursor.slice(1)) + 1;
      recovered.notify(request, 'active', {cursor: cursor ?? 'c0', truncated: false});
      for (let i = from; i <= 101; i += 1) {
        recovered.notify(request, 'event', occurrence(`e${i}`, `c${i}`));
        await new Promise(resolve => setTimeout(resolve, 0));
      }
    };
    const {runner, reported} = setup({mode: 'push', cursor: 'c0'}, wire);
    await runner.openStream(null);
    expect(runner.status).toBe('retrying');
    expect(runner.position).toBe('c0');
    await first.close();
    const second = runner.openStream(null);
    await vi.waitFor(() => expect(reported.filter(msg => msg.type === 'stream.event')).toHaveLength(101));
    const ids = reported.flatMap(msg => msg.type === 'stream.event' ? [msg.event.eventId] : []);
    expect(new Set(ids).size).toBe(101);
    const streams = recovered.messages.filter(({message}) => 'method' in message && message.method === 'events/stream');
    expect(streams.at(-1)?.message).toMatchObject({params: {cursor: 'c0'}});
    expect(runner.status).toBe('active');
    await runner.close();
    await second;
    await wire.close();
  });

  it('fails the watch on a non-retryable JSON-RPC stream error', async () => {
    const transport = new TestTransport();
    const wire = new EventsWire(transport);
    await wire.connect();
    transport.handle = request => {
      transport.notify(request, 'active', {cursor: null, truncated: false});
      transport.fail(request, EventProtocolErrorCode.InvalidParams);
    };
    const {runner, reported} = setup({mode: 'push', cursor: null}, wire);
    await runner.openStream(null);
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'failed' && (msg as {retryable: boolean}).retryable === false)).toBe(true));
    await expect(runner.closed).rejects.toMatchObject({code: EventProtocolErrorCode.InvalidParams});
    await wire.close();
  });

  it('subscribes webhooks, reports the grant, and re-subscribes on reopen', async () => {
    const grant = (id: string) => ({id, refreshBefore: new Date(Date.now() + 60_000).toISOString(), cursor: 'c1', truncated: false});
    const {wire, requests} = fakeWire({subscribe: grant('g1')});
    const {receiver, registration} = fakeReceiver();
    const rotated: unknown[] = [];
    const {runner, reported} = setup({
      mode: 'webhook',
      cursor: null,
      webhook: {
        identity: {routeId: 'route-1', secret: 's3cret'} as never,
        onSecretRotated: async identity => {
          rotated.push(identity);
        },
      },
    }, wire, {receiver: receiver as never});
    await runner.openStream(null);
    expect(requests.filter(req => req.method === 'events/subscribe')).toHaveLength(1);
    expect(registration.bound).toEqual(['g1']);
    expect(rotated).toHaveLength(1);
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'grant.received')).toBe(true));
    await runner.openStream('c1');
    expect(requests.filter(req => req.method === 'events/subscribe')).toHaveLength(2);
    await runner.close();
    expect(registration.closed).toBe(1);
  });

  it('delivers intake events through the fold reports', async () => {
    const grant = {id: 'g1', refreshBefore: new Date(Date.now() + 60_000).toISOString(), cursor: null, truncated: false};
    const {wire} = fakeWire({subscribe: grant});
    const {receiver, accepted} = fakeReceiver();
    const {runner, reported} = setup({
      mode: 'webhook',
      cursor: null,
      webhook: {
        identity: {routeId: 'route-1', secret: 's3cret'} as never,
      },
    }, wire, {receiver: receiver as never});
    const opened = runner.openStream(null);
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'grant.received')).toBe(true));
    await accepted[0]!(occurrence('e9', 'c9') as unknown as Record<string, unknown>);
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'stream.event' && (msg as {event: {eventId: string}}).event.eventId === 'e9')).toBe(true));
    await runner.close();
    await opened;
  });

  it('rejects closed on terminal failure so adapters can fail the watch', async () => {
    const {wire} = fakeWire({
      poll: [{throw: new EventProtocolError({code: EventProtocolErrorCode.Forbidden, message: 'no'})}],
    });
    const {runner, reported} = setup({mode: 'poll', cursor: null}, wire);
    await runner.fetchPage(null);
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'failed' && (msg as {retryable: boolean}).retryable === false)).toBe(true));
    await expect(runner.closed).rejects.toThrow();
  });
});

describe('transport runner coverage ports (bd-alfv0 table)', () => {
  it('revalidates a polled event once after the refresh, then delivers it', async () => {
    const {wire} = fakeWire({
      poll: [{events: [occurrence('bad', 'c1')], cursor: 'c1', truncated: false, hasMore: false, nextPollMs: 0}],
    });
    let refreshed = false;
    const {runner, reported} = setup({mode: 'poll', cursor: 'c0'}, wire, {
      validate: event => {
        if (event.eventId === 'bad' && !refreshed) {
          throw new EventsClientError(EventsClientErrorCode.InvalidEvent, 'stale schema');
        }
      },
      onRefresh: async () => {
        refreshed = true;
      },
    });
    const fetched = runner.fetchPage('c0');
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'catalog.stale')).toBe(true));
    await runner.relist();
    await fetched;
    await vi.waitFor(() => expect(reported.some(msg =>
      msg.type === 'stream.event' && (msg as {event: {eventId: string}}).event.eventId === 'bad',
    )).toBe(true));
    expect(refreshed).toBe(true);
    await runner.close();
  });

  it('bounds poll resume by resumeMaxAgeMs, honors explicit maxAgeMs, sends none fresh', async () => {
    const page = {events: [], cursor: 'c9', truncated: false, hasMore: false, nextPollMs: 0};
    const first = fakeWire({poll: [page]});
    const resumed = setup({mode: 'poll', cursor: 'c0', resumeMaxAgeMs: 9}, first.wire).runner;
    await resumed.fetchPage('c0');
    expect(first.requests.filter(req => req.method === 'events/poll')).toHaveLength(1);
    expect(first.requests[0]!.params.maxAgeMs).toBe(9);
    await resumed.close();

    const second = fakeWire({poll: [page]});
    const explicit = setup({mode: 'poll', cursor: 'c0', maxAgeMs: 500, resumeMaxAgeMs: 9}, second.wire).runner;
    await explicit.fetchPage('c0');
    expect(second.requests[0]!.params.maxAgeMs).toBe(500);
    await explicit.close();

    const third = fakeWire({poll: [page]});
    const fresh = setup({mode: 'poll', cursor: null, resumeMaxAgeMs: 9}, third.wire).runner;
    await fresh.fetchPage(null);
    expect(third.requests[0]!.params.maxAgeMs).toBeUndefined();
    await fresh.close();
  });

  it('fails a stalled poll backlog retryable without advancing', async () => {
    const {wire} = fakeWire({
      poll: [{events: [], cursor: 'c0', truncated: false, hasMore: true, nextPollMs: 0}],
    });
    const {runner, reported} = setup({mode: 'poll', cursor: 'c0'}, wire);
    await runner.fetchPage('c0');
    await vi.waitFor(() => expect(reported.some(msg =>
      msg.type === 'failed'
      && (msg as {retryable: boolean}).retryable === true
      && (msg as {error: string}).error.includes('did not advance'),
    )).toBe(true));
    expect(reported.some(msg => msg.type === 'stream.event')).toBe(false);
    await runner.close();
  });

  it('rejects a webhook open with no receiver as an invalid option', async () => {
    const {wire} = fakeWire({subscribe: {id: 'g1', refreshBefore: null, cursor: null, truncated: false}});
    const {runner, reported} = setup({
      mode: 'webhook',
      cursor: null,
      webhook: {identity: {routeId: 'route-1', secret: 's3cret'} as never},
    }, wire);
    await runner.openStream(null);
    await vi.waitFor(() => expect(reported.some(msg =>
      msg.type === 'failed' && (msg as {retryable: boolean}).retryable === false,
    )).toBe(true));
    await expect(runner.closed).rejects.toThrow(/webhook receiver/i);
  });

  it('rediscovers a terminated push stream, then delivers on reopen', async () => {
    const terminated = new EventsClientError(
      EventsClientErrorCode.SubscriptionTerminated,
      'terminated',
      {cause: new EventProtocolError({code: EventProtocolErrorCode.NotFound, message: 'gone'})},
    );
    const {wire} = fakeWire({
      streams: [
        [{throw: terminated}],
        [
          {method: EventNotification.Active, value: {cursor: 'c0', truncated: false}},
          {method: EventNotification.Event, value: occurrence('e1', 'c1')},
        ],
      ],
    });
    const {runner, reported} = setup({mode: 'push', cursor: null}, wire);
    const first = runner.openStream(null);
    await vi.waitFor(() => expect(reported.some(msg => msg.type === 'catalog.stale')).toBe(true));
    await runner.relist();
    await vi.waitFor(() => expect(reported.some(msg =>
      msg.type === 'stream.event' && (msg as {event: {eventId: string}}).event.eventId === 'e1',
    )).toBe(true));
    await runner.close();
    await first;
  });

  it('rejects a no-expiry grant the watch did not ask for, accepts one it did', async () => {
    const noExpiry = {id: 'g1', refreshBefore: null, cursor: 'c1', truncated: false};
    const allowed = fakeWire({subscribe: noExpiry});
    const granted = setup({
      mode: 'webhook',
      cursor: null,
      ttlMs: null,
      webhook: {identity: {routeId: 'route-1', secret: 's3cret'} as never},
    }, allowed.wire, {receiver: fakeReceiver().receiver as never});
    // ttlMs null means no explicit expiry request, so a null refreshBefore is fine.
    await granted.runner.openStream(null);
    await vi.waitFor(() => expect(granted.reported.some(msg =>
      msg.type === 'grant.received' && (msg as {refreshInMs: number | null}).refreshInMs === null,
    )).toBe(true));
    await granted.runner.close();
    const {runner: refusing, reported} = setup({
      mode: 'webhook',
      cursor: null,
      ttlMs: 60_000,
      webhook: {identity: {routeId: 'route-1', secret: 's3cret'} as never},
    }, fakeWire({subscribe: noExpiry}).wire, {receiver: fakeReceiver().receiver as never});
    await refusing.openStream(null);
    await vi.waitFor(() => expect(reported.some(msg =>
      msg.type === 'failed' && (msg as {retryable: boolean}).retryable === false,
    )).toBe(true));
    await expect(refusing.closed).rejects.toThrow(/no expiry/i);
  });
});
