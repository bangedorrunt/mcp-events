import {createHmac} from 'node:crypto';
import {request} from 'node:http';
import type {JSONRPCRequest} from '@modelcontextprotocol/client';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {EventsClient, type Observation} from '../../../src/client.ts';
import {EventsClientError, EventsClientErrorCode as ErrorCode} from '../../../src/errors.ts';
import {WebhookReceiver, type WebhookDelivery} from '../../../src/webhook.ts';
import {subscribeWebhook} from '../../../src/webhook-subscription.ts';
import {EventsWire} from '../../../src/wire.ts';
import {TestTransport} from './transport.ts';

const descriptor = {name: 'example.changed', delivery: ['webhook'], inputSchema: true, payloadSchema: true};
const options = {name: descriptor.name, arguments: {}, mode: 'webhook' as const, cursor: 'saved'};
const event = {eventId: 'e', name: descriptor.name, timestamp: '2026-10-29T12:00:00Z', cursor: 'e', data: {value: 1}};
const cleanups: Array<() => Promise<void>> = [];

function postSigned(receiver: WebhookReceiver, delivery: {url: string; secret: string}, body: unknown, id = 'msg_1') {
  const address = receiver.address();
  if (!address || typeof address === 'string') throw new Error('Receiver is not listening');
  const raw = JSON.stringify(body);
  const timestamp = String(Math.floor(Date.now() / 1000));
  const signature = createHmac('sha256', Buffer.from(delivery.secret.slice(6), 'base64'))
    .update(`${id}.${timestamp}.${raw}`).digest('base64');
  return new Promise<number>((resolve, reject) => {
    const outgoing = request(`http://127.0.0.1:${address.port}${new URL(delivery.url).pathname}`, {
      method: 'POST', agent: false, headers: {
        'content-type': 'application/json', 'webhook-id': id, 'webhook-timestamp': timestamp,
        'webhook-signature': `v1,${signature}`, 'x-mcp-subscription-id': 'sub_1',
      },
    }, response => { response.resume(); response.on('end', () => resolve(response.statusCode!)); });
    outgoing.on('error', reject);
    outgoing.end(raw);
  });
}

type SubscriptionCallbacks = Parameters<typeof subscribeWebhook>[4];
async function subscriptionHarness(settings: {
  ttlMs?: number | null;
  timeoutMs?: number;
  callbacks?: Partial<SubscriptionCallbacks>;
  unsubscribe?: (request: JSONRPCRequest) => void;
} = {}) {
  const receiver = new WebhookReceiver({publicUrl: 'https://events.example/hooks', port: 0});
  cleanups.push(() => receiver.close());
  const transport = new TestTransport();
  const wire = new EventsWire(transport);
  cleanups.push(() => wire.close());
  const subscriptions: JSONRPCRequest[] = [];
  const unsubscribes: JSONRPCRequest[] = [];
  transport.handle = req => {
    if (req.method === 'events/subscribe') subscriptions.push(req);
    else if (req.method === 'events/unsubscribe') {
      unsubscribes.push(req);
      if (settings.unsubscribe) settings.unsubscribe(req);
      else transport.respond(req, {});
    }
  };
  await wire.connect();
  let accept!: (body: WebhookDelivery) => Promise<void> | void;
  let registration!: ReturnType<WebhookReceiver['register']>;
  const intake = vi.fn((body: WebhookDelivery) => accept(body));
  const register = receiver.register.bind(receiver);
  vi.spyOn(receiver, 'register').mockImplementation((handler, identity) => {
    accept = handler;
    registration = register(intake, identity);
    return registration;
  });
  const callbacks: SubscriptionCallbacks = {
    validate: vi.fn(),
    cursor: () => null,
    active: vi.fn(async () => {}),
    event: vi.fn(async () => {}),
    gap: vi.fn(async () => {}),
    deliveryStatus: vi.fn(async () => {}),
    refreshCatalog: vi.fn(async () => {}),
    retrying: vi.fn(async () => {}),
    cleanupFailed: vi.fn(),
    ...settings.callbacks,
  };
  const watch = new AbortController();
  const closed = subscribeWebhook(wire, receiver, {
    name: descriptor.name, arguments: {}, webhookRefreshMs: 60_000,
    webhookUnsubscribeTimeoutMs: settings.timeoutMs ?? 100, retryMs: 1, maxRetries: 0,
    ...(settings.ttlMs === undefined ? {} : {ttlMs: settings.ttlMs}),
  }, watch.signal, callbacks);
  void closed.catch(() => {});
  cleanups.push(async () => {
    watch.abort(new EventsClientError(ErrorCode.Stopped, 'Test watch stopped'));
    await closed.catch(() => {});
  });
  await vi.waitFor(() => expect(subscriptions).toHaveLength(1));
  const delivery = subscriptions[0]!.params!.delivery as {url: string; secret: string};
  return {receiver, transport, subscriptions, unsubscribes, callbacks, watch, closed, accept, intake, registration, delivery};
}
afterEach(async () => {
  for (const close of cleanups.splice(0).reverse()) await close();
  vi.restoreAllMocks();
});

describe('webhook watches', () => {
  it('verifies signed delivery, checkpoints accepted cursors, deduplicates gaps, and unsubscribes', async () => {
    const receiver = new WebhookReceiver({publicUrl: 'https://events.example/hooks', port: 0});
    cleanups.push(() => receiver.close());
    const transport = new TestTransport();
    const client = new EventsClient(new EventsWire(transport), {
      webhookReceiver: receiver, retryMs: 1, maxRetries: 2, webhookUnsubscribeTimeoutMs: 100,
    });
    cleanups.push(() => client.close());
    const subscriptions: JSONRPCRequest[] = [];
    const unsubscribes: JSONRPCRequest[] = [];
    transport.handle = req => {
      if (req.method === 'events/list') transport.respond(req, {events: [descriptor]});
      else if (req.method === 'events/subscribe') subscriptions.push(req);
      else if (req.method === 'events/unsubscribe') {
        unsubscribes.push(req);
        transport.respond(req, {});
      }
    };
    await client.connect();
    const accepted: Observation[] = [];
    const checkpoint = vi.fn();
    const watch = client.watch(options, item => { accepted.push(item); }, checkpoint);
    await vi.waitFor(() => expect(subscriptions).toHaveLength(1));
    transport.respond(subscriptions[0]!, {
      id: 'sub_1', refreshBefore: new Date(Date.now() + 60_000).toISOString(),
      cursor: 'grant', truncated: false,
    });
    await watch.ready;

    const delivery = subscriptions[0]!.params!.delivery as {url: string; secret: string};
    const post = (body: unknown, id = 'msg_1') => postSigned(receiver, delivery, body, id);

    expect(await post({type: 'gap', cursor: 'grant'}, 'gap_1')).toBe(204);
    expect(await post({type: 'gap', cursor: 'grant'}, 'gap_2')).toBe(204);
    expect(await post(event)).toBe(204);
    await vi.waitFor(() => expect(watch.cursor).toBe('e'));
    expect(accepted.filter(item => item.type === 'gap')).toEqual([{type: 'gap', cursor: 'grant'}]);
    expect(accepted.filter(item => item.type === 'event')).toEqual([{type: 'event', event}]);
    expect(checkpoint.mock.calls.map(([cursor]) => cursor)).toEqual(['grant', 'grant', 'grant', 'e']);
    await watch.stop();
    expect(unsubscribes).toHaveLength(1);
    expect(unsubscribes[0]?.params).toMatchObject({name: options.name, delivery: {url: expect.any(String)}});
    expect((unsubscribes[0]?.params!.delivery as Record<string, unknown>)).not.toHaveProperty('secret');
    expect(await post(event, 'late')).toBe(410);
  });

  it('does not apply a renewal cursor after a newer delivery is queued', async () => {
    const receiver = new WebhookReceiver({publicUrl: 'https://events.example/hooks', port: 0});
    cleanups.push(() => receiver.close());
    let accept!: (body: WebhookDelivery) => Promise<void> | void;
    const register = receiver.register.bind(receiver);
    vi.spyOn(receiver, 'register').mockImplementation((handler, identity) => {
      accept = handler;
      return register(handler, identity);
    });
    const transport = new TestTransport();
    const client = new EventsClient(new EventsWire(transport), {
      webhookReceiver: receiver, retryMs: 1, maxRetries: 2, webhookRefreshMs: 10, webhookUnsubscribeTimeoutMs: 100,
    });
    cleanups.push(() => client.close());
    const subscriptions: JSONRPCRequest[] = [];
    transport.handle = req => {
      if (req.method === 'events/list') transport.respond(req, {events: [descriptor]});
      else if (req.method === 'events/subscribe') subscriptions.push(req);
      else if (req.method === 'events/unsubscribe') transport.respond(req, {});
    };
    await client.connect();
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const checkpoint = vi.fn();
    const watch = client.watch(options, async item => {
      if (item.type !== 'event') return;
      if (item.event.eventId === 'blocker') {
        entered.resolve();
        await release.promise;
      }
    }, checkpoint);
    await vi.waitFor(() => expect(subscriptions).toHaveLength(1));
    transport.respond(subscriptions[0]!, {
      id: 'sub_1', refreshBefore: new Date(Date.now() + 100).toISOString(),
      cursor: 'grant', truncated: false,
    });
    await watch.ready;
    await vi.waitFor(() => expect(subscriptions).toHaveLength(2));

    const blocker = accept({...event, eventId: 'blocker', cursor: 'blocker'});
    await entered.promise;
    const newer = accept({...event, eventId: 'newer', cursor: 'newer'});
    transport.respond(subscriptions[1]!, {
      id: 'sub_1', refreshBefore: new Date(Date.now() + 100).toISOString(),
      cursor: 'stale-grant', truncated: false,
    });
    release.resolve();
    await Promise.all([blocker, newer]);
    await new Promise(resolve => setTimeout(resolve, 20));
    expect(watch.cursor).toBe('newer');
    expect(checkpoint.mock.calls.at(-1)?.[0]).toEqual('newer');
  });

  it('drains earlier deliveries before applying webhook termination', async () => {
    const receiver = new WebhookReceiver({publicUrl: 'https://events.example/hooks', port: 0});
    cleanups.push(() => receiver.close());
    let accept!: (body: WebhookDelivery) => Promise<void> | void;
    const register = receiver.register.bind(receiver);
    vi.spyOn(receiver, 'register').mockImplementation((handler, identity) => {
      accept = handler;
      return register(handler, identity);
    });
    const transport = new TestTransport();
    const client = new EventsClient(new EventsWire(transport), {
      webhookReceiver: receiver, retryMs: 1, maxRetries: 2, webhookUnsubscribeTimeoutMs: 100,
    });
    cleanups.push(() => client.close());
    const subscriptions: JSONRPCRequest[] = [];
    transport.handle = req => {
      if (req.method === 'events/list') transport.respond(req, {events: [descriptor]});
      else if (req.method === 'events/subscribe') subscriptions.push(req);
      else if (req.method === 'events/unsubscribe') transport.respond(req, {});
    };
    await client.connect();
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const accepted: string[] = [];
    const watch = client.watch(options, async item => {
      if (item.type !== 'event') return;
      if (item.event.eventId === 'e1') {
        entered.resolve();
        await release.promise;
      }
      accepted.push(item.event.eventId);
    }, () => {});
    await vi.waitFor(() => expect(subscriptions).toHaveLength(1));
    transport.respond(subscriptions[0]!, {
      id: 'sub_1', refreshBefore: new Date(Date.now() + 60_000).toISOString(),
      cursor: 'grant', truncated: false,
    });
    await watch.ready;

    const first = accept({...event, eventId: 'e1'});
    await entered.promise;
    const second = accept({...event, eventId: 'e2'});
    const terminated = accept({type: 'terminated', error: {code: -32024, message: 'Forbidden', data: {reason: 'revoked'}}});
    release.resolve();
    await Promise.all([first, second, terminated]);
    expect(accepted).toEqual(['e1', 'e2']);
    await expect(watch.closed).rejects.toThrow('terminated');
  });

  it('keeps a no-expiry grant and its last good contract after catalog refresh failures', async () => {
    const receiver = new WebhookReceiver({publicUrl: 'https://events.example/hooks', port: 0});
    cleanups.push(() => receiver.close());
    const transport = new TestTransport();
    const client = new EventsClient(new EventsWire(transport), {
      webhookReceiver: receiver, retryMs: 1, maxRetries: 1, webhookRefreshMs: 10, webhookUnsubscribeTimeoutMs: 100,
    });
    cleanups.push(() => client.close());
    const subscriptions: JSONRPCRequest[] = [];
    const unsubscribes: JSONRPCRequest[] = [];
    let lists = 0;
    transport.handle = req => {
      if (req.method === 'events/list') {
        lists++;
        if (lists === 1) transport.respond(req, {events: [descriptor]});
        else transport.fail(req, -32603);
      } else if (req.method === 'events/subscribe') subscriptions.push(req);
      else if (req.method === 'events/unsubscribe') {
        unsubscribes.push(req);
        transport.respond(req, {});
      }
    };
    await client.connect();
    const accepted: Observation[] = [];
    const watch = client.watch({...options, ttlMs: null}, item => { accepted.push(item); }, () => {});
    await vi.waitFor(() => expect(subscriptions).toHaveLength(1));
    transport.respond(subscriptions[0]!, {
      id: 'sub_1', refreshBefore: null, cursor: 'grant', truncated: false,
    });
    await watch.ready;
    await vi.waitFor(() => expect(subscriptions.length).toBeGreaterThanOrEqual(2));
    expect(lists).toBeGreaterThanOrEqual(2);
    expect(unsubscribes).toHaveLength(0);

    const delivery = subscriptions[0]!.params!.delivery as {url: string; secret: string};
    expect(await postSigned(receiver, delivery, {...event, eventId: 'after-refresh', cursor: 'after-refresh'}, 'msg_after_refresh')).toBe(204);
    await vi.waitFor(() => expect(accepted.some(item => item.type === 'event' && item.event.eventId === 'after-refresh')).toBe(true));
    expect(watch.cursor).toBe('after-refresh');
    expect(unsubscribes).toHaveLength(0);
    await watch.stop();
    expect(unsubscribes).toHaveLength(1);
  });
});

describe('webhook subscription cleanup', () => {
  it('drains queued signed deliveries before unsubscribe after an external stop', async () => {
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const onEvent = vi.fn(async (item: {eventId: string}) => {
      if (item.eventId === 'e1') {
        entered.resolve();
        await release.promise;
      }
    });
    const harness = await subscriptionHarness({callbacks: {event: onEvent}});
    harness.transport.respond(harness.subscriptions[0]!, {
      id: 'sub_1', refreshBefore: new Date(Date.now() + 60_000).toISOString(),
      cursor: 'grant', truncated: false,
    });
    await vi.waitFor(() => expect(harness.callbacks.active).toHaveBeenCalledOnce());
    const first = postSigned(harness.receiver, harness.delivery, {...event, eventId: 'e1'}, 'msg_1');
    await entered.promise;
    const second = postSigned(harness.receiver, harness.delivery, {...event, eventId: 'e2'}, 'msg_2');
    const routes = (harness.receiver as unknown as {routes: Map<string, {pending: number}>}).routes;
    try {
      await vi.waitFor(() => expect([...routes.values()][0]?.pending).toBe(2));
      const drain = vi.spyOn(harness.registration, 'drain');
      harness.watch.abort(new EventsClientError(ErrorCode.Stopped, 'External watch stop'));
      await vi.waitFor(() => expect(drain).toHaveBeenCalledOnce());
      expect(harness.unsubscribes).toHaveLength(0);
      release.resolve();
      expect(await first).toBe(204);
      expect(await second).toBe(204);
      await expect(harness.closed).rejects.toMatchObject({code: ErrorCode.Stopped});
      expect(onEvent.mock.calls.map(([item]) => item.eventId)).toEqual(['e1', 'e2']);
      expect(harness.unsubscribes).toHaveLength(1);
    } finally {
      release.resolve();
      await Promise.allSettled([first, second]);
      await harness.registration.close();
    }
  });

  it('closes immediately and reports a typed cleanup failure when drain times out', async () => {
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const harness = await subscriptionHarness({
      timeoutMs: 20,
      callbacks: {event: async () => { entered.resolve(); await release.promise; }},
    });
    harness.transport.respond(harness.subscriptions[0]!, {
      id: 'sub_1', refreshBefore: new Date(Date.now() + 60_000).toISOString(),
      cursor: 'grant', truncated: false,
    });
    await vi.waitFor(() => expect(harness.callbacks.active).toHaveBeenCalledOnce());
    const pending = postSigned(harness.receiver, harness.delivery, event, 'msg_1');
    await entered.promise;
    try {
      const drain = vi.spyOn(harness.registration, 'drain');
      harness.watch.abort(new EventsClientError(ErrorCode.Stopped, 'External watch stop'));
      await vi.waitFor(() => expect(drain).toHaveBeenCalledOnce());
      await expect(harness.closed).rejects.toMatchObject({code: ErrorCode.ConnectionFailed});
      expect(harness.callbacks.cleanupFailed).toHaveBeenCalledWith(expect.objectContaining({code: ErrorCode.ConnectionFailed}));
      expect(await postSigned(harness.receiver, harness.delivery, {...event, eventId: 'late'}, 'msg_late')).toBe(410);
    } finally {
      release.resolve();
      await pending;
      await harness.registration.close();
    }
  });

  it('reports a typed cleanup failure when a no-expiry unsubscribe fails', async () => {
    const harness = await subscriptionHarness({
      ttlMs: null,
      unsubscribe: () => { throw new Error('unsubscribe failed'); },
    });
    harness.transport.respond(harness.subscriptions[0]!, {
      id: 'sub_1', refreshBefore: null, cursor: 'grant', truncated: false,
    });
    await vi.waitFor(() => expect(harness.callbacks.active).toHaveBeenCalledOnce());
    harness.watch.abort(new EventsClientError(ErrorCode.Stopped, 'External watch stop'));
    await expect(harness.closed).rejects.toMatchObject({code: ErrorCode.ConnectionFailed});
    expect(harness.callbacks.cleanupFailed).toHaveBeenCalledWith(expect.objectContaining({code: ErrorCode.ConnectionFailed}));
  });

  it('emits a stale truncated renewal gap without applying its checkpoint', async () => {
    const harness = await subscriptionHarness();
    const newer = harness.accept({...event, eventId: 'newer', cursor: 'newer'});
    harness.transport.respond(harness.subscriptions[0]!, {
      id: 'sub_1', refreshBefore: new Date(Date.now() + 60_000).toISOString(),
      cursor: 'stale-grant', truncated: true,
    });
    await newer;
    await vi.waitFor(() => expect(harness.callbacks.gap).toHaveBeenCalledWith('stale-grant'));
    expect(harness.callbacks.active).not.toHaveBeenCalled();
    harness.watch.abort(new EventsClientError(ErrorCode.Stopped, 'External watch stop'));
    await expect(harness.closed).rejects.toMatchObject({code: ErrorCode.Stopped});
  });
});

describe('webhook grant expiry (core review C6)', () => {
  it('renews soon instead of failing when the grant is already past refresh', async () => {
    // C6: a past refreshBefore is drift or a skewed server clock, not a
    // protocol violation. Old code threw InvalidResponse and stopped the
    // watch; now the subscription renews (a second subscribe goes out).
    const harness = await subscriptionHarness();
    harness.transport.respond(harness.subscriptions[0]!, {
      id: 'sub_1', refreshBefore: new Date(Date.now() - 1000).toISOString(),
      cursor: 'grant', truncated: false,
    });
    await vi.waitFor(() => expect(harness.subscriptions).toHaveLength(2), {timeout: 10_000});
  });
});
