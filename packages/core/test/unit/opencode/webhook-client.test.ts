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
