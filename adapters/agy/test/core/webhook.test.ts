import {createHmac} from 'node:crypto';
import {request} from 'node:http';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {
  createWebhookIdentity,
  EventsClient,
  EventsClientErrorCode as ErrorCode,
  EventMethod,
  EventsWire,
  WebhookReceiver,
  type Observation,
  type WebhookIdentity,
  type WebhookOptions,
  type WebhookRegistration,
} from '../../src/core/index.js';
import {TestTransport} from './transport.js';

const baseOptions = {publicUrl: 'https://events.example/hooks', port: 0};
const makeEvent = (eventId = 'e1', cursor: string | null = 'c1') => ({
  eventId,
  name: 'example.changed',
  timestamp: '2026-10-25T12:00:00Z',
  cursor,
  data: {value: 'café'},
});

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
  for (const close of cleanups.splice(0).reverse()) await close();
  vi.restoreAllMocks();
});

async function setupReceiver(settings: Partial<WebhookOptions> = {}) {
  const receiver = new WebhookReceiver({...baseOptions, ...settings});
  cleanups.push(() => receiver.close());
  await receiver.start();
  const address = receiver.address();
  if (!address || typeof address === 'string') throw new Error('Missing receiver address');

  const post = (route: WebhookRegistration | string, body: unknown, opts: {
    id?: string;
    timestamp?: number;
    secret?: string;
    signature?: string;
    raw?: Buffer;
    headers?: Record<string, string | string[] | undefined>;
    method?: string;
  } = {}) => {
    const raw = opts.raw ?? Buffer.from(JSON.stringify(body));
    const id = opts.id ?? 'msg_unique';
    const timestamp = String(opts.timestamp ?? Math.floor(Date.now() / 1000));
    const secret = opts.secret ?? (typeof route === 'string' ? createWebhookIdentity().secret : route.secret);
    const signature = opts.signature
      ?? `v1,${createHmac('sha256', Buffer.from(secret.slice(6), 'base64')).update(`${id}.${timestamp}.`).update(raw).digest('base64')}`;
    const url = new URL(typeof route === 'string' ? route : route.url);
    return new Promise<{status: number; body: string}>((resolve, reject) => {
      const req = request(`http://127.0.0.1:${address.port}${url.pathname}${url.search}`, {
        method: opts.method ?? 'POST',
        headers: {
          'content-type': 'application/json',
          'webhook-id': id,
          'webhook-timestamp': timestamp,
          'webhook-signature': signature,
          'x-mcp-subscription-id': 'sub_1',
          ...opts.headers,
        },
      }, res => {
        let text = '';
        res.setEncoding('utf8');
        res.on('data', chunk => { text += chunk; });
        res.on('end', () => resolve({status: res.statusCode ?? 0, body: text}));
        res.on('error', reject);
      });
      req.on('error', reject);
      req.end(raw);
    });
  };
  return {receiver, post};
}

describe('WebhookReceiver verification, status codes, 410 tombstones, and dual-secret rotation', () => {
  it('answers verification challenge before bind, returns 503 pre-bind, 204 post-bind, and enforces status codes', async () => {
    const {receiver, post} = await setupReceiver({maxBodyBytes: 512, maxPendingDeliveries: 1});
    const accept = vi.fn();
    const route = receiver.register(accept);

    // Verification challenge works before bind.
    const challenge = await post(route, {type: 'verification', challenge: 'nonce-1'});
    expect(challenge.status).toBe(200);
    expect(JSON.parse(challenge.body)).toEqual({challenge: 'nonce-1'});
    expect(accept).not.toHaveBeenCalled();

    // Event before bind returns 503.
    expect((await post(route, makeEvent())).status).toBe(503);

    // Bind -> event succeeds with raw formatted UTF-8 bytes.
    route.bind('sub_1');
    const prettyRaw = Buffer.from(JSON.stringify(makeEvent(), null, 2));
    expect((await post(route, makeEvent(), {id: 'm_ok', raw: prettyRaw})).status).toBe(204);
    expect(accept).toHaveBeenCalledOnce();

    // Status code enforcement: 405, 404, 415, 400, 401, 413, 403.
    expect((await post(route, makeEvent(), {method: 'GET'})).status).toBe(405);
    expect((await post('https://events.example/hooks/unknown-route', makeEvent())).status).toBe(404);
    expect((await post(route, makeEvent(), {headers: {'content-type': 'text/plain'}})).status).toBe(415);
    expect((await post(route, makeEvent(), {headers: {'content-encoding': 'gzip'}})).status).toBe(415);
    expect((await post(route, makeEvent(), {headers: {'webhook-id': 'bad id!'}})).status).toBe(400);
    expect((await post(route, makeEvent(), {signature: 'v1,bad'})).status).toBe(401);
    expect((await post(route, makeEvent(), {raw: Buffer.alloc(600, 0x61)})).status).toBe(413);
    expect((await post(route, makeEvent(), {id: 'm_wrong_sub', headers: {'x-mcp-subscription-id': 'sub_other'}})).status).toBe(403);
  });

  it('emits 410 Gone for explicitly unregistered/tombstoned routes with bounded eviction and clears on re-register', async () => {
    const {receiver, post} = await setupReceiver({maxTombstones: 2});
    const id1 = createWebhookIdentity();
    const id2 = createWebhookIdentity();
    const id3 = createWebhookIdentity();

    const r1 = receiver.register(() => {}, id1);
    const r2 = receiver.register(() => {}, id2);
    const r3 = receiver.register(() => {}, id3);

    await r1.unregister();
    expect((await post(r1, makeEvent(), {id: 't1'})).status).toBe(410);

    // Re-registering id1 clears its tombstone.
    const r1Again = receiver.register(() => {}, id1);
    r1Again.bind('sub_1');
    expect((await post(r1Again, makeEvent(), {id: 't2'})).status).toBe(204);

    // Unregistering r1Again, r2, r3 overflows maxTombstones=2 and evicts r1Again back to 404.
    await r1Again.unregister();
    await r2.close({tombstone: true});
    await r3.unregister();
    expect((await post(r1Again, makeEvent(), {id: 't3'})).status).toBe(404);
    expect((await post(r2, makeEvent(), {id: 't4'})).status).toBe(410);
    expect((await post(r3, makeEvent(), {id: 't5'})).status).toBe(410);

    // Explicit receiver.tombstone(routeId) works for an inactive routeId.
    const orphan = createWebhookIdentity();
    receiver.tombstone(orphan.routeId);
    expect((await post(`https://events.example/hooks/${orphan.routeId}`, makeEvent(), {id: 't6', secret: orphan.secret})).status).toBe(410);
  });

  it('supports dual-secret verification during rotation and drops old secret on commitSecret()', async () => {
    const {receiver, post} = await setupReceiver();
    const received: unknown[] = [];
    const route = receiver.register(body => { received.push(body); });
    route.bind('sub_1');

    const oldSecret = route.secret;
    const newSecret = route.rotateSecret();
    expect(newSecret).not.toBe(oldSecret);
    expect(route.previousSecret).toBe(oldSecret);

    // Both old and new secrets verify during rotation overlap.
    expect((await post(route, makeEvent('e1', 'c1'), {id: 'rot_old', secret: oldSecret})).status).toBe(204);
    expect((await post(route, makeEvent('e2', 'c2'), {id: 'rot_new', secret: newSecret})).status).toBe(204);
    expect(received).toHaveLength(2);

    // After commitSecret(), only newSecret verifies.
    route.commitSecret();
    expect(route.previousSecret).toBeUndefined();
    expect((await post(route, makeEvent('e3', 'c3'), {id: 'rot_old_after', secret: oldSecret})).status).toBe(401);
    expect((await post(route, makeEvent('e4', 'c4'), {id: 'rot_new_after', secret: newSecret})).status).toBe(204);
  });
});

describe('EventsClient webhook subscription with rotation, retryAfterMs, and 410 tombstone on stop', () => {
  it('rotates secrets on refresh, preserves retryAfterMs, and tombstones route on stop', async () => {
    const {receiver, post} = await setupReceiver();
    const transport = new TestTransport();
    const client = new EventsClient(new EventsWire(transport), {
      webhookReceiver: receiver,
      webhookRefreshMs: 40,
      retryMs: 10,
      maxRetries: 2,
    });
    cleanups.push(() => client.close());

    const subscribedSecrets: string[] = [];
    let subscribedUrl = '';
    let unsubscribed = false;

    transport.handle = request => {
      if (request.method === EventMethod.List) {
        transport.respond(request, {
          events: [{name: 'example.changed', delivery: ['webhook'], inputSchema: true, payloadSchema: true}],
        });
      } else if (request.method === EventMethod.Subscribe) {
        const delivery = (request.params as {delivery: {url: string; secret: string}}).delivery;
        subscribedUrl = delivery.url;
        subscribedSecrets.push(delivery.secret);
        transport.respond(request, {
          id: 'sub_1',
          refreshBefore: new Date(Date.now() + 60_000).toISOString(),
          cursor: 'c0',
          truncated: false,
          deliveryStatus: subscribedSecrets.length === 1
            ? undefined
            : {active: true, throttled: true, retryAfterMs: 33_000},
        });
      } else if (request.method === EventMethod.Unsubscribe) {
        unsubscribed = true;
        transport.respond(request, {});
      }
    };

    await client.connect();
    const observations: Observation[] = [];
    const rotatedIdentities: WebhookIdentity[] = [];
    const watch = client.watch({
      name: 'example.changed',
      arguments: {},
      mode: 'webhook',
      rotateSecretOnRefresh: true,
      onWebhookSecretRotated: identity => { rotatedIdentities.push(identity); },
    }, obs => { observations.push(obs); });

    await watch.ready;
    await vi.waitFor(() => expect(subscribedSecrets.length).toBeGreaterThanOrEqual(2), {timeout: 2000});

    expect(subscribedSecrets[1]).not.toBe(subscribedSecrets[0]);
    expect(rotatedIdentities.length).toBeGreaterThanOrEqual(1);
    expect(rotatedIdentities[0]?.secret).toBe(subscribedSecrets[1]);

    // Delivery signed with previous secret still succeeds during overlap.
    expect((await post(subscribedUrl, makeEvent('e_prev', 'c1'), {id: 'm_prev', secret: subscribedSecrets[0]!})).status).toBe(204);
    expect((await post(subscribedUrl, makeEvent('e_curr', 'c2'), {id: 'm_curr', secret: subscribedSecrets[1]!})).status).toBe(204);

    // Numeric retryAfterMs is preserved on deliveryStatus observation.
    const statusObs = observations.find(obs => obs.type === 'status' && obs.status === 'webhook-delivery');
    expect(statusObs).toEqual({
      type: 'status',
      status: 'webhook-delivery',
      deliveryStatus: {active: true, throttled: true, retryAfterMs: 33_000},
    });

    await watch.stop();
    expect(unsubscribed).toBe(true);
    // Late delivery after watch stop gets 410 Gone so server stops retrying.
    expect((await post(subscribedUrl, makeEvent('e_late', 'c3'), {id: 'm_late', secret: subscribedSecrets[1]!})).status).toBe(410);
  });

  it('rejects webhook watch without webhookReceiver', async () => {
    const transport = new TestTransport();
    transport.handle = request => {
      if (request.method === EventMethod.List) {
        transport.respond(request, {events: [{name: 'example.changed', delivery: ['webhook'], inputSchema: true, payloadSchema: true}]});
      }
    };
    const client = new EventsClient(new EventsWire(transport));
    cleanups.push(() => client.close());
    await client.connect();
    expect(() => client.watch({name: 'example.changed', arguments: {}, mode: 'webhook'}, () => {}))
      .toThrow(expect.objectContaining({code: ErrorCode.InvalidOptions}));
  });
});
