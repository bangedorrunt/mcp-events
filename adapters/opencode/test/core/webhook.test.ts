import {createHmac} from 'node:crypto';
import {request, type Server} from 'node:http';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {createWebhookIdentity} from '../../src/core/webhook-identities.ts';
import {EventsClientErrorCode as ErrorCode} from '../../src/core/errors.ts';
import {WebhookReceiver, type WebhookDelivery, type WebhookOptions, type WebhookRegistration} from '../../src/core/webhook.ts';

const options = {publicUrl: 'https://events.example/hooks', port: 0};
const event = (eventId = 'e') => ({eventId, name: 'example.changed', timestamp: '2026-10-25T12:00:00Z', cursor: 'watermark', data: {value: 'café'}});
const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
  await Promise.all(cleanups.splice(0).map(close => close()));
  vi.restoreAllMocks();
});

async function setup(settings: Partial<WebhookOptions> = {}) {
  const receiver = new WebhookReceiver({...options, ...settings});
  cleanups.push(() => receiver.close());
  await receiver.start();
  const address = receiver.address();
  if (!address || typeof address === 'string') throw new Error('Missing receiver address');
  const post = (route: WebhookRegistration, body: unknown, settings: {
    id?: string; timestamp?: number; signature?: string; raw?: Buffer; headers?: Record<string, string | string[] | undefined>; method?: string;
  } = {}) => {
    const raw = settings.raw ?? Buffer.from(JSON.stringify(body));
    const id = settings.id ?? 'msg_unique';
    const timestamp = String(settings.timestamp ?? Math.floor(Date.now() / 1000));
    const signature = `v1,${createHmac('sha256', Buffer.from(route.secret.slice(6), 'base64')).update(`${id}.${timestamp}.`).update(raw).digest('base64')}`;
    const url = new URL(route.url);
    return new Promise<{status: number; body: string}>((resolve, reject) => {
      const req = request(`http://127.0.0.1:${address.port}${url.pathname}${url.search}`, {
        method: settings.method ?? 'POST', headers: {
          'content-type': 'application/json', 'webhook-id': id, 'webhook-timestamp': timestamp,
          'webhook-signature': settings.signature ?? signature, 'x-mcp-subscription-id': 'sub_1', ...settings.headers,
        },
      }, res => {
        let body = '';
        res.setEncoding('utf8');
        res.on('data', chunk => { body += chunk; });
        res.on('end', () => resolve({status: res.statusCode!, body}));
        res.on('error', reject);
      });
      req.on('error', reject);
      req.end(raw);
    });
  };
  return {receiver, post};
}

describe('signed webhook receiver', () => {
  it('generates independent identities and answers verification before binding', async () => {
    const {receiver, post} = await setup();
    const accept = vi.fn();
    const route = receiver.register(accept);
    const other = receiver.register(accept);
    expect(route.url).not.toBe(other.url);
    expect(route.secret).not.toBe(other.secret);
    expect(Buffer.from(route.secret.slice(6), 'base64')).toHaveLength(32);
    expect(new URL(route.url).pathname).toMatch(/^\/hooks\/[a-f0-9]{48}$/);
    const response = await post(route, {type: 'verification', challenge: 'one-time-nonce'});
    expect(response.status).toBe(200);
    expect(JSON.parse(response.body)).toEqual({challenge: 'one-time-nonce'});
    expect(accept).not.toHaveBeenCalled();
  });

  it('restores a stable route and secret and rejects identity reuse', async () => {
    const {receiver, post} = await setup();
    const identity = createWebhookIdentity();
    const first = receiver.register(() => {}, identity);
    first.bind('sub_1');
    expect((await post(first, event())).status).toBe(204);
    expect(() => receiver.register(() => {}, identity)).toThrow(expect.objectContaining({code: ErrorCode.InvalidOptions}));
    await first.close();
    const accept = vi.fn();
    const restored = receiver.register(accept, identity);
    expect(restored.url).toBe(first.url);
    expect(restored.secret).toBe(first.secret);
    restored.bind('sub_1');
    expect((await post(restored, event())).status).toBe(204);
    expect(accept).toHaveBeenCalledOnce();
    expect(() => receiver.register(() => {}, {...identity, routeId: '../unsafe'})).toThrow(expect.objectContaining({code: ErrorCode.InvalidOptions}));
    expect(() => receiver.register(() => {}, {...identity, secret: 'whsec_weak'})).toThrow(expect.objectContaining({code: ErrorCode.InvalidOptions}));
  });

  it('retries delivery racing the grant and enforces the bound subscription ID', async () => {
    const {receiver, post} = await setup();
    const accept = vi.fn();
    const route = receiver.register(accept);
    expect((await post(route, event())).status).toBe(503);
    expect(accept).not.toHaveBeenCalled();
    route.bind('sub_1');
    expect((await post(route, event())).status).toBe(204);
    expect(accept).toHaveBeenCalledWith(event());
    expect((await post(route, event(), {headers: {'x-mcp-subscription-id': 'other'}})).status).toBe(403);
  });

  it('verifies the original UTF-8 bytes before parsing or forwarding', async () => {
    const {receiver, post} = await setup();
    const accept = vi.fn();
    const route = receiver.register(accept);
    route.bind('sub_1');
    const raw = Buffer.from(JSON.stringify(event(), null, 2));
    expect((await post(route, event(), {raw})).status).toBe(204);
    expect(accept).toHaveBeenCalledWith(event());
    expect((await post(route, null, {raw: Buffer.from('{'), signature: 'v1,invalid'})).status).toBe(401);
    expect((await post(route, null, {raw: Buffer.from('{'), id: 'malformed'})).status).toBe(400);
    expect(accept).toHaveBeenCalledOnce();
  });

  it('deduplicates simultaneous retries and allows another attempt after consumer failure', async () => {
    const {receiver, post} = await setup();
    const gate = Promise.withResolvers<void>();
    const accept = vi.fn(() => gate.promise);
    const route = receiver.register(accept);
    route.bind('sub_1');
    const first = post(route, event());
    const retry = post(route, event());
    await vi.waitFor(() => expect(accept).toHaveBeenCalledOnce());
    gate.resolve();
    expect((await first).status).toBe(204);
    expect((await retry).status).toBe(204);
    expect(accept).toHaveBeenCalledOnce();

    const flaky = vi.fn().mockRejectedValueOnce(new Error('busy')).mockResolvedValue(undefined);
    const other = receiver.register(flaky);
    other.bind('sub_1');
    expect((await post(other, event())).status).toBe(503);
    expect((await post(other, event())).status).toBe(204);
    expect(flaky).toHaveBeenCalledTimes(2);
  });

  it.each([
    {headers: {'webhook-id': ['one', 'two']}, status: 400},
    {headers: {'content-type': 'text/plain'}, status: 415},
    {headers: {'webhook-signature': 'v1,invalid'}, status: 401},
  ])('rejects invalid headers before forwarding: %j', async ({headers, status}) => {
    const {receiver, post} = await setup();
    const accept = vi.fn();
    const route = receiver.register(accept);
    route.bind('sub_1');
    expect((await post(route, event(), {headers})).status).toBe(status);
    expect(accept).not.toHaveBeenCalled();
  });

  it('drains admitted signed deliveries, rejects new requests, and then deletes the route', async () => {
    const {receiver, post} = await setup();
    const gate = Promise.withResolvers<void>();
    const accept = vi.fn((body: WebhookDelivery) => { void body; return gate.promise; });
    const route = receiver.register(accept);
    route.bind('sub_1');
    const first = post(route, event('e1'), {id: 'msg_1'});
    const second = post(route, event('e2'), {id: 'msg_2'});
    try {
      const routes = (receiver as unknown as {routes: Map<string, {pending: number}>}).routes;
      await vi.waitFor(() => expect([...routes.values()][0]?.pending).toBe(2));
      const draining = route.drain();
      expect((await post(route, event('late'), {id: 'msg_late'})).status).toBe(404);
      expect(accept).toHaveBeenCalledOnce();
      gate.resolve();
      expect((await first).status).toBe(204);
      expect((await second).status).toBe(204);
      await draining;
      expect(accept.mock.calls.map(([body]) => 'eventId' in body ? body.eventId : body.type)).toEqual(['e1', 'e2']);
      expect((await post(route, event('after'), {id: 'msg_after'})).status).toBe(404);
    } finally {
      gate.resolve();
      await Promise.allSettled([first, second]);
      await route.close();
    }
  });

  it('keeps close immediate for callbacks still queued behind an active delivery', async () => {
    const {receiver, post} = await setup();
    const gate = Promise.withResolvers<void>();
    const accept = vi.fn(() => gate.promise);
    const route = receiver.register(accept);
    route.bind('sub_1');
    const first = post(route, event('e1'), {id: 'msg_1'});
    const second = post(route, event('e2'), {id: 'msg_2'});
    try {
      const routes = (receiver as unknown as {routes: Map<string, {pending: number}>}).routes;
      await vi.waitFor(() => expect([...routes.values()][0]?.pending).toBe(2));
      const closing = route.close();
      expect((await post(route, event('late'), {id: 'msg_late'})).status).toBe(404);
      gate.resolve();
      expect((await first).status).toBe(204);
      expect((await second).status).toBe(503);
      await closing;
      expect(accept).toHaveBeenCalledOnce();
    } finally {
      gate.resolve();
      await Promise.allSettled([first, second]);
      await route.close();
    }
  });

  it('parses an occurrence with an unknown type instead of rejecting it as control', async () => {
    const {receiver, post} = await setup();
    const accept = vi.fn();
    const route = receiver.register(accept);
    route.bind('sub_1');
    const body = {...event(), type: 'example.occurrence'};
    expect((await post(route, body)).status).toBe(204);
    expect(accept).toHaveBeenCalledWith(event());
  });

  it('stores a typed connection failure when the running server emits an error', async () => {
    const receiver = new WebhookReceiver(options);
    await receiver.start();
    const server = (receiver as unknown as {server: Server}).server!;
    const cause = new Error('socket failed');
    try {
      expect(() => server.emit('error', cause)).not.toThrow();
      await expect(receiver.close()).rejects.toMatchObject({code: ErrorCode.ConnectionFailed, cause});
      expect(() => receiver.register(() => {})).toThrow(expect.objectContaining({code: ErrorCode.ConnectionFailed, cause}));
    } finally {
      await receiver.close().catch(() => {});
    }
  });

  it.each([
    {publicUrl: 'http://events.example'}, {publicUrl: 'https://user:pass@events.example'},
    {publicUrl: 'https://events.example?key=value'}, {host: '0.0.0.0'},
    {port: -1}, {maxBodyBytes: 0}, {maxPendingDeliveries: Infinity}, {maxTrackedDeliveries: 0},
  ])('validates receiver configuration: %j', input => {
    expect(() => new WebhookReceiver({...options, ...input})).toThrow(expect.objectContaining({code: ErrorCode.InvalidOptions}));
  });
});
