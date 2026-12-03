import {createHmac} from 'node:crypto';
import {execFileSync} from 'node:child_process';
import {mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {request as httpRequest} from 'node:http';
import {request as httpsRequest} from 'node:https';
import {createServer} from 'node:net';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {WebhookReceiver, type WebhookRegistration} from '@mcp-events/core';
import {WebhookHub} from '../../src/state/index.js';

const cleanups: Array<() => Promise<void>> = [];
const dirs: string[] = [];

function tempDir() {
  const dir = mkdtempSync(join(tmpdir(), 'agy-mcp-hub-'));
  dirs.push(dir);
  return dir;
}

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      const port = typeof address === 'object' && address ? address.port : 0;
      server.close(() => resolve(port));
    });
  });
}

function sendSigned(
  protocol: 'http' | 'https',
  port: number,
  route: WebhookRegistration,
  body: unknown,
  options: {id?: string; raw?: Buffer; ca?: string} = {},
) {
  const raw = options.raw ?? Buffer.from(JSON.stringify(body));
  const id = options.id ?? 'msg_hub_1';
  const timestamp = String(Math.floor(Date.now() / 1000));
  const signature = `v1,${createHmac('sha256', Buffer.from(route.secret.slice(6), 'base64')).update(`${id}.${timestamp}.`).update(raw).digest('base64')}`;
  const url = new URL(route.url);
  return new Promise<{status: number; body: string}>((resolve, reject) => {
    const req = (protocol === 'https' ? httpsRequest : httpRequest)(`${protocol}://127.0.0.1:${port}${url.pathname}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'webhook-id': id,
        'webhook-timestamp': timestamp,
        'webhook-signature': signature,
        'x-mcp-subscription-id': 'sub_1',
      },
      ...(options.ca ? {ca: options.ca, rejectUnauthorized: false} : {}),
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
}

afterEach(async () => {
  for (const close of cleanups.splice(0).reverse()) await close();
  for (const dir of dirs.splice(0)) rmSync(dir, {recursive: true, force: true});
});

describe('WebhookHub multi-session port sharing and failover', () => {
  it('relays requests across peers, enforces 413, reaps dead PIDs, preserves 410 tombstones, and fails over on holder close', async () => {
    const registry = join(tempDir(), 'registry');
    const sharedPort = await freePort();

    const r1 = new WebhookReceiver({publicUrl: 'https://events.example/hooks', host: '127.0.0.1', port: 0});
    const r2 = new WebhookReceiver({publicUrl: 'https://events.example/hooks', host: '127.0.0.1', port: 0});
    cleanups.push(() => r1.close(), () => r2.close());
    await r1.start();
    await r2.start();
    const p1 = (r1.address() as {port: number}).port;
    const p2 = (r2.address() as {port: number}).port;

    const received1: unknown[] = [];
    const received2: unknown[] = [];
    const route1 = r1.register(body => { received1.push(body); });
    const route2 = r2.register(body => { received2.push(body); });
    route1.bind('sub_1');
    route2.bind('sub_1');

    const hub1 = new WebhookHub({host: '127.0.0.1', port: sharedPort, maxBodyBytes: 1024, registry, retryMs: 30});
    const hub2 = new WebhookHub({host: '127.0.0.1', port: sharedPort, maxBodyBytes: 1024, registry, retryMs: 30});
    cleanups.push(() => hub1.close(), () => hub2.close());

    await hub1.start(p1);
    expect(hub1.holding).toBe(true);

    // Add a dead PID entry to verify reaping.
    const deadFile = join(registry, '99999999-dead.json');
    writeFileSync(deadFile, JSON.stringify({pid: 99999999, port: 1}));

    await hub2.start(p2);
    expect(hub2.holding).toBe(false);

    const evt = (id: string) => ({eventId: id, name: 'weather.alert', timestamp: '2026-10-25T12:00:00Z', cursor: id, data: {ok: true}});
    expect((await sendSigned('http', sharedPort, route1, evt('e1'), {id: 'm1'})).status).toBe(204);
    expect((await sendSigned('http', sharedPort, route2, evt('e2'), {id: 'm2'})).status).toBe(204);
    expect(received1).toHaveLength(1);
    expect(received2).toHaveLength(1);
    expect(readdirSync(registry).includes('99999999-dead.json')).toBe(false);

    // Oversized body returns 413 from hub.
    const oversized = await sendSigned('http', sharedPort, route1, {}, {id: 'm3', raw: Buffer.alloc(2048, 0x61)});
    expect(oversized.status).toBe(413);

    // Tombstoned route on peer returns 410 Gone through the hub.
    await route1.unregister();
    expect((await sendSigned('http', sharedPort, route1, evt('e3'), {id: 'm4'})).status).toBe(410);

    // Close holder -> standby hub2 takes over the shared port. Event wait with
    // a generous bound: resolves on takeover, so the bound only bites when broken.
    await hub1.close();
    await vi.waitFor(() => expect(hub2.holding).toBe(true), {timeout: 15000, interval: 100});
    expect((await sendSigned('http', sharedPort, route2, evt('e4'), {id: 'm5'})).status).toBe(204);
    expect(received2).toHaveLength(2);
  });

  it('supports TLS termination on the shared hub port', async () => {
    const dir = tempDir();
    const keyPath = join(dir, 'key.pem');
    const certPath = join(dir, 'cert.pem');
    try {
      execFileSync('openssl', [
        'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
        '-keyout', keyPath, '-out', certPath, '-days', '1', '-subj', '/CN=127.0.0.1',
      ], {stdio: 'ignore'});
    } catch {
      return;
    }

    const sharedPort = await freePort();
    const receiver = new WebhookReceiver({publicUrl: 'https://events.example/hooks', host: '127.0.0.1', port: 0});
    cleanups.push(() => receiver.close());
    await receiver.start();
    const route = receiver.register(() => {});
    route.bind('sub_1');

    const tls = {key: readFileSync(keyPath, 'utf8'), cert: readFileSync(certPath, 'utf8')};
    const hub = new WebhookHub({
      host: '127.0.0.1',
      port: sharedPort,
      tls,
      maxBodyBytes: 64 * 1024,
      registry: join(dir, 'registry'),
      retryMs: 30,
    });
    cleanups.push(() => hub.close());
    await hub.start((receiver.address() as {port: number}).port);
    expect(hub.holding).toBe(true);

    const response = await sendSigned('https', sharedPort, route, {type: 'verification', challenge: 'tls-ok'}, {ca: tls.cert});
    expect(response.status).toBe(200);
    expect(JSON.parse(response.body)).toEqual({challenge: 'tls-ok'});
  });

  it('reports the actual bound port in hub.address when configured with port 0', async () => {
    const receiver = new WebhookReceiver({publicUrl: 'https://events.example/hooks', host: '127.0.0.1', port: 0});
    cleanups.push(() => receiver.close());
    await receiver.start();
    const route = receiver.register(() => {});
    route.bind('sub_1');

    const hub = new WebhookHub({
      host: '127.0.0.1',
      port: 0,
      maxBodyBytes: 1024,
      registry: join(tempDir(), 'ephemeral-registry'),
      retryMs: 30,
    });
    cleanups.push(() => hub.close());

    await hub.start((receiver.address() as {port: number}).port);
    expect(hub.holding).toBe(true);
    const [host, portText] = hub.address.split(':');
    const boundPort = Number(portText);
    expect(host).toBe('127.0.0.1');
    expect(Number.isInteger(boundPort) && boundPort > 0).toBe(true);

    const res = await sendSigned('http', boundPort, route, {type: 'verification', challenge: 'port0'});
    expect(res.status).toBe(200);
    expect(JSON.parse(res.body)).toEqual({challenge: 'port0'});
  });
});
