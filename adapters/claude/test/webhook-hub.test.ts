import {mkdtempSync, rmSync} from 'node:fs';
import {createServer, type Server} from 'node:http';
import {createServer as createNetServer} from 'node:net';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it} from 'vitest';
import {WebhookHub} from '../src/webhook-hub.js';

const cleanup: (() => Promise<void> | void)[] = [];
afterEach(async () => { for (const step of cleanup.splice(0).reverse()) await step(); });

async function listen(server: Server | ReturnType<typeof createNetServer>): Promise<number> {
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  return (server.address() as {port: number}).port;
}

async function receiver(route: string, seen: string[]): Promise<number> {
  const server = createServer((req, res) => {
    let body = '';
    req.on('data', chunk => { body += chunk; });
    req.on('end', () => {
      if (req.url !== route) { res.writeHead(404); res.end(); return; }
      seen.push(body);
      res.writeHead(200, {'content-type': 'application/json'});
      res.end('{"ok":true}');
    });
  });
  const port = await listen(server);
  cleanup.push(() => new Promise<void>(resolve => server.close(() => resolve())));
  return port;
}

async function freePort(): Promise<number> {
  const server = createNetServer();
  const port = await listen(server);
  await new Promise<void>(resolve => server.close(() => resolve()));
  return port;
}

const post = (port: number, path: string) => fetch(`http://127.0.0.1:${port}${path}`, {method: 'POST', headers: {'content-type': 'application/json'}, body: `{"path":"${path}"}`});

describe('WebhookHub', () => {
  it('relays each route to the session that owns it and hands the port over', async () => {
    const registry = mkdtempSync(join(tmpdir(), 'mcp-events-hub-'));
    cleanup.push(() => rmSync(registry, {recursive: true, force: true}));
    const port = await freePort();
    const seenA: string[] = [], seenB: string[] = [];
    const hub = (log: string[]) => new WebhookHub({host: '127.0.0.1', port, maxBodyBytes: 1024, registry, retryMs: 50, log: text => log.push(text)});
    const logA: string[] = [], logB: string[] = [];
    const a = hub(logA), b = hub(logB);
    cleanup.push(() => a.close(), () => b.close());
    a.start(await receiver('/hooks/a', seenA));
    await expect.poll(() => a.holding).toBe(true);
    b.start(await receiver('/hooks/b', seenB));
    await new Promise(resolve => setTimeout(resolve, 150));
    expect(b.holding).toBe(false);

    expect((await post(port, '/hooks/a')).status).toBe(200);
    expect((await post(port, '/hooks/b')).status).toBe(200);
    expect((await post(port, '/hooks/missing')).status).toBe(404);
    expect(seenA).toEqual(['{"path":"/hooks/a"}']);
    expect(seenB).toEqual(['{"path":"/hooks/b"}']);

    await a.close();
    await expect.poll(() => b.holding, {timeout: 2000}).toBe(true);
    expect((await post(port, '/hooks/b')).status).toBe(200);
    expect((await post(port, '/hooks/a')).status).toBe(404);
    expect(seenB).toHaveLength(2);
  });

  it('refuses a body over the limit', async () => {
    const registry = mkdtempSync(join(tmpdir(), 'mcp-events-hub-'));
    cleanup.push(() => rmSync(registry, {recursive: true, force: true}));
    const port = await freePort();
    const hub = new WebhookHub({host: '127.0.0.1', port, maxBodyBytes: 8, registry});
    cleanup.push(() => hub.close());
    hub.start(await receiver('/hooks/a', []));
    await expect.poll(() => hub.holding).toBe(true);
    expect((await post(port, '/hooks/a')).status).toBe(413);
  });
});
