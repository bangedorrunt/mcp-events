import {mkdtempSync, rmSync, writeFileSync} from 'node:fs';
import {createServer, type IncomingHttpHeaders} from 'node:http';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it} from 'vitest';
import {
  createTransport,
  EventsClientError,
  EventsClientErrorCode,
  parseConfig,
  readConfig,
  readTokenFile,
} from '../../src/core/index.js';

const dirs: string[] = [];
const servers: Array<() => Promise<void>> = [];

function tempDir() {
  const dir = mkdtempSync(join(tmpdir(), 'agy-mcp-config-'));
  dirs.push(dir);
  return dir;
}

afterEach(async () => {
  await Promise.all(servers.splice(0).map(close => close()));
  for (const dir of dirs.splice(0)) rmSync(dir, {recursive: true, force: true});
  delete process.env.AGY_TEST_API_KEY;
});

describe('config schema and parsing', () => {
  it('defaults top-level payload to full, parses all 13 client limits, and supports watch payload overrides', () => {
    const config = parseConfig({
      servers: {
        weather: {
          transport: 'http',
          url: 'https://events.example/mcp',
          headers: {Authorization: {env: 'AGY_TEST_API_KEY', prefix: 'Bearer '}},
          tokenFile: './token.txt',
        },
        local: {
          transport: 'stdio',
          command: 'node',
          args: ['server.mjs'],
        },
      },
      watches: [
        {id: 'w1', server: 'weather', name: 'weather.alert', mode: 'push', payload: 'hint'},
        {id: 'w2', server: 'local', name: 'local.tick'},
      ],
    });
    expect(config.payload).toBe('full');
    expect(config.watches[0]?.payload).toBe('hint');
    expect(config.watches[1]?.mode).toBeUndefined();
    expect(config.client).toMatchObject({
      webhookRefreshMs: 300_000,
      webhookUnsubscribeTimeoutMs: 5000,
      catalogAckTimeoutMs: 30_000,
      heartbeatMs: 30_000,
      pollFloorMs: 1000,
      retryMs: 1000,
      maxRetries: 10,
      maxSubscriptions: 32,
      maxCatalogEntries: 1000,
      maxCatalogPages: 100,
      maxPollBytes: 262_144,
      maxResponseBytes: 1_048_576,
      maxTrackedEventIds: 4096,
    });
  });

  it('rejects unknown keys, URL credentials, duplicate watches, webhook without receiver, and incomplete TLS', () => {
    expect(() => parseConfig({servers: {}, extra: true})).toThrow(EventsClientError);
    expect(() => parseConfig({
      servers: {bad: {transport: 'http', url: 'https://user:pass@events.example/mcp'}},
    })).toThrow(expect.objectContaining({code: EventsClientErrorCode.InvalidConfiguration}));
    expect(() => parseConfig({
      servers: {a: {transport: 'http', url: 'https://events.example/mcp'}},
      watches: [{id: 'w1', server: 'a', name: 'e', mode: 'webhook'}],
    })).toThrow(expect.objectContaining({code: EventsClientErrorCode.InvalidConfiguration}));
    expect(() => parseConfig({
      servers: {a: {transport: 'http', url: 'https://events.example/mcp'}},
      webhook: {publicUrl: 'https://events.example/hooks', port: 0, keyFile: 'key.pem'},
    })).toThrow(expect.objectContaining({code: EventsClientErrorCode.InvalidConfiguration}));
    expect(() => parseConfig({
      servers: {a: {transport: 'http', url: 'https://events.example/mcp'}},
      webhook: {publicUrl: 'https://events.example/hooks', host: '0.0.0.0', port: 0},
    })).toThrow(expect.objectContaining({code: EventsClientErrorCode.InvalidConfiguration}));
  });

  it('reads config JSON from disk and reports missing/malformed files cleanly', () => {
    const dir = tempDir();
    const file = join(dir, 'mcp-events.json');
    writeFileSync(file, JSON.stringify({
      payload: 'hint',
      servers: {s: {transport: 'http', url: 'http://127.0.0.1:3015/mcp'}},
    }));
    expect(readConfig(file).payload).toBe('hint');

    const bad = join(dir, 'bad.json');
    writeFileSync(bad, '{not-json');
    expect(() => readConfig(bad)).toThrow(expect.objectContaining({code: EventsClientErrorCode.InvalidConfiguration}));
    expect(() => readConfig(join(dir, 'missing.json'))).toThrow(expect.objectContaining({code: EventsClientErrorCode.ConfigurationReadFailed}));
  });
});

describe('transport env resolution and dynamic tokenFile auth', () => {
  it('resolves lazy env headers and throws MissingEnvironmentVariable when unset', () => {
    const dir = tempDir();
    const config = parseConfig({
      servers: {
        api: {
          transport: 'http',
          url: 'http://127.0.0.1:9999/mcp',
          headers: {'X-Api-Key': {env: 'AGY_TEST_API_KEY', prefix: 'Key '}},
        },
      },
    });
    expect(() => createTransport(config.servers.api!, dir))
      .toThrow(expect.objectContaining({code: EventsClientErrorCode.MissingEnvironmentVariable}));
    process.env.AGY_TEST_API_KEY = 'secret-123';
    expect(() => createTransport(config.servers.api!, dir)).not.toThrow();
  });

  it('reads tokenFile dynamically per HTTP request and rejects empty or missing token files', async () => {
    const dir = tempDir();
    const tokenFile = join(dir, 'bearer.token');
    writeFileSync(tokenFile, '  first-token\n');
    expect(await readTokenFile(tokenFile)).toBe('first-token');

    const receivedAuth: Array<string | undefined> = [];
    const seenHeaders: IncomingHttpHeaders[] = [];
    const server = createServer((req, res) => {
      receivedAuth.push(req.headers.authorization);
      seenHeaders.push(req.headers);
      res.writeHead(200, {'content-type': 'application/json'});
      res.end(JSON.stringify({jsonrpc: '2.0', id: 1, result: {resultType: 'complete'}}));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    servers.push(() => new Promise<void>(resolve => server.close(() => resolve())));
    const address = server.address();
    if (!address || typeof address === 'string') throw new Error('Expected TCP port');

    process.env.AGY_TEST_API_KEY = 'env-val';
    const config = parseConfig({
      servers: {
        api: {
          transport: 'http',
          url: `http://127.0.0.1:${address.port}/mcp`,
          headers: {'X-Custom': {env: 'AGY_TEST_API_KEY', prefix: 'v:'}},
          tokenFile: 'bearer.token',
        },
      },
    });
    const transport = createTransport(config.servers.api!, dir);
    await transport.start();
    await transport.send({jsonrpc: '2.0', id: 1, method: 'ping', params: {}});
    writeFileSync(tokenFile, 'rotated-token\n');
    await transport.send({jsonrpc: '2.0', id: 2, method: 'ping', params: {}});
    await transport.close();

    expect(receivedAuth).toEqual(['Bearer first-token', 'Bearer rotated-token']);
    expect(seenHeaders[0]?.['x-custom']).toBe('v:env-val');

    writeFileSync(tokenFile, '   \n');
    await expect(readTokenFile(tokenFile)).rejects.toMatchObject({code: EventsClientErrorCode.InvalidConfiguration});
    await expect(readTokenFile(join(dir, 'absent.token'))).rejects.toMatchObject({code: EventsClientErrorCode.ConfigurationReadFailed});
  });
});
