import {mkdtempSync, rmSync, writeFileSync} from 'node:fs';
import {createServer, type Server} from 'node:http';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {createTransport, EventsClient, EventsWire, EVENTS_EXTENSION, readConfig} from '../src/core/index.js';
import {afterEach, describe, expect, it} from 'vitest';

const cleanup: (() => Promise<void> | void)[] = [];
afterEach(async () => { for (const step of cleanup.splice(0).reverse()) await step(); });

function result(method: string) {
  if (method === 'initialize') {
    return {protocolVersion: '2026-07-28', capabilities: {extensions: {[EVENTS_EXTENSION]: {}}}, serverInfo: {name: 'token-fixture', version: '1'}};
  }
  if (method === 'server/discover') {
    return {resultType: 'complete', supportedVersions: ['2026-07-28'], capabilities: {extensions: {[EVENTS_EXTENSION]: {}}}};
  }
  if (method === 'events/list') {
    return {resultType: 'complete', events: [{
      name: 'example.changed', description: 'A value changed', delivery: ['push'],
      inputSchema: {type: 'object', properties: {}, additionalProperties: false},
      payloadSchema: {type: 'object', properties: {}},
    }]};
  }
  return undefined;
}

describe('tokenFile', () => {
  it('sends the token file as the bearer header and picks up a rotated token', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'mcp-events-token-'));
    cleanup.push(() => rmSync(dir, {recursive: true, force: true}));
    writeFileSync(join(dir, 'token'), 'secret-token\n', {mode: 0o600});

    const seen: string[] = [];
    const http: Server = createServer((req, res) => {
      seen.push(req.headers.authorization ?? '');
      let body = '';
      req.on('data', chunk => { body += chunk; });
      req.on('end', () => {
        const message = JSON.parse(body);
        if (message.id === undefined) { res.writeHead(202); res.end(); return; }
        const value = result(message.method);
        if (value === undefined) { res.writeHead(404); res.end(); return; }
        res.writeHead(200, {'content-type': 'application/json', 'mcp-session-id': 'token-fixture'});
        res.end(JSON.stringify({jsonrpc: '2.0', id: message.id, result: value}));
      });
    });
    await new Promise<void>(resolve => http.listen(0, '127.0.0.1', resolve));
    cleanup.push(() => new Promise<void>(resolve => http.close(() => resolve())));
    const port = (http.address() as {port: number}).port;
    const configPath = join(dir, 'mcp-events.json');
    writeFileSync(configPath, JSON.stringify({
      servers: {events: {transport: 'http', url: `http://127.0.0.1:${port}/mcp`, tokenFile: 'token'}},
    }));

    const config = readConfig(configPath);
    const server = config.servers.events;
    if (!server) throw new Error('missing fixture server');
    const {randomSource, ...clientRest} = config.client;
    const client = new EventsClient(new EventsWire(() => createTransport(server, dir)), {
      ...clientRest,
      ...(randomSource === undefined ? {} : {randomSource}),
    });
    cleanup.push(() => client.close());
    await client.connect();
    expect(seen[0]).toBe('Bearer secret-token');
    expect(client.list().map(event => event.name)).toEqual(['example.changed']);
    // flywheel rotates the seat token in place; the next call carries it.
    writeFileSync(join(dir, 'token'), 'rotated-token\n', {mode: 0o600});
    await client.refresh();
    expect(seen.at(-1)).toBe('Bearer rotated-token');
  });
});
