import {mkdtempSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it} from 'vitest';
import {createReceiver, parseConfig} from '../../src/index.js';

const dirs: string[] = [];
const receivers: Array<{close: () => Promise<void>}> = [];

function tempDir() {
  const dir = mkdtempSync(join(tmpdir(), 'mcp-events-receiver-'));
  dirs.push(dir);
  return dir;
}

afterEach(async () => {
  await Promise.all(receivers.splice(0).map(r => r.close().catch(() => {})));
  for (const dir of dirs.splice(0)) rmSync(dir, {recursive: true, force: true});
});

describe('createReceiver overrides', () => {
  it('applies host/port overrides', async () => {
    const dir = tempDir();
    const configPath = join(dir, 'config.json');
    const config = parseConfig({
      webhook: {host: '127.0.0.1', port: 1, publicUrl: 'https://127.0.0.1:1/hooks'},
      servers: {s: {transport: 'http', url: 'https://example.test/mcp'}},
    });
    const receiver = createReceiver(config, configPath, {host: '127.0.0.1', port: 0});
    expect(receiver).toBeDefined();
    receivers.push(receiver!);
    await receiver!.start();
    const addr = receiver!.address();
    expect(addr && typeof addr === 'object' ? addr.port : 0).toBeGreaterThan(0);
  });

  it('tls:false skips configured key files', async () => {
    const dir = tempDir();
    const configPath = join(dir, 'config.json');
    // Write invalid cert/key files - if tls is not skipped, WebhookReceiver/createServer would fail.
    writeFileSync(join(dir, 'key.pem'), 'not-a-key');
    writeFileSync(join(dir, 'cert.pem'), 'not-a-cert');
    const config = parseConfig({
      webhook: {
        host: '127.0.0.1', port: 0, publicUrl: 'https://127.0.0.1:0/hooks',
        keyFile: 'key.pem', certFile: 'cert.pem',
      },
      servers: {s: {transport: 'http', url: 'https://example.test/mcp'}},
    });
    const receiver = createReceiver(config, configPath, {tls: false});
    expect(receiver).toBeDefined();
    receivers.push(receiver!);
    await receiver!.start();
    const addr = receiver!.address();
    expect(addr && typeof addr === 'object' ? addr.port : 0).toBeGreaterThan(0);
  });
});
