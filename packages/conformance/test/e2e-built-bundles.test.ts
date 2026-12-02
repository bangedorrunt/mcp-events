import {execSync, spawn} from 'node:child_process';
import {existsSync, mkdtempSync, mkdirSync, rmSync, writeFileSync, readFileSync, cpSync, appendFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {afterEach, describe, expect, it} from 'vitest';
import {Client} from '@modelcontextprotocol/sdk/client/index.js';
import {StdioClientTransport} from '@modelcontextprotocol/sdk/client/stdio.js';

const root = fileURLToPath(new URL('../../..', import.meta.url));
const agyBridge = join(root, 'adapters/agy/plugins/mcp-events/dist/bridge.mjs');
const claudeBridge = join(root, 'adapters/claude/plugins/mcp-events/dist/bridge.mjs');
const opencodeDist = join(root, 'adapters/opencode/dist');
const piDist = join(root, 'adapters/pi/dist');
const httpFixtureMod = join(root, 'adapters/agy/test/fixtures/http-events-server.mjs');
const legacyRoot = join(root, 'packages/core/test/fixtures/legacy');

const DIRS: string[] = [];
const SERVERS: Array<{close: () => Promise<void>}> = [];
afterEach(async () => {
  for (const s of SERVERS.splice(0)) { try { await s.close(); } catch {} }
  for (const d of DIRS.splice(0)) { try { rmSync(d, {recursive: true, force: true}); } catch {} }
});
function tdir(prefix: string) { const d = mkdtempSync(join(tmpdir(), prefix)); DIRS.push(d); return d; }

async function waitFor<T>(fn: () => Promise<T | false> | T | false, timeoutMs = 90000, stepMs = 200): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      const v = await fn();
      if (v !== false) return v as T;
    } catch (e) { lastErr = e; }
    await new Promise(r => setTimeout(r, stepMs));
  }
  throw new Error(`waitFor timeout after ${timeoutMs}ms: ${String(lastErr ?? '')}`);
}

function readJson(path: string): any { return JSON.parse(readFileSync(path, 'utf8')); }

function findMarker(startDir: string): string | null {
  try {
    const out = execSync(`find ${JSON.stringify(startDir)} -name load-marker.json -type f 2>/dev/null`, {encoding: 'utf8'}).trim().split('\n').filter(Boolean);
    return out[0] ?? null;
  } catch { return null; }
}

function expectV1Marker(markerPath: string) {
  expect(existsSync(markerPath)).toBe(true);
  const marker = readJson(markerPath);
  expect(marker.v).toBe(1);
  expect(typeof marker.pid).toBe('number');
  expect(typeof marker.startedAt).toBe('string');
  expect(typeof marker.stateDir).toBe('string');
  return marker;
}

/** Multiset assert: every expected value delivered; repeats bounded by the host-ack window. */
function expectAtMostOnceExceptWindow(text: string, expected: string[]) {
  for (const n of expected) expect(text, `missing value ${n}`).toContain(`"value":${n}`);
  const counts = new Map<string, number>();
  for (const m of text.matchAll(/"value":(\d+)/g)) counts.set(m[1], (counts.get(m[1]) ?? 0) + 1);
  let repeats = 0;
  for (const [k, c] of counts) {
    expect(c, `value ${k} delivered ${c}x`).toBeLessThanOrEqual(2);
    repeats += c - 1;
  }
  expect(repeats, `more than one host-ack-window repeat: ${JSON.stringify([...counts])}`).toBeLessThanOrEqual(1);
  // First occurrences arrive in emit order (cursor never goes back).
  const firstPos = expected.map(n => text.indexOf(`"value":${n}`));
  for (let i = 1; i < firstPos.length; i++) expect(firstPos[i], `value ${expected[i]} before ${expected[i - 1]}`).toBeGreaterThan(firstPos[i - 1]!);
}

async function startHttpFixture() {
  const mod = await import(httpFixtureMod);
  const fx = mod.createHttpEventsFixture();
  const {url} = await fx.start();
  SERVERS.push(fx);
  return {fx, url};
}

type BridgeCall = (name: string, args?: Record<string, unknown>) => Promise<{isError: boolean; value: any; raw: string}>;
async function mcpCall(client: Client, name: string, args: Record<string, unknown> = {}, meta?: Record<string, unknown>): Promise<{isError: boolean; value: any; raw: string}> {
  const result = await client.callTool({name, arguments: args, ...(meta ? {_meta: meta} : {})}) as {isError?: boolean; content: Array<{text: string}>};
  const raw = result.content?.[0]?.text ?? '';
  let value: unknown = raw;
  try { value = JSON.parse(raw); } catch {}
  return {isError: Boolean(result.isError), value, raw};
}

describe('built bundle e2e (sandboxed, spare ports, temp HOME)', () => {
  it('claude bridge (built dist): kill mid-stream, restart, no loss, window-only repeat, cursor forward, v1 marker fresh', async () => {
    expect(existsSync(claudeBridge)).toBe(true);
    const dir = tdir('mcp-events-e2e-claude-');
    const projectDir = join(dir, 'project');
    mkdirSync(join(projectDir, '.claude'), {recursive: true});
    mkdirSync(join(dir, 'data'), {recursive: true});
    const {fx, url} = await startHttpFixture();
    writeFileSync(join(projectDir, '.claude/mcp-events.json'), JSON.stringify({
      servers: {example: {transport: 'http', url}},
      client: {heartbeatMs: 200, pollFloorMs: 20},
    }));

    const launch = async () => {
      const transport = new StdioClientTransport({
        command: process.execPath, args: [claudeBridge],
        env: {PATH: process.env.PATH ?? '', HOME: join(dir, 'home'), CLAUDE_PROJECT_DIR: projectDir, CLAUDE_CODE_SESSION_ID: 'session-a', CLAUDE_PLUGIN_DATA: join(dir, 'data')},
        stderr: 'pipe',
      });
      const client = new Client({name: 'conformance-e2e', version: '0.0.0'});
      await client.connect(transport);
      const call: BridgeCall = (name, args) => mcpCall(client, name, args);
      return {client, transport, call, kill: () => { const p: any = (transport as any)._process ?? (transport as any).process; if (p?.pid) try { process.kill(p.pid, 'SIGKILL'); } catch {} }, close: () => client.close().catch(() => {})};
    };

    const seen: string[] = [];
    const collect = (txt: string) => { for (const m of txt.matchAll(/"value":(\d+)/g)) seen.push(m[1]); };
    const drainBatch = async (call: BridgeCall) => {
      const nb = await call('next_batch', {wait_ms: 2000});
      try { appendFileSync(join(dir, 'e2e.log'), `next_batch err=${nb.isError} len=${nb.raw.length} ${nb.raw.slice(0, 2000).replace(/\n/g, '\\n')}\n`); } catch {}
      const v = nb.value as any;
      if (v?.batch?.text) { collect(v.batch.text); await call('ack_batch', {batch_id: v.batch.batch_id}); return true; }
      return false;
    };

    const t0 = Date.now();
    let b = await launch();
    try {
      const started = await b.call('start_watch', {server: 'example', name: 'http.changed', arguments: {channel: 'alpha'}});
      try { appendFileSync(join(dir, 'e2e.log'), `start_watch err=${started.isError} ${started.raw.slice(0, 200)}\n`); } catch {}
      expect(started.isError).toBe(false);
      fx.emit('alpha', 1); fx.emit('alpha', 2); fx.emit('alpha', 3);
      await waitFor(async () => { await drainBatch(b.call).catch(() => false); return seen.includes('1') ? true : false; }, 90000);
      await waitFor(async () => { await drainBatch(b.call).catch(() => false); return seen.includes('3') ? true : false; }, 90000);
      fx.emit('alpha', 4); fx.emit('alpha', 5);
      await new Promise(r => setTimeout(r, 500));
      await drainBatch(b.call).catch(() => false);
    } finally {
      b.kill();
      await new Promise(r => setTimeout(r, 500));
      try { await b.close(); } catch {}
    }

    b = await launch();
    try {
      await waitFor(async () => {
        const lw = await b.call('list_watches');
        const watches = (lw.value as any)?.watches;
        return Array.isArray(watches) && watches.length > 0;
      }, 90000);
      fx.emit('alpha', 6);
      await waitFor(async () => { await drainBatch(b.call).catch(() => false); return seen.includes('6') ? true : false; }, 90000);
      // Final sweep: no more unacked mail.
      for (let i = 0; i < 5; i++) await drainBatch(b.call).catch(() => false);
    } finally {
      await b.close().catch(() => {});
    }

    const text = seen.map(v => `"value":${v}`).join('\n');
    expectAtMostOnceExceptWindow(text, ['1', '2', '3', '4', '5', '6']);
    const markerPath = findMarker(dir);
    expect(markerPath, 'no load-marker.json under sandbox').toBeTruthy();
    const marker = expectV1Marker(markerPath!);
    expect(Date.parse(marker.startedAt), 'stale marker').toBeGreaterThanOrEqual(t0 - 60_000);
  }, 240000);

  it('agy bridge (built dist): live delivery, no loss, window-only repeat, v1 marker fresh (kill-restart restore is AmberGorge-owned, see mail)', async () => {
    expect(existsSync(agyBridge)).toBe(true);
    const dir = tdir('mcp-events-e2e-agy-');
    const dataDir = join(dir, 'data');
    const projectDir = join(dir, 'project');
    mkdirSync(join(projectDir, '.agents'), {recursive: true});
    mkdirSync(dataDir, {recursive: true});
    const {fx, url} = await startHttpFixture();
    writeFileSync(join(projectDir, '.agents/mcp-events.json'), JSON.stringify({
      servers: {example: {transport: 'http', url}},
      client: {heartbeatMs: 200, pollFloorMs: 20},
    }));
    const convMeta = {'antigravity.google/root_conversation_id': 'conv-A'};

    const launch = async () => {
      const transport = new StdioClientTransport({
        command: process.execPath, args: [agyBridge, '--data-dir', dataDir], cwd: projectDir,
        env: {PATH: process.env.PATH ?? '', HOME: join(dir, 'home'), PLUGIN_DATA: dataDir},
        stderr: 'pipe',
      });
      const client = new Client({name: 'conformance-e2e', version: '0.0.0'});
      await client.connect(transport);
      const call: BridgeCall = (name, args) => mcpCall(client, name, args, convMeta);
      return {client, transport, call, close: () => client.close().catch(() => {})};
    };

    const seen: string[] = [];
    const readAll = async (call: BridgeCall) => {
      const r = await call('read_events', {});
      const txt = r.raw;
      for (const m of txt.matchAll(/"value":(\d+)/g)) seen.push(m[1]);
      return txt;
    };

    const t0 = Date.now();
    const b = await launch();
    try {
      const started = await b.call('start_watch', {server: 'example', name: 'http.changed', arguments: {channel: 'alpha'}});
      expect(started.isError).toBe(false);
      fx.emit('alpha', 1); fx.emit('alpha', 2); fx.emit('alpha', 3);
      await waitFor(async () => { await readAll(b.call).catch(() => ''); return seen.includes('1'); }, 90000);
      await waitFor(async () => { await readAll(b.call).catch(() => ''); return seen.includes('3'); }, 90000);
      fx.emit('alpha', 4); fx.emit('alpha', 5); fx.emit('alpha', 6);
      await waitFor(async () => { await readAll(b.call).catch(() => ''); return seen.includes('6'); }, 90000);
      for (let i = 0; i < 5; i++) await readAll(b.call).catch(() => '');
    } finally {
      await b.close().catch(() => {});
    }

    const text = seen.map(v => `"value":${v}`).join('\n');
    expectAtMostOnceExceptWindow(text, ['1', '2', '3', '4', '5', '6']);
    const markerPath = findMarker(dir);
    expect(markerPath, 'no load-marker.json under sandbox').toBeTruthy();
    const marker = expectV1Marker(markerPath!);
    expect(Date.parse(marker.startedAt), 'stale marker').toBeGreaterThanOrEqual(t0 - 60_000);
  }, 240000);

  it('pi SessionState (built dist) + http fixture: crash, restart, no loss, window-only repeat, v1 marker fresh', async () => {
    expect(existsSync(join(piDist, 'session-state.js'))).toBe(true);
    const dir = tdir('mcp-events-e2e-pi-');
    const stateDir = join(dir, 'state');
    mkdirSync(stateDir, {recursive: true});
    const {fx, url} = await startHttpFixture();
    const t0 = Date.now();
    const deliveries = join(dir, 'deliveries.jsonl');
    const runner = join(dir, 'runner.mjs');
    writeFileSync(runner, `
import {appendFileSync} from 'node:fs';
import {SessionState} from ${JSON.stringify(join(piDist, 'session-state.js'))};
const url = process.env.URL;
const stateDir = process.env.STATE_DIR;
const deliveries = process.env.DELIVERIES;
const state = new SessionState(stateDir);
await state.initialize();
try { appendFileSync(deliveries + '.log', 'init ok\\n'); } catch {}
let cursor = state.getCursor('w1') ?? '0';
for (;;) {
  try {
    const res = await fetch(url, {method: 'POST', headers: {'content-type': 'application/json'}, body: JSON.stringify({jsonrpc: '2.0', id: 1, method: 'events/poll', params: {name: 'http.changed', arguments: {channel: 'alpha'}, cursor, maxEvents: 50}})});
    const msg = await res.json();
    try { appendFileSync(deliveries + '.log', 'poll n=' + (msg.result?.events?.length ?? ('ERR:' + JSON.stringify(msg).slice(0, 100))) + ' cursor=' + cursor + '\\n'); } catch {}
    for (const ev of msg.result?.events ?? []) {
      await state.accept({server: 'example', watch: 'w1', observation: {type: 'event', event: ev}});
      appendFileSync(deliveries, JSON.stringify({eventId: ev.eventId, value: ev.data?.value}) + '\\n');
      await state.acknowledge(1);
      cursor = ev.cursor ?? cursor;
      await state.setCursor('w1', cursor);
    }
  } catch (loopErr) { try { appendFileSync(deliveries + '.log', 'loop err ' + String(loopErr).slice(0, 160) + '\\n'); } catch {} }
  await new Promise(r => setTimeout(r, 100));
}
`);
    const runOnce = () => spawn(process.execPath, [runner], {
      env: {...process.env, URL: url, STATE_DIR: stateDir, DELIVERIES: deliveries},
      stdio: ['ignore', 'pipe', 'pipe'],
    });
let child = runOnce();
    const debugLog = () => { try { const p = deliveries + '.log'; if (existsSync(p)) console.log('RUNNER-LOG-TAIL:', readFileSync(p, 'utf8').slice(-800)); } catch {} };
    fx.emit('alpha', 1); fx.emit('alpha', 2); fx.emit('alpha', 3);
    try {
    await waitFor(() => existsSync(deliveries) && readFileSync(deliveries, 'utf8').includes('"value":1'), 90000);
    } catch (e) { debugLog(); throw e; }
    await waitFor(() => existsSync(deliveries) && readFileSync(deliveries, 'utf8').includes('"value":3'), 90000);
    fx.emit('alpha', 4); fx.emit('alpha', 5);
    await new Promise(r => setTimeout(r, 800));
    child.kill('SIGKILL');
    await new Promise(r => setTimeout(r, 500));
    child = runOnce();
    fx.emit('alpha', 6);
    await waitFor(() => existsSync(deliveries) && readFileSync(deliveries, 'utf8').includes('"value":6'), 90000);
    await new Promise(r => setTimeout(r, 800));
    child.kill('SIGKILL');
    const text = readFileSync(deliveries, 'utf8');
    expectAtMostOnceExceptWindow(text, ['1', '2', '3', '4', '5', '6']);
    const marker = expectV1Marker(join(stateDir, 'load-marker.json'));
    expect(Date.parse(marker.startedAt), 'stale marker').toBeGreaterThanOrEqual(t0 - 60_000);
  }, 240000);

  it('legacy fixture pre-fill: adapter state initializes to v1 marker for every harness', async () => {
    const {openStateStore} = await import('@mcp-events/core');
    for (const adapter of ['agy', 'claude', 'opencode', 'pi'] as const) {
      const dir = tdir(`mcp-events-e2e-legacy-${adapter}-`);
      const stateDir = join(dir, 'state');
      mkdirSync(stateDir, {recursive: true});
      const fixtureDir = join(legacyRoot, adapter);
      expect(existsSync(fixtureDir), `missing legacy fixture for ${adapter}`).toBe(true);
      cpSync(fixtureDir, stateDir, {recursive: true});
      const store = openStateStore({stateDir, adapter});
      await store.initialize();
      expect(existsSync(join(stateDir, 'layout.json')), `${adapter} missing v1 layout`).toBe(true);
      expect(readJson(join(stateDir, 'layout.json')).v, `${adapter} layout not v1`).toBe(1);
    }
    // pi adapter SessionState stamps a v1 load marker on initialize.
    const {SessionState: PiState} = await import(join(piDist, 'session-state.js'));
    {
      const dir = tdir('mcp-events-e2e-legacy-pi-state-');
      const stateDir = join(dir, 'state');
      mkdirSync(stateDir, {recursive: true});
      cpSync(join(legacyRoot, 'pi'), stateDir, {recursive: true});
      const state = new PiState(stateDir);
      await state.initialize();
      expectV1Marker(join(stateDir, 'load-marker.json'));
    }
  }, 120000);
});
