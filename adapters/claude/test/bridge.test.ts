import {appendFileSync, mkdtempSync, rmSync, writeFileSync, mkdirSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {Client} from '@modelcontextprotocol/sdk/client/index.js';
import {StdioClientTransport} from '@modelcontextprotocol/sdk/client/stdio.js';
import {afterEach, beforeEach, describe, expect, it} from 'vitest';

const root = fileURLToPath(new URL('..', import.meta.url));
const fixture = join(root, 'test/fixtures/stdio-events-server.mjs');
const bridge = join(root, 'plugins/mcp-events/dist/bridge.mjs');

type Bridge = {client: Client; call(name: string, args?: Record<string, unknown>): Promise<{isError: boolean; value: any}>; close(): Promise<void>};

let dir: string;
let history: string;
let cursor = 0;

function emit(channel: string, value: number) {
  cursor++;
  appendFileSync(history, `${JSON.stringify({eventId: `evt-${cursor}`, name: 'example.changed', timestamp: new Date().toISOString(), data: {channel, value}, cursor: String(cursor)})}\n`);
}

function writeConfig(extra: Record<string, unknown> = {}) {
  mkdirSync(join(dir, 'project/.claude'), {recursive: true});
  writeFileSync(join(dir, 'project/.claude/mcp-events.json'), JSON.stringify({
    servers: {example: {transport: 'stdio', command: process.execPath, args: [fixture, history]}},
    client: {heartbeatMs: 1000},
    ...extra,
  }));
}

async function start(sessionId = 'session-a', env: Record<string, string> = {}): Promise<Bridge> {
  const transport = new StdioClientTransport({
    command: process.execPath, args: [bridge],
    env: {PATH: process.env.PATH ?? '', HOME: join(dir, 'home'), CLAUDE_PROJECT_DIR: join(dir, 'project'), CLAUDE_CODE_SESSION_ID: sessionId, CLAUDE_PLUGIN_DATA: join(dir, 'data'), ...env},
    stderr: 'pipe',
  });
  const client = new Client({name: 'bridge-test', version: '0'});
  await client.connect(transport);
  return {
    client,
    async call(name, args = {}) {
      const result = await client.callTool({name, arguments: args}) as {isError?: boolean; content: {text: string}[]};
      const text = result.content[0]!.text;
      let value: unknown = text;
      try { value = JSON.parse(text); } catch { /* plain text */ }
      return {isError: Boolean(result.isError), value};
    },
    close: () => client.close(),
  };
}

type NextBatch = {mode: string; batch?: {batch_id: string; count: number; text: string}; notices: string[]; summary: Record<string, number>};
async function nextBatch(b: Bridge, waitMs = 45_000): Promise<NextBatch> {
  const deadline = Date.now() + waitMs;
  const notices: string[] = [];
  while (true) {
    const reply = (await b.call('next_batch', {wait_ms: Math.max(0, deadline - Date.now())})).value as NextBatch;
    notices.push(...(reply.notices ?? []));
    if (reply.batch || reply.mode !== 'lease' || Date.now() >= deadline) return {...reply, notices};
  }
}

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'mcp-events-bridge-'));
  history = join(dir, 'history.jsonl');
  cursor = 0;
  writeFileSync(history, '');
});
afterEach(() => rmSync(dir, {recursive: true, force: true}));

describe('bridge', () => {
  it('lists its tools and explains a missing configuration', {timeout: 60_000}, async () => {
    const b = await start();
    try {
      const {tools} = await b.client.listTools();
      expect(tools.map(tool => tool.name)).toEqual(['discover_events', 'start_watch', 'list_watches', 'update_watch', 'stop_watch', 'read_events', 'next_batch', 'ack_batch', 'control']);
      expect(b.client.getInstructions()).toContain('SEP-3415');
      expect(b.client.getServerCapabilities()?.experimental).toBeUndefined();
      const listed = await b.call('list_watches');
      expect(listed.isError).toBe(true);
      expect(listed.value).toContain('No MCP Events configuration');
      expect(await nextBatch(b, 0)).toMatchObject({mode: 'off'});
    } finally { await b.close(); }
  });

  it('declares the Claude Code channel capability in channel mode', {timeout: 60_000}, async () => {
    writeConfig();
    const b = await start('session-a', {MCP_EVENTS_DELIVERY: 'channel'});
    try {
      expect(b.client.getServerCapabilities()?.experimental).toEqual({'claude/channel': {}});
    } finally { await b.close(); }
  });

  it('discovers, watches, batches, acknowledges and stops', {timeout: 60_000}, async () => {
    writeConfig();
    const b = await start();
    try {
      const [discovered] = (await b.call('discover_events')).value;
      expect(discovered.events.map((event: {name: string}) => event.name)).toEqual(['example.changed']);
      const bad = await b.call('start_watch', {server: 'example', name: 'example.changed', arguments: {nope: 1}});
      expect(bad.isError).toBe(true);
      const started = await b.call('start_watch', {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});
      expect(started.value.watch).toMatchObject({status: 'active', mode: 'push', source: 'conversation'});
      const duplicate = await b.call('start_watch', {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});
      expect(duplicate.value.existing).toBe(true);
      emit('a', 1); emit('b', 2); emit('a', 3);
      const first = await nextBatch(b);
      expect(first.batch?.text).toContain('"value":1');
      const values = [...(first.batch?.text.matchAll(/"value":(\d+)/g) ?? [])].map(match => Number(match[1]));
      expect(values).not.toContain(2);
      expect((await b.call('ack_batch', {batch_id: first.batch!.batch_id})).value.ok).toBe(true);
      if (!values.includes(3)) {
        const second = await nextBatch(b);
        expect(second.batch?.text).toContain('"value":3');
        await b.call('ack_batch', {batch_id: second.batch!.batch_id});
      }
      const id = started.value.watch.id;
      const stopped = await b.call('stop_watch', {id});
      expect(stopped.value.watch).toMatchObject({status: 'stopped', phase: 'stopped'});
      emit('a', 4);
      await new Promise(resolve => setTimeout(resolve, 300));
      expect((await nextBatch(b, 200)).batch).toBeUndefined();
      expect((await b.call('control', {action: 'start', id})).value).toContain('active');
    } finally { await b.close(); }
  });

  it('restores saved watches and resumes from the saved cursor in the same session', {timeout: 60_000}, async () => {
    writeConfig();
    const first = await start('session-r');
    const {value} = await first.call('start_watch', {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});
    emit('a', 1);
    const batch = await nextBatch(first);
    await first.call('ack_batch', {batch_id: batch.batch!.batch_id});
    await first.close();
    emit('a', 2);
    const resumed = await start('session-r');
    try {
      const listed = (await resumed.call('list_watches')).value;
      expect(listed.persistence).toBe('persistent');
      expect(listed.watches.map((watch: {id: string}) => watch.id)).toEqual([value.watch.id]);
      const replay = await nextBatch(resumed);
      expect(replay.batch?.text).toContain('"value":2');
      expect(replay.batch?.text).not.toContain('"value":1');
    } finally { await resumed.close(); }
    const fresh = await start('session-other');
    try {
      // Once per seat: a new session in the same seat shares the seat's
      // watches instead of starting empty.
      const freshList = (await fresh.call('list_watches')).value;
      expect(freshList.watches.map((watch: {id: string}) => watch.id)).toEqual([value.watch.id]);
      // Already-acked mail must not come back in the new session either.
      const maybe = await nextBatch(fresh, 2000);
      if (maybe.batch) {
        expect(maybe.batch.text).not.toContain('"value":1');
        await fresh.call('ack_batch', {batch_id: maybe.batch.batch_id});
      }
    } finally { await fresh.close(); }
  });

  it('replays an in-flight batch at most once after a restart, never from cursor 0', {timeout: 60_000}, async () => {
    writeConfig();
    const first = await start('session-inflight');
    try {
      await first.call('start_watch', {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});
      emit('a', 1);
      const checkpointed = await nextBatch(first);
      expect(checkpointed.batch?.text).toContain('"value":1');
      await first.call('ack_batch', {batch_id: checkpointed.batch!.batch_id});
      emit('a', 2);
      expect((await nextBatch(first)).batch?.text).toContain('"value":2');
    } finally { await first.close(); }

    const second = await start('session-inflight');
    try {
      const texts: string[] = [];
      const replay = await nextBatch(second, 5000);
      if (replay.batch) {
        texts.push(replay.batch.text);
        await second.call('ack_batch', {batch_id: replay.batch.batch_id});
        const later = await nextBatch(second, 200);
        if (later.batch) texts.push(later.batch.text);
      }
      expect(texts.join('\n')).not.toContain('"value":1');
      expect((texts.join('\n').match(/"value":2/g) ?? []).length).toBeLessThanOrEqual(1);
    } finally { await second.close(); }
  });

  it('starts configured watches and lets the session override them', {timeout: 120_000}, async () => {
    writeConfig({watches: [{id: 'alerts', server: 'example', name: 'example.changed', mode: 'push', arguments: {channel: 'a'}}]});
    const b = await start();
    try {
      await expect.poll(async () => (await b.call('list_watches')).value.watches[0]?.status, {
        // Event-driven, not a fixed sleep: under full-suite load the subscribe
        // round-trips can take seconds, so bound generously instead of 5s.
        timeout: 30000,
      }).toBe('active');
      const updated = await b.call('update_watch', {id: 'alerts', server: 'example', name: 'example.changed', arguments: {channel: 'b'}});
      expect(updated.value.watch).toMatchObject({configuredId: 'alerts', status: 'active', arguments: {channel: 'b'}});
      const watches = (await b.call('list_watches')).value.watches;
      expect(watches.find((watch: {id: string}) => watch.id === 'alerts').status).toBe('stopped');
      emit('b', 7);
      const batch = await nextBatch(b);
      expect(batch.batch?.text).toContain('"value":7');
      expect((await b.call('read_events')).value).toMatchObject({events: [], note: expect.stringContaining('1 earlier event(s) are already on their way')});
      emit('b', 8);
      // Event-driven with a generous bound: the emit travels fixture file ->
      // bridge poll -> delivery, which can exceed 5s under full-suite load.
      await expect.poll(async () => String((await b.call('read_events')).value), {timeout: 30000}).toContain('"value":8');
      expect((await b.call('ack_batch', {batch_id: batch.batch!.batch_id})).value.ok).toBe(true);
      expect((await nextBatch(b, 100)).batch).toBeUndefined();
    } finally { await b.close(); }
  });

  it('reports status and reloads the configuration', {timeout: 60_000}, async () => {
    const b = await start();
    try {
      expect((await b.call('control', {action: 'status'})).value).toContain('No MCP Events configuration');
      writeConfig();
      const reloaded = (await b.call('control', {action: 'reload'})).value;
      expect(reloaded).toContain('MCP Events: persistent state, lease delivery');
      expect((await b.call('list_watches')).isError).toBe(false);
    } finally { await b.close(); }
  });
});
