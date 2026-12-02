import {existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {EventsClient, SessionState, type Observation} from '../src/core/index.js';
import type {ClientMsg} from '@mcp-events/core';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import type {Clock} from '../src/delivery.js';
import {WatchManager} from '../src/manager.js';

const savedEnv = process.env.MCP_EVENTS_DELIVERY_LOG;
const timestamp = '2026-11-27T00:00:00.000Z';
type Hook = {report: (msg: ClientMsg) => void | Promise<void>};

let dir: string;
let logPath: string;
let hooks: Hook[];
let manager: WatchManager | undefined;

async function start() {
  const configPath = join(dir, 'mcp-events.json');
  writeFileSync(configPath, JSON.stringify({servers: {example: {transport: 'http', url: 'http://localhost:1234/mcp'}}}));
  const clock: Clock = {now: () => 0, after: () => () => {}};
  manager = new WatchManager({
    configPath, stateRoot: join(dir, 'state'), route: {kind: 'lease'},
    services: {clock, newId: () => 'watch-1'},
  });
  const created = await manager.create({server: 'example', name: 'example.changed', arguments: {}, mode: 'push'});
  expect(created.ok).toBe(true);
  expect(hooks).toHaveLength(1);
}

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'mcp-events-delivery-log-'));
  logPath = join(dir, 'delivery.jsonl');
  hooks = [];
  vi.spyOn(EventsClient.prototype, 'connect').mockResolvedValue();
  vi.spyOn(EventsClient.prototype, 'list').mockReturnValue([{name: 'example.changed', delivery: ['push'], inputSchema: true, payloadSchema: true}]);
  vi.spyOn(EventsClient.prototype, 'refresh').mockResolvedValue([]);
  vi.spyOn(EventsClient.prototype, 'close').mockResolvedValue();
  vi.spyOn(EventsClient.prototype, 'createRunner').mockImplementation((_spec, report) => {
    hooks.push({report});
    return {
      status: 'active',
      position: null,
      closed: new Promise(() => {}),
      start: () => {
        void report({type: 'stream.active', next: null, truncated: false, nowMs: Date.now()});
      },
      close: async () => {},
    } as never;
  });
});

afterEach(async () => {
  await manager?.close();
  manager = undefined;
  vi.restoreAllMocks();
  if (savedEnv === undefined) delete process.env.MCP_EVENTS_DELIVERY_LOG;
  else process.env.MCP_EVENTS_DELIVERY_LOG = savedEnv;
  rmSync(dir, {recursive: true, force: true});
});

describe('delivery log', () => {
  it('writes one row for an accepted event only when the log is enabled', async () => {
    await start();
    const interp = (await manager!.delivery.supervisor())!;
    const report = async (eventId: string, cursor: string | null) => interp.dispatchClient('watch-1', {
      type: 'stream.event',
      event: {eventId, cursor: cursor ?? '', watch: 'watch-1', kind: 'event', name: 'example.changed', timestampMs: Date.parse(timestamp), data: {value: 1}},
    });
    process.env.MCP_EVENTS_DELIVERY_LOG = logPath;
    await report('e1', '3');
    expect(readFileSync(logPath, 'utf8')).toBe(`${JSON.stringify({ts: timestamp, watch: 'watch-1', name: 'example.changed', event_id: 'e1', cursor: '3'})}\n`);

    delete process.env.MCP_EVENTS_DELIVERY_LOG;
    const before = readdirSync(dir).sort();
    await report('e2', '4');
    expect(readdirSync(dir).sort()).toEqual(before);
  });

  it('has the delivery row on disk before the checkpoint runs', async () => {
    await start();
    const interp = (await manager!.delivery.supervisor())!;
    process.env.MCP_EVENTS_DELIVERY_LOG = logPath;
    const seen: boolean[] = [];
    const setCursor = manager!.state.setCursor.bind(manager!.state);
    vi.spyOn(manager!.state, 'setCursor').mockImplementation(function (key: string, cursor: string | null) {
      seen.push(existsSync(logPath));
      return setCursor(key, cursor);
    });
    await interp.dispatchClient('watch-1', {
      type: 'stream.event',
      event: {eventId: 'e-order', cursor: '8', watch: 'watch-1', kind: 'event', name: 'example.changed', timestampMs: Date.parse(timestamp), data: {value: 1}},
    });
    expect(seen).toEqual([true]);
    expect(JSON.parse(readFileSync(logPath, 'utf8')).cursor).toBe('8');
  });
});
