import {existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {EventsClient, SessionState, type Observation} from '../src/core/index.js';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import type {Clock} from '../src/delivery.js';
import {WatchManager} from '../src/manager.js';
import {batchIds} from './support.js';

const savedEnv = process.env.MCP_EVENTS_DELIVERY_LOG;
const timestamp = '2026-11-27T00:00:00.000Z';
const event = (eventId: string, cursor: string | null): Observation => ({
  type: 'event', event: {eventId, name: 'example.changed', timestamp, data: {value: 1}, cursor},
});
type Hook = {accept: (observation: Observation) => Promise<void> | void; checkpoint: (cursor: string | null) => Promise<void> | void};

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
    services: {clock, newId: () => 'watch-1', newBatchId: batchIds()},
  });
  const created = await manager.create({server: 'example', name: 'example.changed', arguments: {}, mode: 'push'});
  expect(created.ok).toBe(true);
  expect(hooks).toHaveLength(1);
  return hooks[0]!;
}

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'mcp-events-delivery-log-'));
  logPath = join(dir, 'delivery.jsonl');
  hooks = [];
  vi.spyOn(EventsClient.prototype, 'connect').mockResolvedValue();
  vi.spyOn(EventsClient.prototype, 'list').mockReturnValue([{name: 'example.changed', delivery: ['push'], inputSchema: true, payloadSchema: true}]);
  vi.spyOn(EventsClient.prototype, 'refresh').mockResolvedValue([]);
  vi.spyOn(EventsClient.prototype, 'close').mockResolvedValue();
  vi.spyOn(EventsClient.prototype, 'watch').mockImplementation((input, accept, checkpoint) => {
    hooks.push({accept, checkpoint: checkpoint ?? (() => {})});
    return {replayComplete: false, status: 'active', ready: Promise.resolve(), closed: new Promise<void>(() => {}), cursor: null, options: input, stop: async () => {}};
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
    const {accept} = await start();
    process.env.MCP_EVENTS_DELIVERY_LOG = logPath;
    await accept(event('e1', '3'));
    expect(readFileSync(logPath, 'utf8')).toBe(`${JSON.stringify({ts: timestamp, watch: 'watch-1', name: 'example.changed', event_id: 'e1', cursor: '3'})}\n`);

    delete process.env.MCP_EVENTS_DELIVERY_LOG;
    const before = readdirSync(dir).sort();
    await accept(event('e2', '4'));
    expect(readdirSync(dir).sort()).toEqual(before);
  });

  it('has the delivery row on disk before the checkpoint runs', async () => {
    const {accept, checkpoint} = await start();
    process.env.MCP_EVENTS_DELIVERY_LOG = logPath;
    const seen: boolean[] = [];
    const setCursor = manager!.state.setCursor.bind(manager!.state);
    vi.spyOn(manager!.state, 'setCursor').mockImplementation(function (key: string, cursor: string | null) {
      seen.push(existsSync(logPath));
      return setCursor(key, cursor);
    });
    await accept(event('e-order', '8'));
    await checkpoint('8');
    expect(seen).toEqual([true]);
    expect(JSON.parse(readFileSync(logPath, 'utf8')).cursor).toBe('8');
  });
});
