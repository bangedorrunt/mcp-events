import {existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {EventsClient, type Observation} from '../src/core/index.js';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import type {Clock} from '../src/delivery.js';
import {WatchManager} from '../src/manager.js';
import {batchIds} from './support.js';

type Hook = {accept: (observation: Observation) => Promise<void> | void; checkpoint: (cursor: string | null) => Promise<void> | void};
const timestamp = '2026-11-27T00:00:00.000Z';
const event = (eventId: string, cursor: string | null): Observation => ({
  type: 'event', event: {eventId, name: 'example.changed', timestamp, data: {value: 1}, cursor},
});

let dir: string;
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
  dir = mkdtempSync(join(tmpdir(), 'claude-mcp-marker-rewrite-'));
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
  rmSync(dir, {recursive: true, force: true});
});

describe('claude bridge load marker rewrite', () => {
  it('rewrites the marker from the process that writes cursor state', async () => {
    const hook = await start();
    const markerPath = join(dir, 'state', 'load-marker.json');
    // create() should have stamped via wrapped saveWatch
    expect(existsSync(markerPath)).toBe(true);

    // Simulate takeover: stale marker from a dead process.
    writeFileSync(markerPath, JSON.stringify({package: 'claude-mcp-events', version: '0.0.0', rev: 'old', pid: 99999999, ppid: 1}));

    await hook.accept(event('e1', '3'));
    await hook.checkpoint('3');

    const written = JSON.parse(readFileSync(markerPath, 'utf8'));
    expect(written.pid).toBe(process.pid);
    expect(written.package).toBe('claude-mcp-events');
  });
});
