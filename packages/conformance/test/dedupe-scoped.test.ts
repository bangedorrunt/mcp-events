import {mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it} from 'vitest';
import {SessionState as PiSessionState} from '../../../adapters/pi/src/session-state.js';
import {SessionState as ClaudeSessionState} from '../../../adapters/claude/src/core/session-state.js';
import {openPiStateStore} from '../../../adapters/pi/src/state-store.js';
import {openClaudeStateStore} from '../../../adapters/claude/src/state-store.js';
import {WatchStore as OpencodeWatchStore, watchStateKey, type MemoryStorage} from '../../../adapters/opencode/src/state.js';
import {SessionState as AgySessionState} from '../../../adapters/agy/src/state/session-state.js';
import {scopedEventPendingId} from '@mcp-events/core';

// bd-k6cfk: per-subscription dedupe through every adapter's inbox. SEP-3415
// dedupe is per (watch, event): two watches (and two servers) numbering an
// event the same id must both deliver, and acking one must not suppress the
// other.

const dirs: string[] = [];
afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, {recursive: true, force: true});
});
function tempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  dirs.push(dir);
  return dir;
}

const evt = (eventId: string) => ({
  type: 'event' as const,
  event: {eventId, name: 'test.event', timestamp: '2026-01-01T00:00:00.000Z', data: {}, cursor: eventId},
});

describe('dedupe-scoped: pi', () => {
  it('two watches with the same eventId both deliver', async () => {
    const state = new PiSessionState(tempDir('mcp-events-conf-pi-'));
    await state.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    await state.accept({server: 's', watch: 'wk2', observation: evt('e1')});
    expect(state.snapshot().map(i => i.watch).sort()).toEqual(['wk1', 'wk2']);
  });

  it('two servers with the same eventId both deliver', async () => {
    const state = new PiSessionState(tempDir('mcp-events-conf-pi-'));
    await state.accept({server: 's1', watch: 'wk1', observation: evt('e1')});
    await state.accept({server: 's2', watch: 'wk2', observation: evt('e1')});
    expect(state.snapshot().map(i => `${i.server}/${i.watch}`).sort()).toEqual(['s1/wk1', 's2/wk2']);
  });

  it('acking one watch does not suppress the other', async () => {
    const state = new PiSessionState(tempDir('mcp-events-conf-pi-'));
    await state.initialize();
    await state.accept({server: 's1', watch: 'wk1', observation: evt('e1')});
    // Ack through the store (the delivery fold owns acking now); the seen
    // set suppresses only the acked watch's replay, not the other watch.
    const store = (state as {storeHandle?: {acknowledgePending(ids: readonly string[]): Promise<void>}}).storeHandle!;
    await store.acknowledgePending([scopedEventPendingId('wk1', 'e1')]);
    state.syncMemFromStore();
    await state.accept({server: 's2', watch: 'wk2', observation: evt('e1')});
    expect(state.snapshot().map(i => i.watch)).toEqual(['wk2']);
  });
});

describe('dedupe-scoped: claude', () => {
  it('two watches with the same eventId both deliver', async () => {
    const state = new ClaudeSessionState(tempDir('mcp-events-conf-claude-'));
    await state.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    await state.accept({server: 's', watch: 'wk2', observation: evt('e1')});
    expect(state.snapshot().map(i => i.watch).sort()).toEqual(['wk1', 'wk2']);
  });

  it('two servers with the same eventId both deliver', async () => {
    const state = new ClaudeSessionState(tempDir('mcp-events-conf-claude-'));
    await state.accept({server: 's1', watch: 'wk1', observation: evt('e1')});
    await state.accept({server: 's2', watch: 'wk2', observation: evt('e1')});
    expect(state.snapshot().map(i => `${i.server}/${i.watch}`).sort()).toEqual(['s1/wk1', 's2/wk2']);
  });

  it('acking one watch does not suppress the other', async () => {
    const state = new ClaudeSessionState(tempDir('mcp-events-conf-claude-'));
    await state.initialize();
    await state.accept({server: 's1', watch: 'wk1', observation: evt('e1')});
    // Ack through the store (the delivery fold owns acking now); the seen
    // set suppresses only the acked watch's replay, not the other watch.
    const store = (state as {storeHandle?: {acknowledgePending(ids: readonly string[]): Promise<void>}}).storeHandle!;
    await store.acknowledgePending([scopedEventPendingId('wk1', 'e1')]);
    state.syncMemFromStore();
    await state.accept({server: 's2', watch: 'wk2', observation: evt('e1')});
    expect(state.snapshot().map(i => i.watch)).toEqual(['wk2']);
  });
});

describe('dedupe-scoped: state-store wrappers require watchKey', () => {
  // The pi/claude hasDelivered/markDelivered wrappers take a required
  // watchKey and forward it to the scoped core form. Marking wk1 must not
  // suppress wk2: this pins the scoped form so the unscoped core form can
  // be removed.
  for (const [name, open] of [
    ['pi', openPiStateStore],
    ['claude', openClaudeStateStore],
  ] as const) {
    it(`${name}: scoped mark suppresses only its own watch`, async () => {
      const state = open({storeDir: tempDir(`mcp-events-conf-${name}-scoped-`)});
      await state.initialize();
      await state.markDelivered('e1', 'wk1');
      expect(state.hasDelivered('e1', 'wk1')).toBe(true);
      expect(state.hasDelivered('e1', 'wk2')).toBe(false);
      await state.close();
    });
  }
});

function memoryStorage(): MemoryStorage {
  const values = new Map<string, unknown>();
  return {
    get: async key => values.get(key) as never,
    set: async (key, value) => { values.set(key, value); },
    remove: async key => { values.delete(key); },
    scan: async () => ({entries: []}),
  };
}
const opencodeDefn = (id: string, server: string) => ({
  id, server, name: 'weather.alert', arguments: {stationId: 'harbor'},
  mode: 'push' as const, sessionDelivery: 'queue' as const, maxEvents: 50,
});

describe('dedupe-scoped: opencode', () => {
  async function twoWatches(dir: string) {
    const shared = await OpencodeWatchStore.openShared(dir, {});
    const a = await OpencodeWatchStore.create(memoryStorage(), watchStateKey(dir, 'wk1'), '/project', opencodeDefn('wk1', 's1'), {}, dir, shared);
    const b = await OpencodeWatchStore.create(memoryStorage(), watchStateKey(dir, 'wk2'), '/project', opencodeDefn('wk2', 's2'), {}, dir, shared);
    return {a, b};
  }

  it('two watches with the same eventId both deliver', async () => {
    const dir = tempDir('mcp-events-conf-opencode-');
    const shared = await OpencodeWatchStore.openShared(dir, {});
    const a = await OpencodeWatchStore.create(memoryStorage(), watchStateKey(dir, 'wk1'), '/project', opencodeDefn('wk1', 's1'), {}, dir, shared);
    const b = await OpencodeWatchStore.create(memoryStorage(), watchStateKey(dir, 'wk2'), '/project', opencodeDefn('wk2', 's1'), {}, dir, shared);
    await a.accept(evt('e1'));
    await b.accept(evt('e1'));
    expect(a.snapshot()).toHaveLength(1);
    expect(b.snapshot()).toHaveLength(1);
  });

  it('two servers with the same eventId both deliver', async () => {
    const {a, b} = await twoWatches(tempDir('mcp-events-conf-opencode-'));
    await a.accept(evt('e1'));
    await b.accept(evt('e1'));
    expect(a.snapshot()).toHaveLength(1);
    expect(b.snapshot()).toHaveLength(1);
  });

  it('acking one watch does not suppress the other', async () => {
    const {a, b} = await twoWatches(tempDir('mcp-events-conf-opencode-'));
    await a.accept(evt('e1'));
    const batch = await a.beginBatch();
    expect(batch).toBeDefined();
    await a.acknowledgeBatch(batch!.id);
    await b.accept(evt('e1'));
    expect(b.snapshot()).toHaveLength(1);
  });
});

describe('dedupe-scoped: agy', () => {
  it('two watches with the same eventId both deliver', async () => {
    const state = new AgySessionState(tempDir('mcp-events-conf-agy-'));
    await state.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    await state.accept({server: 's', watch: 'wk2', observation: evt('e1')});
    expect(state.snapshot().map(i => i.watch).sort()).toEqual(['wk1', 'wk2']);
  });

  it('two servers with the same eventId both deliver', async () => {
    const state = new AgySessionState(tempDir('mcp-events-conf-agy-'));
    await state.accept({server: 's1', watch: 'wk1', observation: evt('e1')});
    await state.accept({server: 's2', watch: 'wk2', observation: evt('e1')});
    expect(state.snapshot().map(i => `${i.server}/${i.watch}`).sort()).toEqual(['s1/wk1', 's2/wk2']);
  });

  it('acking one watch does not suppress the other', async () => {
    const state = new AgySessionState(tempDir('mcp-events-conf-agy-'));
    await state.accept({server: 's1', watch: 'wk1', observation: evt('e1')});
    const claimed = await state.claimItems('dedupe-test', 10);
    expect(claimed.claimId).toBeDefined();
    await state.acknowledgeClaim(claimed.claimId!, claimed.items.map(i => i.id), 'dedupe-test');
    await state.accept({server: 's2', watch: 'wk2', observation: evt('e1')});
    expect(state.snapshot().map(i => i.watch)).toEqual(['wk2']);
  });
});
