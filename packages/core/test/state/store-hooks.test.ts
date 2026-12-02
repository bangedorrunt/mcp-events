import {mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it} from 'vitest';
import {openStateStore} from '../../src/index.js';

const dirs: string[] = [];
afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, {recursive: true, force: true});
});
function tempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), 'mcp-events-hooks-'));
  dirs.push(dir);
  return dir;
}

const evt = (id: string) => ({
  type: 'event' as const,
  event: {eventId: id, name: 'test.event', timestamp: '2026-01-01T00:00:00.000Z', data: {}, cursor: id},
});

describe('store crash hooks', () => {
  it('fires _afterStoreBeforeAck after the item is durably stored', async () => {
    const dir = tempDir();
    const store = openStateStore({storeDir: dir, adapter: 'pi'});
    await store.initialize();
    const seen: Array<{id: string; watchKey: string}> = [];
    const r = await store.storeBeforeAck({
      watchKey: 'wk1',
      observation: evt('e1'),
      cursor: 'e1',
      _afterStoreBeforeAck: item => { seen.push(item); },
    });
    expect(r.accepted).toBe(true);
    expect(seen).toEqual([{id: r.itemId, watchKey: 'wk1'}]);
    // The hook fired after the write: a crash here replays exactly this item.
    expect(store.readPending().items.map(i => i.id)).toEqual([r.itemId]);
  });

  it('does not fire the hook on duplicates', async () => {
    const dir = tempDir();
    const store = openStateStore({storeDir: dir, adapter: 'pi'});
    await store.initialize();
    await store.storeBeforeAck({watchKey: 'wk1', observation: evt('e1'), seenEventId: 'e1'});
    let calls = 0;
    const dup = await store.storeBeforeAck({
      watchKey: 'wk1',
      observation: evt('e1'),
      seenEventId: 'e1',
      _afterStoreBeforeAck: () => { calls++; },
    });
    expect(dup.duplicate).toBe(true);
    expect(calls).toBe(0);
  });
});
