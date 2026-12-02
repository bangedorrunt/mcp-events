import {mkdtempSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it} from 'vitest';
import {scopedEventPendingId, scopedEventSeenKey} from '@mcp-events/core';
import {SessionState} from '../src/core/session-state.js';

const evt = (eventId: string) => ({
  type: 'event',
  event: {eventId, name: 'example.changed', timestamp: '2026-10-29T12:00:00Z', data: {value: 1}, cursor: eventId},
}) as any;

const dirs: string[] = [];
afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, {recursive: true, force: true});
});
function tempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), 'claude-scoped-'));
  dirs.push(dir);
  return dir;
}

describe('claude inbox per-subscription dedupe', () => {
  it('two watches with the same eventId both deliver', async () => {
    const state = new SessionState();
    await state.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    await state.accept({server: 's', watch: 'wk2', observation: evt('e1')});
    expect(state.snapshot().map(item => item.watch).sort()).toEqual(['wk1', 'wk2']);
  });

  it('same-watch replay still dedupes', async () => {
    const state = new SessionState();
    await state.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    await state.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    expect(state.snapshot()).toHaveLength(1);
  });

  it('a bare legacy seen id suppresses any watch until it ages out', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'claude-scoped-seen-'));
    writeFileSync(join(dir, 'seen.json'), JSON.stringify({v: 1, ids: ['e9']}));
    const state = new SessionState(dir);
    await state.accept({server: 's', watch: 'wk1', observation: evt('e9')});
    expect(state.snapshot()).toHaveLength(0);
  });

  it('a scoped seen id suppresses only its own watch', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'claude-scoped-seen-'));
    writeFileSync(join(dir, 'seen.json'), JSON.stringify({v: 1, ids: [scopedEventSeenKey('wk1', 'e9')]}));
    const state = new SessionState(dir);
    await state.accept({server: 's', watch: 'wk1', observation: evt('e9')});
    await state.accept({server: 's', watch: 'wk2', observation: evt('e9')});
    expect(state.snapshot().map(item => item.watch)).toEqual(['wk2']);
  });

  it('stores the bare observation under a scoped deterministic id (P2)', async () => {
    const dir = tempDir();
    const state = new SessionState(dir);
    await state.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    const store = (state as any).store;
    const items = store.readPending().items;
    expect(items).toHaveLength(1);
    expect(items[0].id).toBe(scopedEventPendingId('wk1', 'e1'));
    expect(items[0].observation).toEqual(evt('e1'));
    expect(items[0].observation).not.toHaveProperty('server');
  });

  it('does not re-queue an acked duplicate whose item left the store (P3)', async () => {
    const dir = tempDir();
    const first = new SessionState(dir);
    await first.initialize();
    const second = new SessionState(dir);
    await second.initialize();
    await first.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    // Ack through the store (the delivery fold owns acking now); the mem
    // mirror follows, and the seen-set suppresses the replayed event.
    const store = (first as any).store;
    await store.acknowledgePending([scopedEventPendingId('wk1', 'e1')]);
    first.syncMemFromStore();
    await second.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    expect(second.snapshot()).toHaveLength(0);
    expect(store.readPending().items).toHaveLength(0);
  });

  it('store claims use scoped ids so a second watch is not skipped (P8)', async () => {
    const state = new SessionState(tempDir());
    await state.initialize();
    await state.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    await state.accept({server: 's', watch: 'wk2', observation: evt('e1')});
    const store = (state as any).store;
    expect(store.readPending().items.map((i: {id: string}) => i.id).sort()).toEqual(
      [scopedEventPendingId('wk1', 'e1'), scopedEventPendingId('wk2', 'e1')].sort(),
    );
  });

  it('persists configured overrides across restart (P1 wiring)', async () => {
    const dir = tempDir();
    const first = new SessionState(dir);
    await first.saveWatch({id: 'w1', server: 's', name: 'n', arguments: {}, mode: 'push', phase: 'active', status: 'active'} as any, 'cfg1');
    const second = new SessionState(dir);
    await second.initialize();
    expect(second.configuredOverrides).toEqual({cfg1: 'w1'});
  });
});
