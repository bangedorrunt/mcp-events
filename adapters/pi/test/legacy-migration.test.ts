import {cpSync, existsSync, mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {afterEach, expect, it} from 'vitest';
import {SessionState} from '../src/session-state.js';

const dirs: string[] = [];
afterEach(() => { for (const d of dirs.splice(0)) rmSync(d, {recursive: true, force: true}); });
function tempDir() { const d = mkdtempSync(join(tmpdir(), 'pi-legacy-')); dirs.push(d); return d; }
const fixture = fileURLToPath(new URL('../../../packages/core/test/fixtures/legacy/pi', import.meta.url));

it('migrates legacy pi state on initialize: keeps cursor, no re-delivery, keeps legacy files', async () => {
  const dir = tempDir();
  cpSync(fixture, dir, {recursive: true});
  const state = new SessionState(dir);
  await state.initialize();

  expect(state.getCursor('wk_server1_hash')).toBe('cursor-100');
  expect(state.getCursor('wk_server2_hash')).toBe('cursor-200');

  // evt-pending-1 was migrated from legacy inbox; already-delivered ids must not be offered again.
  expect(state.size).toBe(1);
  await state.accept({server: 'example', watch: 'w-watch1', observation: {type: 'event', event: {eventId: 'evt-1', name: 'example.changed', timestamp: '2026-12-01T00:00:00.000Z', data: {}, cursor: 'cursor-1'}} as any});
  await state.accept({server: 'example', watch: 'w-watch1', observation: {type: 'event', event: {eventId: 'evt-2', name: 'example.changed', timestamp: '2026-12-01T00:00:00.000Z', data: {}, cursor: 'cursor-2'}} as any});
  await state.accept({server: 'example', watch: 'w-watch1', observation: {type: 'event', event: {eventId: 'evt-3', name: 'example.changed', timestamp: '2026-12-01T00:00:00.000Z', data: {}, cursor: 'cursor-3'}} as any});
  expect(state.size).toBe(1);

  for (const f of ['cursors.json', 'inbox.json', 'watches.json']) {
    expect(existsSync(join(dir, f))).toBe(true);
  }
});
