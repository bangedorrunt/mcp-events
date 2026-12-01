import {cpSync, existsSync, mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {afterEach, expect, it} from 'vitest';
import {SessionState} from '../src/core/session-state.js';

const dirs: string[] = [];
afterEach(() => { for (const d of dirs.splice(0)) rmSync(d, {recursive: true, force: true}); });
function tempDir() { const d = mkdtempSync(join(tmpdir(), 'claude-legacy-')); dirs.push(d); return d; }
const fixture = fileURLToPath(new URL('../../../packages/core/test/fixtures/legacy/claude', import.meta.url));

it('migrates legacy claude state on initialize: keeps cursor and keeps legacy files', async () => {
  const dir = tempDir();
  cpSync(fixture, dir, {recursive: true});
  const state = new SessionState(dir);
  await state.initialize();

  expect(state.getCursor('wk_claude_hash')).toBe('cursor-42');
  expect(state.size).toBe(0);

  // No durable seen ids in claude legacy; cursor is preserved, legacy files remain.
  for (const f of ['cursors.json', 'watches.json']) {
    expect(existsSync(join(dir, f))).toBe(true);
  }
});
