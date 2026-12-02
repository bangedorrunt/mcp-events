import {cpSync, existsSync, mkdtempSync, readFileSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {describe, expect, it} from 'vitest';
import {migrateLegacyState, readClaudeLegacy} from '@mcp-events/core';

const fixtureDir = join(import.meta.dirname, 'fixtures/legacy');

describe('claude legacy migration (real core)', () => {
  it('reads claude legacy fixtures (cursors+watches, no durable seen ids)', () => {
    const snapshot = readClaudeLegacy(fixtureDir);
    expect(snapshot?.adapter).toBe('claude');
    expect(snapshot?.cursors?.cursors['wk_claude_hash']).toEqual({cursor: 'cursor-42', seq: 0});
    // Claude legacy keeps no durable seen ids: every restart is seen-incomplete.
    expect(snapshot?.seenIncomplete).toBe(true);
  });

  it('migrates to v1 layout without rewinding cursor', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'claude-migrate-'));
    try {
      cpSync(fixtureDir, dir, {recursive: true});
      const result = await migrateLegacyState({seatDir: dir, adapter: 'claude'});
      expect(result.migrated).toBe(true);
      expect(existsSync(join(dir, 'state', 'layout.json'))).toBe(true);
      const layout = JSON.parse(readFileSync(join(dir, 'state', 'layout.json'), 'utf8'));
      expect(layout.v).toBe(1);
      const cursors = JSON.parse(readFileSync(join(dir, 'state', 'cursors.json'), 'utf8'));
      expect(cursors.cursors['wk_claude_hash']).toEqual({cursor: 'cursor-42', seq: 0});
    } finally {
      rmSync(dir, {recursive: true, force: true});
    }
  });
});
