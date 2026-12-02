import {cpSync, existsSync, mkdtempSync, readFileSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {describe, expect, it} from 'vitest';
import {migrateLegacyState, readPiLegacy} from '@mcp-events/core';

// Pi legacy migration against the real core compat layer (unmocked now that
// core ships migrateLegacyState): fixtures are legacy-shaped (top-level
// `version`), the store adopts v1 files into state/ without rewinding.
const fixtureDir = join(import.meta.dirname, 'fixtures/legacy');

describe('pi legacy migration (real core)', () => {
  it('reads pi legacy fixtures (cursors+watches+inbox)', () => {
    const snapshot = readPiLegacy(fixtureDir);
    expect(snapshot?.adapter).toBe('pi');
    expect(snapshot?.cursors?.cursors['wk_server1_hash']).toEqual({cursor: 'cursor-100', seq: 0});
    expect(snapshot?.seen?.ids).toEqual(expect.arrayContaining(['evt-1', 'evt-2', 'evt-3']));
    expect(snapshot?.pending?.items).toHaveLength(1);
    expect(snapshot?.seenIncomplete).toBe(false);
  });

  it('migrates to v1 layout without rewinding cursor', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'pi-migrate-'));
    try {
      cpSync(fixtureDir, dir, {recursive: true});
      const result = await migrateLegacyState({seatDir: dir, adapter: 'pi'});
      expect(result.migrated).toBe(true);
      expect(existsSync(join(dir, 'state', 'layout.json'))).toBe(true);
      const layout = JSON.parse(readFileSync(join(dir, 'state', 'layout.json'), 'utf8'));
      expect(layout.v).toBe(1);
      const cursors = JSON.parse(readFileSync(join(dir, 'state', 'cursors.json'), 'utf8'));
      expect(cursors.cursors['wk_server1_hash']).toEqual({cursor: 'cursor-100', seq: 0});
    } finally {
      rmSync(dir, {recursive: true, force: true});
    }
  });
});
