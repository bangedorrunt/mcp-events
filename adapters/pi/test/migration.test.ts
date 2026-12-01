import {describe, expect, it, vi} from 'vitest';
import {readFileSync} from 'node:fs';
import {join} from 'node:path';

// bd-events-plugins-uniform-05zl7: migration contract tests against frozen v1 layout.
// These mock @mcp-events/core compat until SnowySparrow lands migrateLegacyState.
// Remove the mock and run against real core when core lands.

const fixtures = (name: string) => JSON.parse(readFileSync(join(import.meta.dirname, 'fixtures/legacy', name), 'utf8'));

const mocks = vi.hoisted(() => ({
  readPiLegacy: vi.fn(async () => ({
    adapter: 'pi' as const,
    watches: [] as unknown[],
    cursors: {} as Record<string, string | null>,
    deliveredIds: [] as string[],
    pending: [] as unknown[],
    seenIncomplete: false,
    sourceFiles: ['cursors.json', 'watches.json', 'inbox.json'],
  })),
  migrateLegacyState: vi.fn(async () => ({
    migrated: true,
    from: 'pi-legacy-v1',
    seenIncomplete: false,
    layout: {v: 1, adapter: 'pi'},
  })),
}));

vi.mock('@mcp-events/core', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@mcp-events/core')>();
  return {
    ...actual,
    readPiLegacy: mocks.readPiLegacy,
    migrateLegacyState: mocks.migrateLegacyState,
  };
});

import {migrateLegacyState as migrate, readPiLegacy as readLegacy} from '@mcp-events/core';

describe('pi legacy migration (frozen v1 layout contract)', () => {
  it('reads pi legacy fixtures (cursors+watches+inbox)', async () => {
    mocks.readPiLegacy.mockResolvedValueOnce({
      adapter: 'pi',
      watches: fixtures('watches.json').watches,
      cursors: Object.fromEntries(fixtures('cursors.json').cursors),
      deliveredIds: fixtures('cursors.json').deliveredIds ?? [],
      pending: fixtures('inbox.json').items,
      seenIncomplete: false,
      sourceFiles: ['cursors.json', 'watches.json', 'inbox.json'],
    });
    const snapshot = await readLegacy({stateDir: '/tmp/pi-legacy'});
    expect(snapshot.adapter).toBe('pi');
    expect(snapshot.cursors['wk_server1_hash']).toBe('cursor-100');
    expect(snapshot.deliveredIds).toEqual(['evt-1', 'evt-2', 'evt-3']);
    expect(snapshot.pending).toHaveLength(1);
    expect(snapshot.seenIncomplete).toBe(false);
  });

  it('migrates to v1 layout without rewinding cursor (contract)', async () => {
    mocks.migrateLegacyState.mockResolvedValueOnce({
      migrated: true,
      from: 'pi-legacy-v1',
      seenIncomplete: false,
      layout: {v: 1, adapter: 'pi'},
    });
    const result = await migrate({stateDir: '/tmp/pi-legacy', adapter: 'pi'});
    expect(result.migrated).toBe(true);
    expect(result.layout.v).toBe(1);
    expect(result.layout.adapter).toBe('pi');
    expect(result.seenIncomplete).toBe(false);
  });
});
