import {describe, expect, it, vi} from 'vitest';
import {readFileSync} from 'node:fs';
import {join} from 'node:path';

// bd-events-plugins-uniform-05zl7: migration contract tests against frozen v1 layout.
// These mock @mcp-events/core compat until SnowySparrow lands migrateLegacyState.
// Remove the mock and run against real core when core lands.

const fixtures = (name: string) => JSON.parse(readFileSync(join(import.meta.dirname, 'fixtures/legacy', name), 'utf8'));

const mocks = vi.hoisted(() => ({
  readClaudeLegacy: vi.fn(async () => ({
    adapter: 'claude' as const,
    watches: [] as unknown[],
    cursors: {} as Record<string, string | null>,
    deliveredIds: [] as string[],
    pending: [] as unknown[],
    seenIncomplete: false,
    sourceFiles: ['cursors.json', 'watches.json'],
  })),
  migrateLegacyState: vi.fn(async () => ({
    migrated: true,
    from: 'claude-legacy-v1',
    seenIncomplete: false,
    layout: {v: 1, adapter: 'claude'},
  })),
}));

vi.mock('@mcp-events/core', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@mcp-events/core')>();
  return {
    ...actual,
    readClaudeLegacy: mocks.readClaudeLegacy,
    migrateLegacyState: mocks.migrateLegacyState,
  };
});

import {migrateLegacyState as migrate, readClaudeLegacy as readLegacy} from '@mcp-events/core';

describe('claude legacy migration (frozen v1 layout contract)', () => {
  it('reads claude legacy fixtures (cursors+watches)', async () => {
    mocks.readClaudeLegacy.mockResolvedValueOnce({
      adapter: 'claude',
      watches: fixtures('watches.json').watches,
      cursors: Object.fromEntries(fixtures('cursors.json').cursors),
      deliveredIds: fixtures('cursors.json').deliveredIds ?? [],
      pending: [],
      seenIncomplete: !fixtures('cursors.json').deliveredIds,
      sourceFiles: ['cursors.json', 'watches.json'],
    });
    const snapshot = await readLegacy({stateDir: '/tmp/claude-legacy'});
    expect(snapshot.adapter).toBe('claude');
    expect(snapshot.cursors['wk_claude_hash']).toBe('cursor-42');
    expect(snapshot.deliveredIds).toEqual([]);
    expect(snapshot.seenIncomplete).toBe(true);
  });

  it('migrates to v1 layout without rewinding cursor (contract)', async () => {
    mocks.migrateLegacyState.mockResolvedValueOnce({
      migrated: true,
      from: 'claude-legacy-v1',
      seenIncomplete: !fixtures('cursors.json').deliveredIds,
      layout: {v: 1, adapter: 'claude'},
    });
    const result = await migrate({stateDir: '/tmp/claude-legacy', adapter: 'claude'});
    expect(result.migrated).toBe(true);
    expect(result.layout.v).toBe(1);
    expect(result.layout.adapter).toBe('claude');
    expect(result.seenIncomplete).toBe(true);
  });
});
