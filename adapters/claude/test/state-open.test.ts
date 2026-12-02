import {mkdirSync, mkdtempSync, rmSync, utimesSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it} from 'vitest';
import {acquireStateLock} from '@mcp-events/core/internals';
import {statePaths} from '@mcp-events/core';
import {SessionState} from '../src/core/index.js';

const dirs: string[] = [];
afterEach(() => { for (const d of dirs.splice(0)) rmSync(d, {recursive: true, force: true}); });
function tempDir() { const d = mkdtempSync(join(tmpdir(), 'claude-state-open-')); dirs.push(d); return d; }

const event = (id: string, cursor: string) => ({
  server: 's',
  watch: 'w',
  observation: {type: 'event' as const, event: {eventId: id, name: 'test.event', timestamp: '2026-01-01T00:00:00.000Z', data: {}, cursor}},
});

describe('claude state open', () => {
  it('recovers a lock file left half-written by a killed holder instead of degrading', async () => {
    // A SIGKILL between lock-file create and payload write leaves an empty
    // lock file; once stale, core takes it over at once instead of wedging open.
    const dir = tempDir();
    const paths = statePaths(dir);
    mkdirSync(join(dir, 'locks'), {recursive: true});
    writeFileSync(paths.lock, '');
    const old = new Date(Date.now() - 60_000);
    utimesSync(paths.lock, old, old);
    const state = new SessionState(dir);
    await state.initialize();
    expect(state.mode).toBe('persistent');
    await state.accept(event('e1', 'c1'));
    expect(state.size).toBe(1);
  }, 30000);

  it('gives up promptly on a lock held by a live holder instead of hanging', async () => {
    // A live holder keeps its lease: without a retry loop there is nothing to
    // wait out, so open fails fast and degrades instead of hanging.
    const dir = tempDir();
    const first = new SessionState(dir);
    await first.initialize();
    const paths = statePaths(dir);
    const held = await acquireStateLock(paths.lock);
    try {
      const second = new SessionState(dir);
      const t0 = Date.now();
      await second.initialize();
      expect(Date.now() - t0).toBeLessThan(15000);
      expect(second.mode).toBe('degraded');
      expect(second.warning).toBeDefined();
    } finally {
      held.release();
    }
  }, 30000);

  it('degrades immediately on deterministic open failures', async () => {
    // A path that can never become a state dir must fail fast, not hang.
    const dir = tempDir();
    const file = join(dir, 'not-a-dir');
    writeFileSync(file, 'x');
    const state = new SessionState(file);
    const t0 = Date.now();
    await state.initialize();
    expect(Date.now() - t0).toBeLessThan(15000);
    expect(state.warning).toBeDefined();
  }, 30000);
});
