import {existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {describe, expect, it} from 'vitest';
import {coreRev} from '../src/load-marker.js';
import {SessionState} from '../src/core/session-state.js';

describe('claude load marker rev', () => {
  it('falls back to unknown with no REVISION sibling', () => {
    expect(coreRev()).toBe('unknown');
  });

  it('stamps the built rev into the single store load marker', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'claude-marker-rev-'));
    try {
      expect(existsSync(join(dir, 'state', 'load-marker.json'))).toBe(false);
      const state = new SessionState(dir);
      await state.saveWatch({id: 'w1', server: 's', name: 'n', arguments: {}, mode: 'push', phase: 'active', status: 'active'} as any);
      const markerPath = join(dir, 'state', 'load-marker.json');
      const marker = JSON.parse(readFileSync(markerPath, 'utf8'));
      expect(marker.v).toBe(1);
      expect(marker.rev).toBe(coreRev());
      expect(marker.stateDir).toBe(join(dir, 'state'));

      // Takeover: a stale marker from a dead process is rewritten by the
      // process that writes cursor state.
      writeFileSync(markerPath, JSON.stringify({v: 1, package: 'claude-mcp-events', version: '0.0.0', rev: 'old', pid: 99999999, ppid: 1}));
      await state.accept({server: 's', watch: 'w1', observation: {type: 'event', event: {eventId: 'e1', name: 'n', timestamp: '2026-01-01T00:00:00.000Z', data: {}, cursor: 'e1'}}} as any);
      const written = JSON.parse(readFileSync(markerPath, 'utf8'));
      expect(written.pid).toBe(process.pid);
      expect(written.package).toBe('claude-mcp-events');
    } finally {
      rmSync(dir, {recursive: true, force: true});
    }
  });
});
