import {mkdtempSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {describe, expect, it} from 'vitest';
import {coreRev, readLoadMarker} from '../src/load-marker.js';

describe('claude bridge load marker', () => {
  it('reads back a stamped v1 marker', () => {
    const dir = mkdtempSync(join(tmpdir(), 'claude-mcp-marker-'));
    try {
      expect(readLoadMarker(dir)).toBeUndefined();
      const stamped = {
        v: 1, package: 'claude-mcp-events', version: '0.0.0', rev: 'abc1234',
        adapter: 'claude', pid: process.pid, ppid: process.pid,
        startedAt: new Date().toISOString(), stateDir: dir,
      };
      writeFileSync(join(dir, 'load-marker.json'), JSON.stringify(stamped));
      expect(readLoadMarker(dir)).toEqual(stamped);
    } finally {
      rmSync(dir, {recursive: true, force: true});
    }
  });

  it('falls back to unknown with no REVISION sibling', () => {
    expect(coreRev()).toBe('unknown');
  });
});
