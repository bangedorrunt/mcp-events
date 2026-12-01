import {mkdtempSync, readFileSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {describe, expect, it} from 'vitest';
import {readLoadMarker, writeLoadMarkerV1} from '@mcp-events/core';

describe('pi plugin load marker', () => {
  it('stamps the loading pid and ppid into the seat state dir', () => {
    const dir = mkdtempSync(join(tmpdir(), 'pi-mcp-marker-'));
    try {
      expect(readLoadMarker(dir)).toBeUndefined();
      const stamped = writeLoadMarkerV1({stateDir: dir, adapter: 'pi', rev: 'abc1234'});
      expect(stamped.v).toBe(1);
      expect(stamped.package).toBe('pi-mcp-events');
      expect(stamped.adapter).toBe('pi');
      const written = JSON.parse(readFileSync(join(dir, 'load-marker.json'), 'utf8'));
      expect(written).toEqual({...stamped});
      expect(written.pid).toBe(process.pid);
      expect(readLoadMarker(dir)?.v).toBe(1);
    } finally {
      rmSync(dir, {recursive: true, force: true});
    }
  });
});
