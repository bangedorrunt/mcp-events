import {mkdtempSync, readFileSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {describe, expect, it} from 'vitest';
import {readLoadMarker, writeLoadMarker} from '../src/load-marker.js';

describe('pi plugin load marker', () => {
  it('stamps the loading pid and ppid into the seat state dir', () => {
    const dir = mkdtempSync(join(tmpdir(), 'pi-mcp-marker-'));
    try {
      expect(readLoadMarker(dir)).toBeUndefined();
      const marker = {package: 'pi-mcp-events', version: '0.2.0', rev: 'abc1234'};
      writeLoadMarker(dir, marker);
      const written = JSON.parse(readFileSync(join(dir, 'load-marker.json'), 'utf8'));
      expect(written).toEqual({...marker, pid: process.pid, ppid: process.ppid});
      expect(readLoadMarker(dir)).toEqual(written);
    } finally {
      rmSync(dir, {recursive: true, force: true});
    }
  });
});
