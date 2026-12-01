import {mkdtempSync, readFileSync, statSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {describe, expect, it} from 'vitest';
import {readLoadMarker, writeLoadMarkerV1} from '../../src/load-marker.js';

describe('writeLoadMarkerV1', () => {
  it('stamps v1 marker atomically at state/load-marker.json', () => {
    const dir = mkdtempSync(join(tmpdir(), 'mcp-events-marker-'));
    const stamped = writeLoadMarkerV1({stateDir: dir, adapter: 'pi', rev: 'test-rev'});
    expect(stamped.v).toBe(1);
    expect(stamped.package).toBe('pi-mcp-events');
    expect(stamped.adapter).toBe('pi');
    expect(stamped.rev).toBe('test-rev');
    expect(stamped.pid).toBe(process.pid);
    expect(stamped.stateDir).toBe(dir);
    expect(typeof stamped.startedAt).toBe('string');
    // version comes from the build-time define, never a runtime package.json read
    expect(typeof stamped.version).toBe('string');

    const raw = JSON.parse(readFileSync(join(dir, 'load-marker.json'), 'utf8'));
    expect(raw.v).toBe(1);
    expect(raw.pid).toBe(process.pid);
    expect(readLoadMarker(dir)?.v).toBe(1);
    // 0600 marker
    expect(statSync(join(dir, 'load-marker.json')).mode & 0o777).toBe(0o600);
  });
});
