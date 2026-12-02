import {existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {dirname, join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {describe, expect, it} from 'vitest';
import {coreRev} from '../src/load-marker.js';
import {SessionState} from '../src/session-state.js';

const here = dirname(fileURLToPath(import.meta.url));
const dist = join(here, '..', 'dist');
const REVISION = join(dist, 'REVISION');

describe('pi load marker rev', () => {
  it('falls back to unknown with no REVISION sibling', () => {
    expect(coreRev()).toBe('unknown');
  });

  it('reads the pinned rev from the built dist sibling REVISION', async () => {
    expect(existsSync(join(dist, 'load-marker.js'))).toBe(true);
    const previous = existsSync(REVISION) ? readFileSync(REVISION, 'utf8') : undefined;
    writeFileSync(REVISION, 'rev-sentinel-pi-1\n');
    try {
      const mod = (await import(join(dist, 'load-marker.js'))) as {coreRev: () => string};
      expect(mod.coreRev()).toBe('rev-sentinel-pi-1');
    } finally {
      if (previous === undefined) rmSync(REVISION, {force: true});
      else writeFileSync(REVISION, previous);
    }
  });

  it('stamps the built rev into the single store load marker', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'pi-marker-rev-'));
    try {
      expect(existsSync(join(dir, 'state', 'load-marker.json'))).toBe(false);
      const state = new SessionState(dir);
      await state.saveWatch({id: 'w1', server: 's', name: 'n', arguments: {}, mode: 'poll', phase: 'active', status: 'active'} as any);
      const marker = JSON.parse(readFileSync(join(dir, 'state', 'load-marker.json'), 'utf8'));
      expect(marker.v).toBe(1);
      expect(marker.rev).toBe(coreRev());
      expect(marker.stateDir).toBe(join(dir, 'state'));
    } finally {
      rmSync(dir, {recursive: true, force: true});
    }
  });
});
