import {mkdtempSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, beforeEach, describe, expect, it} from 'vitest';
import {writeRuntimePointer} from '../../src/host/ipc.js';
import {formatStatusLine, readStatusLine} from '../../src/statusline.js';

describe('statusline', () => {
  let dir: string;

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'agy-sl-'));
  });

  afterEach(() => {
    rmSync(dir, {recursive: true, force: true});
  });

  it('formats compact status lines and hides idle or dead bridge snapshots', () => {
    expect(formatStatusLine({version: 1, pid: process.pid, watching: 2, queued: 0, failing: 0, degraded: false}))
      .toBe('events: 2 watching');
    expect(formatStatusLine({version: 1, pid: process.pid, watching: 2, queued: 3, failing: 1, degraded: true}))
      .toBe('events: 2 watching · 3 queued · 1 failing · degraded');
    expect(formatStatusLine({version: 1, pid: process.pid, watching: 0, queued: 0, failing: 0, degraded: false}))
      .toBe('');
    expect(formatStatusLine({version: 1, pid: 999999, watching: 2}, () => false)).toBe('');
  });

  it('reads status.json from --data-dir or env and fails open on missing/corrupt files', () => {
    expect(readStatusLine({argv: ['--data-dir', dir]})).toBe('');

    writeFileSync(join(dir, 'status.json'), '{not-json');
    expect(readStatusLine({argv: ['--data-dir', dir]})).toBe('');

    // Valid JSON with the wrong shape fails open instead of throwing.
    writeFileSync(join(dir, 'status.json'), '[1,2,3]');
    expect(readStatusLine({argv: ['--data-dir', dir]})).toBe('');
    writeFileSync(join(dir, 'status.json'), JSON.stringify({version: 'one', watching: 'many'}));
    expect(readStatusLine({argv: ['--data-dir', dir]})).toBe('');

    writeFileSync(join(dir, 'status.json'), JSON.stringify({
      version: 1,
      updatedAt: Date.now(),
      pid: process.pid,
      watching: 1,
      queued: 4,
      failing: 0,
      degraded: false,
      conversations: {},
    }));
    expect(readStatusLine({argv: ['--data-dir', dir]})).toBe('events: 1 watching · 4 queued');
    expect(readStatusLine({env: {PLUGIN_DATA: dir}, homeDir: dir})).toBe('events: 1 watching · 4 queued');

    // Discovers status.json via live runtime.json when no explicit --data-dir or env vars are set.
    const fakeHome = join(dir, 'home');
    writeRuntimePointer({
      version: 1,
      pid: process.pid,
      dataDir: dir,
      socketPath: join(dir, 'bridge.sock'),
      statusPath: join(dir, 'status.json'),
      updatedAt: Date.now(),
    }, fakeHome);
    expect(readStatusLine({argv: [], env: {}, homeDir: fakeHome})).toBe('events: 1 watching · 4 queued');
    expect(readStatusLine({argv: [], env: {}, homeDir: fakeHome, checkPid: () => false})).toBe('');
  });
});
