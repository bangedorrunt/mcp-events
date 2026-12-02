import {spawn} from 'node:child_process';
import {afterEach, describe, expect, it} from 'vitest';
import {killChild, liveChildCount, reapChildren, trackChild} from './child-reap.js';

afterEach(async () => {
  await reapChildren();
});

function sleeper(): ReturnType<typeof spawn> {
  return spawn(process.execPath, ['-e', 'setInterval(() => {}, 100000)'], {
    detached: true,
    stdio: 'ignore',
  });
}

describe('child reap helper', () => {
  it('tracks a spawn and reaps what the test never kills', async () => {
    const c = trackChild(sleeper(), {group: true});
    expect(liveChildCount()).toBe(1);
    expect(await reapChildren()).toEqual([]);
    expect(c.exitCode !== null || c.signalCode !== null).toBe(true);
    expect(liveChildCount()).toBe(0);
  });

  it('leaves a properly-killed child out of the survivor list', async () => {
    const c = trackChild(sleeper(), {group: true});
    killChild(c);
    expect(await reapChildren()).toEqual([]);
    expect(c.exitCode !== null || c.signalCode !== null).toBe(true);
  });
});
