import {describe, expect, it} from 'vitest';
import type {
  WatchLifecycleCmd,
  WatchLifecycleMsg,
  WatchRuntimeState,
} from '../../src/fold/watch-lifecycle.js';
import {initialWatch, watchLifecycleFold} from '../../src/fold/watch-lifecycle.js';

function run(log: WatchLifecycleMsg[], start: WatchRuntimeState = initialWatch()): {
  model: WatchRuntimeState;
  cmds: WatchLifecycleCmd[][];
} {
  let model = start;
  const cmds: WatchLifecycleCmd[][] = [];
  for (const msg of log) {
    const result = watchLifecycleFold(model, msg);
    model = result.model;
    cmds.push(result.cmds);
  }
  return {model, cmds};
}

function last(cmds: WatchLifecycleCmd[][]): WatchLifecycleCmd[] {
  return cmds[cmds.length - 1]!;
}

describe('watch lifecycle fold', () => {
  it('starts idle watches with client.start and persists the phase', () => {
    const {model, cmds} = run([{type: 'start.requested', nowMs: 1000}]);
    expect(model).toEqual({state: 'starting', attempt: 1});
    expect(cmds).toEqual([[
      {type: 'client.start'},
      {type: 'persist.phase', phase: 'active', status: 'starting'},
    ]]);
  });

  it('moves starting to running on connect', () => {
    const {model, cmds} = run([
      {type: 'start.requested', nowMs: 1000},
      {type: 'client.connected', nowMs: 1500},
    ]);
    expect(model).toEqual({state: 'running', sinceMs: 1500});
    expect(last(cmds)).toContainEqual({type: 'persist.phase', phase: 'active', status: 'active'});
  });

  it('retries a retryable failure with jittered backoff and restarts on time', () => {
    const one = run([
      {type: 'start.requested', nowMs: 0},
      {type: 'client.failed', reason: 'boom', retryable: true, nowMs: 1000, jitter01: 0.5},
    ]);
    // failures = 1: 1000 + min(30000, 1000 * 2) * 0.5 = 2000.
    expect(one.model).toEqual({
      state: 'failed', reason: 'boom', retryable: true, failures: 1, retryAtMs: 2000,
    });
    expect(last(one.cmds)).toContainEqual({type: 'timer.schedule', tag: 'retry', ms: 1000});
    expect(last(one.cmds)).toContainEqual({type: 'client.stop'});

    // Early tick (timer fired a hair early): re-arm the remainder.
    const early = run([{type: 'retry.elapsed', nowMs: 1999}], one.model);
    expect(last(early.cmds)).toContainEqual({type: 'timer.schedule', tag: 'retry', ms: 1});
    expect(early.model).toEqual(one.model);

    // On time: a fresh attempt starts the client again.
    const {model, cmds} = run([{type: 'retry.elapsed', nowMs: 2000}], one.model);
    expect(model).toEqual({state: 'starting', attempt: 2});
    expect(last(cmds)).toContainEqual({type: 'client.start'});
  });

  it('escalates backoff across consecutive failures', () => {
    const first = run([
      {type: 'start.requested', nowMs: 0},
      {type: 'client.failed', reason: 'x', retryable: true, nowMs: 0, jitter01: 1},
    ]);
    // failures = 1: 0 + min(30000, 1000 * 2) * 1 = 2000.
    expect(first.model).toEqual(expect.objectContaining({retryAtMs: 2000}));
    const second = run(
      [{type: 'client.failed', reason: 'y', retryable: true, nowMs: 2000, jitter01: 1}],
      first.model,
    );
    // failures = 2: 2000 + min(30000, 1000 * 4) * 1 = 6000.
    expect(second.model).toEqual(expect.objectContaining({failures: 2, retryAtMs: 6000}));
  });

  it('parks a non-retryable failure terminally with a notice and no timer', () => {
    const {model, cmds} = run([
      {type: 'start.requested', nowMs: 0},
      {type: 'client.failed', reason: 'gone', retryable: false, nowMs: 500, jitter01: 0.9},
    ]);
    // The formula applies uniformly; without a timer the value is inert.
    expect(model).toEqual({state: 'failed', reason: 'gone', retryable: false, failures: 1, retryAtMs: 2300});
    const flat = cmds.flat();
    expect(flat).toContainEqual({type: 'client.stop'});
    expect(flat).toContainEqual({type: 'persist.phase', phase: 'failed', status: 'failed'});
    expect(flat).toContainEqual({type: 'notify.text', text: expect.stringContaining('gone')});
    expect(flat.some(cmd => cmd.type === 'timer.schedule')).toBe(false);
  });

  it('runs catch-up and returns to running', () => {
    const {model, cmds} = run([
      {type: 'start.requested', nowMs: 0},
      {type: 'client.connected', nowMs: 100},
      {type: 'catchup.needed', untilMs: 500},
      {type: 'catchup.done', nowMs: 450},
    ]);
    expect(model).toEqual({state: 'running', sinceMs: 450});
    expect(cmds.flat()).toContainEqual({type: 'persist.phase', phase: 'catching-up', status: 'active'});
  });

  it('arms expiry as an absolute deadline and expires on fire', () => {
    const armed = run([
      {type: 'start.requested', nowMs: 0},
      {type: 'client.connected', nowMs: 100},
      {type: 'expiry.armed', atMs: 5000, nowMs: 1000},
    ]);
    // Relative delay like the retry timer: 5000 - 1000.
    expect(last(armed.cmds)).toContainEqual({type: 'timer.schedule', tag: 'expiry', ms: 4000});
    expect(armed.model).toEqual({state: 'running', sinceMs: 100});
    // A past deadline floors at zero instead of scheduling the past.
    const past = run([{type: 'expiry.armed', atMs: 500, nowMs: 1000}], armed.model);
    expect(last(past.cmds)).toContainEqual({type: 'timer.schedule', tag: 'expiry', ms: 0});
    const {model, cmds} = run([{type: 'expiry.fired', nowMs: 5000}], armed.model);
    expect(model).toEqual({state: 'expired', atMs: 5000});
    const flat = cmds.flat();
    expect(flat).toContainEqual({type: 'client.stop'});
    expect(flat).toContainEqual({type: 'persist.phase', phase: 'expired', status: 'stopped'});
    expect(flat).toContainEqual({type: 'notify.text', text: expect.stringContaining('expired')});
  });

  it('resets to idle on config change, stopping a live watch', () => {
    const {model, cmds} = run([
      {type: 'start.requested', nowMs: 0},
      {type: 'client.connected', nowMs: 100},
      {type: 'config.changed'},
    ]);
    expect(model).toEqual({state: 'idle'});
    expect(last(cmds)).toContainEqual({type: 'client.stop'});
  });

  it('ignores stale timers after a manual restart', () => {
    const failed = run([
      {type: 'start.requested', nowMs: 0},
      {type: 'client.failed', reason: 'x', retryable: true, nowMs: 0, jitter01: 1},
    ]);
    const restarted = run([{type: 'start.requested', nowMs: 500}], failed.model);
    expect(restarted.model).toEqual({state: 'starting', attempt: 2});
    // The stale retry timer fires into starting and is ignored.
    const stale = run([{type: 'retry.elapsed', nowMs: 5000}], restarted.model);
    expect(stale.cmds).toEqual([[]]);
    expect(stale.model).toEqual(restarted.model);
  });

  it('replays deterministically: same log, same commands', () => {
    const log: WatchLifecycleMsg[] = [
      {type: 'start.requested', nowMs: 10},
      {type: 'client.connected', nowMs: 20},
      {type: 'catchup.needed', untilMs: 99},
      {type: 'client.failed', reason: 'r', retryable: true, nowMs: 30, jitter01: 0.25},
      {type: 'retry.elapsed', nowMs: 40},
      {type: 'expiry.armed', atMs: 1000, nowMs: 40},
      {type: 'stop.requested'},
    ];
    const replay = (): WatchLifecycleCmd[][] => {
      let model = initialWatch();
      const out: WatchLifecycleCmd[][] = [];
      for (const msg of log) {
        const r = watchLifecycleFold(model, msg);
        model = r.model;
        out.push(r.cmds);
      }
      return out;
    };
    expect(replay()).toEqual(replay());
  });
});
