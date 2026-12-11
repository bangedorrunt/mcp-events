/**
 * WatchLifecycleFold: the per-watch runtime lifecycle as a pure fold
 * (Phase B step 1).
 *
 * Purifies the phase machines living incoherently in each adapter manager
 * into one deterministic transition function. Time arrives only in
 * messages (`nowMs`); randomness arrives only as injected `jitter01`
 * (the interpreter draws it and records it in the log, so replay is exact).
 *
 * Backoff policy lives in the fold as module constants and reads the
 * failure count from the state, per the plan:
 * `retryAtMs = nowMs + min(cap, base * 2^failures) * jitter01`.
 * Timer `ms` values are absolute instants for `expiry` (the arm message
 * carries no `nowMs`, so the deadline travels through unchanged) and
 * relative delays for `retry`.
 */

import type {WatchPhase, WatchStatus} from '../state/types.js';

export type WatchRuntimeState =
  | {state: 'idle'}
  | {state: 'starting'; attempt: number}
  | {state: 'running'; sinceMs: number}
  | {state: 'catchingUp'; untilMs: number}
  | {state: 'failed'; reason: string; retryable: boolean; failures: number; retryAtMs: number}
  | {state: 'stopped'}
  | {state: 'expired'; atMs: number};

export type WatchLifecycleMsg =
  | {type: 'start.requested'; nowMs: number}
  | {type: 'client.connected'; nowMs: number}
  | {type: 'catchup.needed'; untilMs: number}
  | {type: 'catchup.done'; nowMs: number}
  | {type: 'client.failed'; reason: string; retryable: boolean; nowMs: number; jitter01: number}
  | {type: 'expiry.armed'; atMs: number; nowMs: number} | {type: 'expiry.fired'; nowMs: number}
  | {type: 'stop.requested'}
  | {type: 'retry.elapsed'; nowMs: number}
  | {type: 'config.changed'};

export type WatchLifecycleCmd =
  | {type: 'client.start'} | {type: 'client.stop'}
  | {type: 'timer.schedule'; tag: 'retry' | 'expiry'; ms: number}
  | {type: 'persist.phase'; phase: WatchPhase; status: WatchStatus}
  | {type: 'notify.text'; text: string};

/** Backoff unit: first retry waits up to base (grounded on the 1s poll floor). */
export const WATCH_RETRY_BASE_MS = 1000;
/** Backoff ceiling for the exponential term (mirrors the 30s reconnect cap). */
export const WATCH_RETRY_CAP_MS = 30_000;

export function initialWatch(): WatchRuntimeState {
  return {state: 'idle'};
}

function persistFor(state: WatchRuntimeState): {phase: WatchPhase; status: WatchStatus} | undefined {
  switch (state.state) {
    case 'starting': return {phase: 'active', status: 'starting'};
    case 'running': return {phase: 'active', status: 'active'};
    case 'catchingUp': return {phase: 'catching-up', status: 'active'};
    case 'failed': return {phase: 'failed', status: state.retryable ? 'retrying' : 'failed'};
    case 'stopped': return {phase: 'stopped', status: 'stopped'};
    case 'expired': return {phase: 'expired', status: 'stopped'};
    case 'idle': return undefined;
  }
}

function persistCmd(state: WatchRuntimeState): WatchLifecycleCmd[] {
  const persisted = persistFor(state);
  return persisted === undefined ? [] : [{type: 'persist.phase', ...persisted}];
}

function retryAtMs(nowMs: number, failures: number, jitter01: number): number {
  const backoff = Math.min(WATCH_RETRY_CAP_MS, WATCH_RETRY_BASE_MS * 2 ** Math.max(0, failures));
  return nowMs + backoff * Math.max(0, Math.min(1, jitter01));
}

/** A watch with a live client attached (started, but not terminal). */
function isLive(state: WatchRuntimeState): boolean {
  return state.state === 'starting'
    || state.state === 'running'
    || state.state === 'catchingUp'
    || state.state === 'failed';
}

export function watchLifecycleFold(
  model: WatchRuntimeState,
  msg: WatchLifecycleMsg,
): {model: WatchRuntimeState; cmds: WatchLifecycleCmd[]} {
  switch (msg.type) {
    case 'start.requested': {
      if (model.state === 'starting' || model.state === 'running' || model.state === 'catchingUp') {
        return {model, cmds: []};
      }
      const attempt = model.state === 'failed' ? model.failures + 1 : 1;
      const next: WatchRuntimeState = {state: 'starting', attempt};
      return {model: next, cmds: [{type: 'client.start'}, ...persistCmd(next)]};
    }
    case 'client.connected': {
      if (model.state === 'running') return {model, cmds: []};
      if (model.state !== 'starting' && model.state !== 'failed' && model.state !== 'catchingUp') {
        return {model, cmds: []};
      }
      const next: WatchRuntimeState = {state: 'running', sinceMs: msg.nowMs};
      return {model: next, cmds: persistCmd(next)};
    }
    case 'catchup.needed': {
      if (model.state !== 'running' && model.state !== 'starting' && model.state !== 'catchingUp') {
        return {model, cmds: []};
      }
      const next: WatchRuntimeState = {state: 'catchingUp', untilMs: msg.untilMs};
      return {model: next, cmds: persistCmd(next)};
    }
    case 'catchup.done': {
      if (model.state !== 'catchingUp') return {model, cmds: []};
      const next: WatchRuntimeState = {state: 'running', sinceMs: msg.nowMs};
      return {model: next, cmds: persistCmd(next)};
    }
    case 'client.failed': {
      if (model.state === 'idle' || model.state === 'stopped' || model.state === 'expired') {
        return {model, cmds: []};
      }
      const prior = model.state === 'starting'
        ? model.attempt
        : model.state === 'failed'
          ? model.failures + 1
          : 1;
      // The attempt that just failed counts: starting.attempt was already
      // failures + 1, running/catchingUp carry a fresh count of one.
      const failures = model.state === 'starting' ? model.attempt : prior;
      const retryAt = retryAtMs(msg.nowMs, failures, msg.jitter01);
      const next: WatchRuntimeState = {
        state: 'failed',
        reason: msg.reason,
        retryable: msg.retryable,
        failures,
        retryAtMs: retryAt,
      };
      const cmds: WatchLifecycleCmd[] = [{type: 'client.stop'}, ...persistCmd(next)];
      if (msg.retryable) {
        cmds.push({type: 'timer.schedule', tag: 'retry', ms: retryAt - msg.nowMs});
      } else {
        cmds.push({type: 'notify.text', text: `watch failed: ${msg.reason}`});
      }
      return {model: next, cmds};
    }
    case 'expiry.armed': {
      if (model.state !== 'starting' && model.state !== 'running' && model.state !== 'catchingUp') {
        return {model, cmds: []};
      }
      // Relative delay like the retry timer; floored at zero so a past
        // deadline fires promptly instead of scheduling the past.
        return {model, cmds: [{type: 'timer.schedule', tag: 'expiry', ms: Math.max(0, msg.atMs - msg.nowMs)}]};
    }
    case 'expiry.fired': {
      if (model.state === 'idle' || model.state === 'stopped' || model.state === 'expired') {
        return {model, cmds: []};
      }
      const next: WatchRuntimeState = {state: 'expired', atMs: msg.nowMs};
      const cmds: WatchLifecycleCmd[] = [
        {type: 'client.stop'},
        ...persistCmd(next),
        {type: 'notify.text', text: `watch expired at ${msg.nowMs}`},
      ];
      return {model: next, cmds};
    }
    case 'stop.requested': {
      if (model.state === 'stopped' || model.state === 'expired') return {model, cmds: []};
      const next: WatchRuntimeState = {state: 'stopped'};
      const cmds: WatchLifecycleCmd[] = persistCmd(next);
      if (model.state !== 'idle') cmds.unshift({type: 'client.stop'});
      return {model: next, cmds};
    }
    case 'retry.elapsed': {
      if (model.state !== 'failed' || !model.retryable) return {model, cmds: []};
      if (msg.nowMs < model.retryAtMs) {
        return {model, cmds: [{type: 'timer.schedule', tag: 'retry', ms: model.retryAtMs - msg.nowMs}]};
      }
      const next: WatchRuntimeState = {state: 'starting', attempt: model.failures + 1};
      return {model: next, cmds: [{type: 'client.start'}, ...persistCmd(next)]};
    }
    case 'config.changed': {
      if (!isLive(model)) return {model, cmds: []};
      const next: WatchRuntimeState = {state: 'idle'};
      return {model: next, cmds: [{type: 'client.stop'}]};
    }
  }
}
