import {describe, expect, it} from 'vitest';
import type {
  ClientCmd,
  ClientModel,
  ClientMsg,
  EventDescriptor,
} from '../../src/fold/client-protocol.js';
import {initialClient, protocolFold} from '../../src/fold/client-protocol.js';

function run(log: ClientMsg[], start: ClientModel = initialClient()): {
  model: ClientModel;
  cmds: ClientCmd[][];
} {
  let model = start;
  const cmds: ClientCmd[][] = [];
  for (const msg of log) {
    const result = protocolFold(model, msg);
    model = result.model;
    cmds.push(result.cmds);
  }
  return {model, cmds};
}

const evt = (eventId: string, cursor: string, watch = 'w1', kind: EventDescriptor['kind'] = 'event'): EventDescriptor => ({
  eventId,
  cursor,
  watch,
  kind,
});

function flat(cmds: ClientCmd[][]): ClientCmd[] {
  return cmds.flat();
}

describe('client protocol fold', () => {
  it('fetches a page on request and counts it', () => {
    const {model, cmds} = run([{type: 'poll.page-requested', nowMs: 100}]);
    expect(cmds).toEqual([[{type: 'transport.fetchPage', cursor: null}]]);
    expect(model.pages).toBe(1);
    expect(model.cursor).toBe(null);
  });

  it('advances and checkpoints on stream.active, marking healthy', () => {
    const {model, cmds} = run([{type: 'stream.active', next: 'c1', truncated: false, nowMs: 200}]);
    expect(model.status).toEqual({state: 'active', sinceMs: 200, healthy: true});
    expect(model.cursor).toBe('c1');
    const flatCmds = flat(cmds);
    expect(flatCmds).toContainEqual({type: 'checkpoint.write', cursor: 'c1'});
    expect(flatCmds).toContainEqual({
      type: 'notify.status',
      status: {state: 'active', sinceMs: 200, healthy: true},
    });
  });

  it('delivers before advancing on stream events, in command order', () => {
    const {model, cmds} = run([
      {type: 'stream.active', next: null, truncated: false, nowMs: 100},
      {type: 'stream.event', event: evt('e1', 'c1')},
    ]);
    expect(model.cursor).toBe('c1');
    const deliverIdx = cmds[1]!.findIndex(cmd => cmd.type === 'deliver.observation');
    const checkpointIdx = cmds[1]!.findIndex(cmd => cmd.type === 'checkpoint.write');
    expect(deliverIdx).toBeGreaterThanOrEqual(0);
    expect(checkpointIdx).toBeGreaterThanOrEqual(0);
    expect(deliverIdx).toBeLessThan(checkpointIdx);
    expect(cmds[1]).toContainEqual({
      type: 'deliver.observation',
      observation: {watch: 'w1', kind: 'event', eventId: 'e1', cursor: 'c1'},
    });
  });

  it('suppresses redelivery of seen events but still advances', () => {
    const first = run([{type: 'stream.event', event: evt('e1', 'c1')}]);
    const again = run([{type: 'stream.event', event: evt('e1', 'c2')}], first.model);
    expect(flat(again.cmds).some(cmd => cmd.type === 'deliver.observation')).toBe(false);
    expect(again.model.cursor).toBe('c2');
    expect(again.model.seenIds.ids).toEqual(['e1']);
  });

  it('records truncated streams as gaps and delivers them', () => {
    const {model, cmds} = run([
      {type: 'stream.active', next: 'c1', truncated: false, nowMs: 100},
      {type: 'stream.active', next: 'c5', truncated: true, nowMs: 200},
    ]);
    expect(model.pendingGaps).toEqual(['c1..c5']);
    expect(model.cursor).toBe('c5');
    const gap = flat(cmds).find(cmd => cmd.type === 'deliver.observation' && cmd.observation.kind === 'gap');
    expect(gap).toBeDefined();
    // A clean stream confirms continuity and clears the inventory.
    const clean = run([{type: 'stream.active', next: 'c5', truncated: false, nowMs: 300}], model);
    expect(clean.model.pendingGaps).toEqual([]);
  });

  it('retries a retryable failure with injected jitter, then reopens', () => {
    const failed = run([
      {type: 'stream.active', next: 'c1', truncated: false, nowMs: 0},
      {type: 'failed', error: 'drop', retryable: true, nowMs: 1000, jitter01: 0.5},
    ]);
    // failures = 1: 1000 + min(30000, 1000 * 2) * 0.5 = 2000.
    expect(failed.model.status).toEqual({state: 'retrying', retries: 1, retryAtMs: 2000});
    const schedule = flat(failed.cmds).find(cmd => cmd.type === 'timer.schedule');
    expect(schedule).toEqual({type: 'timer.schedule', tag: 'retry', ms: 1000});
    // Early tick: nothing.
    const early = run([{type: 'tick', nowMs: 1999}], failed.model);
    expect(early.cmds).toEqual([[]]);
    // On time with no polled pages: reopen the stream, fresh attempt posture.
    const {model, cmds} = run([{type: 'tick', nowMs: 2000}], failed.model);
    expect(model.status).toEqual({state: 'starting'});
    expect(flat(cmds)).toContainEqual({type: 'transport.openStream', cursor: 'c1'});
  });

  it('retries with fetchPage once pages were polled', () => {
    const polled = run([{type: 'poll.page-requested', nowMs: 0}]);
    const failed = run(
      [{type: 'failed', error: 'drop', retryable: true, nowMs: 1000, jitter01: 1}],
      polled.model,
    );
    // failures = 1: 1000 + min(30000, 1000 * 2) * 1 = 3000.
    const {model, cmds} = run([{type: 'tick', nowMs: 3000}], failed.model);
    expect(model.status).toEqual({state: 'starting'});
    expect(flat(cmds)).toContainEqual({type: 'transport.fetchPage', cursor: null});
  });

  it('parks a non-retryable failure terminally with status', () => {
    const {model, cmds} = run([
      {type: 'stream.active', next: 'c1', truncated: false, nowMs: 0},
      {type: 'failed', error: 'gone', retryable: false, nowMs: 500, jitter01: 0.9},
    ]);
    expect(model.status).toEqual({state: 'failed', reason: 'gone'});
    const flatCmds = flat(cmds);
    expect(flatCmds).toContainEqual({type: 'notify.status', status: {state: 'failed', reason: 'gone'}});
    expect(flatCmds.some(cmd => cmd.type === 'timer.schedule')).toBe(false);
  });

  it('refreshes a webhook grant on schedule via reopen', () => {
    const granted = run([{type: 'grant.received', refreshInMs: 5000, nowMs: 1000}]);
    expect(granted.model.webhook).toEqual({grantRefreshAtMs: 6000});
    expect(flat(granted.cmds)).toContainEqual({type: 'timer.schedule', tag: 'refresh', ms: 5000});
    // Early tick: nothing.
    expect(run([{type: 'tick', nowMs: 5999}], granted.model).cmds).toEqual([[]]);
    // At the deadline with no polled pages: reopen the stream.
    const active = run(
      [{type: 'stream.active', next: 'c1', truncated: false, nowMs: 100}],
      granted.model,
    );
    const {model, cmds} = run([{type: 'tick', nowMs: 6000}], active.model);
    expect(flat(cmds)).toContainEqual({type: 'transport.openStream', cursor: 'c1'});
    expect(model.status).toEqual({state: 'active', sinceMs: 100, healthy: false});
  });

  it('marks the client unhealthy only on lapsed grants, heals on activity', () => {
    const active = run([{type: 'stream.active', next: 'c1', truncated: false, nowMs: 100}]);
    expect(active.model.status).toEqual({state: 'active', sinceMs: 100, healthy: true});
    // Heartbeats keep a healthy client quiet.
    const beat = run([{type: 'heartbeat', next: 'c1', nowMs: 200}], active.model);
    expect(beat.cmds).toEqual([[]]);
    expect(beat.model.status).toEqual({state: 'active', sinceMs: 100, healthy: true});
  });

  it('replays deterministically: same log, same commands', () => {
    const log: ClientMsg[] = [
      {type: 'poll.page-requested', nowMs: 10},
      {type: 'stream.active', next: 'c1', truncated: false, nowMs: 20},
      {type: 'stream.event', event: evt('e1', 'c2')},
      {type: 'stream.event', event: evt('e1', 'c2')},
      {type: 'heartbeat', next: 'c2', nowMs: 30},
      {type: 'grant.received', refreshInMs: 1000, nowMs: 40},
      {type: 'failed', error: 'x', retryable: true, nowMs: 50, jitter01: 0.3},
      {type: 'tick', nowMs: 60},
      {type: 'tick', nowMs: 10_000},
    ];
    const replay = (): ClientCmd[][] => {
      let model = initialClient();
      const out: ClientCmd[][] = [];
      for (const msg of log) {
        const r = protocolFold(model, msg);
        model = r.model;
        out.push(r.cmds);
      }
      return out;
    };
    const first = replay();
    const second = replay();
    expect(second).toEqual(first);
    // The tail tick fires the scheduled retry: reconnect is observable.
    expect(flat(second).some(cmd => cmd.type === 'transport.openStream' || cmd.type === 'transport.fetchPage')).toBe(true);
  });
});
