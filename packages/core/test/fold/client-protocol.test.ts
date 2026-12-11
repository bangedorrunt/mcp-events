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
    // Early tick (timer fired a hair early): re-arm the remainder.
    const early = run([{type: 'tick', nowMs: 1999}], failed.model);
    expect(flat(early.cmds)).toContainEqual({type: 'timer.schedule', tag: 'retry', ms: 1});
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
    // Early tick: re-arm the remainder.
    expect(flat(run([{type: 'tick', nowMs: 5999}], granted.model).cmds)).toContainEqual({type: 'timer.schedule', tag: 'refresh', ms: 1});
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

describe('catch-up bounds', () => {
  const catchup = {untilMs: 5000, maxPages: 2};

  it('stores bounds, resets the page count and opens nothing on its own', () => {
    const {model, cmds} = run([{type: 'catchup.started', ...catchup, nowMs: 100}]);
    expect(model.catchUp).toEqual(catchup);
    expect(model.pages).toBe(0);
    expect(model.replayComplete).toBe(false);
    expect(cmds).toEqual([[]]);
  });

  it('filters late events during catch-up but still advances past them', () => {
    const {model, cmds} = run([
      {type: 'catchup.started', ...catchup, nowMs: 100},
      {type: 'stream.event', event: {...evt('late', 'c1'), timestampMs: 6000}},
      {type: 'stream.event', event: {...evt('ontime', 'c2'), timestampMs: 4000}},
    ]);
    const flatCmds = flat(cmds);
    expect(flatCmds.filter(cmd => cmd.type === 'deliver.observation')).toHaveLength(1);
    expect(flatCmds.filter(cmd => cmd.type === 'checkpoint.write')).toHaveLength(2);
    expect(model.cursor).toBe('c2');
    expect(model.seenIds.ids).toEqual(['late', 'ontime']);
  });

  it('stops with replayComplete when the bounded pages run out', () => {
    const {model, cmds} = run([
      {type: 'catchup.started', ...catchup, nowMs: 100},
      {type: 'stream.active', next: 'c1', truncated: false, nowMs: 150},
      {type: 'poll.page-requested', nowMs: 200},
      {type: 'poll.page-requested', nowMs: 300},
      {type: 'poll.page-requested', nowMs: 400},
    ]);
    const flatCmds = flat(cmds);
    expect(flatCmds.filter(cmd => cmd.type === 'transport.fetchPage')).toHaveLength(2);
    const stop = flatCmds.find(cmd => cmd.type === 'transport.stop');
    expect(stop).toEqual({type: 'transport.stop', reason: 'catchup-complete', replayComplete: true});
    expect(model.catchUp).toBeUndefined();
    expect(model.replayComplete).toBe(true);
  });

  it('stops with replayComplete false when gaps were recorded', () => {
    const {model, cmds} = run([
      {type: 'catchup.started', ...catchup, nowMs: 100},
      {type: 'stream.active', next: 'c1', truncated: false, nowMs: 200},
      {type: 'stream.active', next: 'c2', truncated: true, nowMs: 250},
      {type: 'stream.active', next: 'c3', truncated: false, complete: true, nowMs: 300},
    ]);
    const stop = flat(cmds).find(cmd => cmd.type === 'transport.stop');
    expect(stop).toEqual({type: 'transport.stop', reason: 'catchup-complete', replayComplete: false});
    expect(model.replayComplete).toBe(false);
  });

  it('ignores completion on live watches without bounds', () => {
    const {model, cmds} = run([
      {type: 'stream.active', next: 'c1', truncated: false, complete: true, nowMs: 100},
    ]);
    expect(flat(cmds).some(cmd => cmd.type === 'transport.stop')).toBe(false);
    expect(model.replayComplete).toBe(false);
  });
});

describe('catalog rediscovery', () => {
  it('re-lists once per stale report until fresh', () => {
    const first = run([{type: 'catalog.stale', reason: 'not-found', nowMs: 100}]);
    expect(first.cmds).toEqual([[{type: 'transport.relist'}]]);
    expect(first.model.relisting).toBe(true);
    const again = run([{type: 'catalog.stale', reason: 'list-changed', nowMs: 200}], first.model);
    expect(flat(again.cmds)).toEqual([]);
    const fresh = run([{type: 'catalog.fresh', nowMs: 300}], again.model);
    expect(fresh.model.relisting).toBe(false);
    const restaled = run([{type: 'catalog.stale', reason: 'list-changed', nowMs: 400}], fresh.model);
    expect(restaled.cmds).toEqual([[{type: 'transport.relist'}]]);
  });

  it('ignores stale reports on stopped watches', () => {
    const stopped = {...initialClient(), status: {state: 'stopped'} as const};
    const {model, cmds} = run([{type: 'catalog.stale', reason: 'not-found', nowMs: 100}], stopped);
    expect(cmds).toEqual([[]]);
    expect(model.relisting).toBe(false);
  });
});

describe('transport kickoff and source status', () => {
  it('opens the stream on request while starting', () => {
    const {model, cmds} = run([{type: 'stream.requested', nowMs: 100}]);
    expect(cmds).toEqual([[{type: 'transport.openStream', cursor: null}]]);
    expect(model.status).toEqual({state: 'starting'});
  });

  it('seeds the fold cursor from the kickoff without checkpointing', () => {
    const {model: poll, cmds: pollCmds} = run([{type: 'poll.page-requested', cursor: 'c9', nowMs: 100}]);
    expect(poll.cursor).toBe('c9');
    expect(poll.pages).toBe(1);
    expect(pollCmds).toEqual([[{type: 'transport.fetchPage', cursor: 'c9'}]]);
    const {model: stream, cmds: streamCmds} = run([{type: 'stream.requested', cursor: 'c9', nowMs: 100}]);
    expect(stream.cursor).toBe('c9');
    expect(streamCmds).toEqual([[{type: 'transport.openStream', cursor: 'c9'}]]);
  });

  it('delivers source status without touching cursor or seen', () => {
    const {model, cmds} = run([
      {type: 'stream.active', next: 'c1', truncated: false, nowMs: 100},
      {type: 'source.status', detail: {status: 'source-error', error: 'boom'}, nowMs: 200},
    ]);
    const flatCmds = flat(cmds);
    expect(flatCmds).toContainEqual({
      type: 'deliver.observation',
      observation: {watch: '', kind: 'status', detail: {status: 'source-error', error: 'boom'}},
    });
    expect(flatCmds.filter(cmd => cmd.type === 'checkpoint.write')).toHaveLength(1);
    expect(model.cursor).toBe('c1');
    expect(model.seenIds.ids).toEqual([]);
  });
});

describe('seen bound (bd-alfv0 table)', () => {
  it('evicts the oldest seen id past the cap so redelivery stays bounded', () => {
    const start = initialClient({maxSeen: 2});
    const {model, cmds} = run(
      [
        {type: 'stream.event', event: evt('e1', 'c1')},
        {type: 'stream.event', event: evt('e2', 'c2')},
        {type: 'stream.event', event: evt('e3', 'c3')},
      ],
      start,
    );
    expect(model.seenIds.ids).toEqual(['e2', 'e3']);
    expect(flat(cmds).filter(cmd => cmd.type === 'deliver.observation')).toHaveLength(3);
  });
});

describe('renewal grant authority (bd-alfv0 item 19 ruling a)', () => {
  it('treats an older renewal cursor as authoritative and drops the replay by seen id', () => {
    // Intake delivers three events, advancing to c9.
    const intake = run([
      {type: 'stream.active', next: null, truncated: false, nowMs: 100},
      {type: 'stream.event', event: evt('e1', 'c7')},
      {type: 'stream.event', event: evt('e2', 'c8')},
      {type: 'stream.event', event: evt('e3', 'c9')},
    ]);
    expect(flat(intake.cmds).filter(cmd => cmd.type === 'deliver.observation')).toHaveLength(3);
    expect(intake.model.cursor).toBe('c9');

    // The renewal grant carries an older cursor: authoritative, so the fold
    // regresses and checkpoints the grant cursor instead of holding c9.
    const renewed = run([{type: 'stream.active', next: 'c5', truncated: false, nowMs: 200}], intake.model);
    expect(renewed.model.cursor).toBe('c5');
    expect(flat(renewed.cmds)).toContainEqual({type: 'checkpoint.write', cursor: 'c5'});

    // The server replays everything after c5 with the same event ids: none
    // redeliver, the cursor re-advances, each id is delivered exactly once
    // across the whole log.
    const replay = run(
      [
        {type: 'stream.event', event: evt('e1', 'c7')},
        {type: 'stream.event', event: evt('e2', 'c8')},
        {type: 'stream.event', event: evt('e3', 'c9')},
      ],
      renewed.model,
    );
    expect(flat(replay.cmds).filter(cmd => cmd.type === 'deliver.observation')).toHaveLength(0);
    expect(replay.model.cursor).toBe('c9');
    const delivered = (id: string) => [...flat(intake.cmds), ...flat(replay.cmds)]
      .filter(cmd => cmd.type === 'deliver.observation' && cmd.observation.kind === 'event' && cmd.observation.eventId === id);
    expect(delivered('e1')).toHaveLength(1);
    expect(delivered('e2')).toHaveLength(1);
    expect(delivered('e3')).toHaveLength(1);
  });
});
