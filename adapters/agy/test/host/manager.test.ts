import {createHash} from 'node:crypto';
import {appendFileSync, cpSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {Delivery} from '../../src/host/delivery.js';
import {BridgeManager, resolveConfigPath, WatchRequestError} from '../../src/host/manager.js';
import {SessionState} from '../../src/state/index.js';
import {createHttpEventsFixture} from '../fixtures/http-events-server.mjs';

const root = fileURLToPath(new URL('../..', import.meta.url));
const stdioFixture = join(root, 'test/fixtures/stdio-events-server.mjs');
const originalDeliveryLog = process.env.MCP_EVENTS_DELIVERY_LOG;

describe('BridgeManager & ConversationWatchManager', () => {
  let dir: string;
  let history: string;
  let seq: number;

  function emitStdio(channel: string, value: number, extra: {name?: string; timestamp?: string; note?: string} = {}) {
    seq++;
    appendFileSync(history, `${JSON.stringify({
      eventId: `evt-${seq}`,
      name: extra.name ?? 'example.changed',
      timestamp: extra.timestamp ?? new Date().toISOString(),
      data: {channel, value, ...(extra.note !== undefined ? {note: extra.note} : {})},
      cursor: String(seq),
    })}\n`);
  }

  function writeStdioConfig(targetPath: string, extra: Record<string, unknown> = {}) {
    mkdirSync(join(targetPath, '..'), {recursive: true});
    writeFileSync(targetPath, JSON.stringify({
      servers: {
        example: {
          transport: 'stdio',
          command: process.execPath,
          args: [stdioFixture, history],
        },
      },
      client: {heartbeatMs: 500, pollFloorMs: 30},
      ...extra,
    }));
  }

  beforeEach(() => {
    dir = realpathSync(mkdtempSync(join(tmpdir(), 'agy-mgr-')));
    history = join(dir, 'history.jsonl');
    seq = 0;
    writeFileSync(history, '');
  });

  afterEach(() => {
    if (originalDeliveryLog === undefined) delete process.env.MCP_EVENTS_DELIVERY_LOG;
    else process.env.MCP_EVENTS_DELIVERY_LOG = originalDeliveryLog;
    vi.restoreAllMocks();
    rmSync(dir, {recursive: true, force: true});
  });

  it('resolves config in priority order: MCP_EVENTS_CONFIG -> workspace .agents -> ~/.gemini/config', () => {
    const home = join(dir, 'home');
    const ws = join(dir, 'repo');
    const nested = join(ws, 'packages/sub');
    mkdirSync(nested, {recursive: true});
    const globalCfg = join(home, '.gemini/config/mcp-events.json');
    const wsCfg = join(ws, '.agents/mcp-events.json');
    const envCfg = join(dir, 'override.json');

    mkdirSync(join(globalCfg, '..'), {recursive: true});
    writeFileSync(globalCfg, '{}');
    expect(resolveConfigPath({cwd: nested, homeDir: home})).toEqual({path: globalCfg, exists: true});

    mkdirSync(join(wsCfg, '..'), {recursive: true});
    writeFileSync(wsCfg, '{}');
    expect(resolveConfigPath({cwd: nested, homeDir: home})).toEqual({path: wsCfg, exists: true});

    writeFileSync(envCfg, '{}');
    expect(resolveConfigPath({envConfig: envCfg, cwd: nested, homeDir: home})).toEqual({path: envCfg, exists: true});
  });

  it('checkpointCursor persists on change only, and retries after a failed write', async () => {
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const bridge = new BridgeManager({dataDir: join(dir, 'data-ckpt'), envConfig: cfgPath, homeDir: join(dir, 'home')});
    try {
      await bridge.registerSession('conv-ckpt', {resetContinuations: true});
      const mgr = await bridge.requireManager('conv-ckpt');
      const entry = {checkpointCursor: undefined as string | null | undefined};
      const setCursor = vi.spyOn(mgr.state, 'setCursor');

      // First write goes through and is cached.
      await (mgr as any).checkpointCursor(entry, 'w1', 'c1');
      expect(entry.checkpointCursor).toBe('c1');
      expect(setCursor).toHaveBeenCalledTimes(1);
      expect(mgr.state.getCursor('w1')).toBe('c1');

      // Same cursor is a no-op.
      await (mgr as any).checkpointCursor(entry, 'w1', 'c1');
      expect(setCursor).toHaveBeenCalledTimes(1);

      // A failed write drops the cache so the next identical cursor retries.
      setCursor.mockRejectedValueOnce(new Error('disk gone'));
      await (mgr as any).checkpointCursor(entry, 'w1', 'c2');
      expect(entry.checkpointCursor).toBeUndefined();
      await (mgr as any).checkpointCursor(entry, 'w1', 'c2');
      expect(entry.checkpointCursor).toBe('c2');
      expect(mgr.state.getCursor('w1')).toBe('c2');
    } finally {
      await bridge.close();
    }
  });

  it('adopts the orphan whose newest file (not watches.json) is latest', async () => {
    const NUL = String.fromCharCode(0);
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const dataDir = join(dir, 'data-adopt-mtime');
    const homeDir = join(dir, 'home');
    const stateRoot = join(dataDir, 'state');
    mkdirSync(stateRoot, {recursive: true});
    const watchesDoc = (id: string) => ({
      v: 1,
      watches: [{id, server: 'example', name: 'example.changed', arguments: {channel: 'a'}, mode: 'push', phase: 'active', status: 'active'}],
    });
    const cursorsDoc = {v: 1, cursors: {}};
    const pendingDoc = {v: 1, items: [], nextSeq: 0};
    const orphan1 = join(stateRoot, `${createHash('sha256').update(`${cfgPath}${NUL}orphan-1`).digest('hex')}.seat`);
    const orphan2 = join(stateRoot, `${createHash('sha256').update(`${cfgPath}${NUL}orphan-2`).digest('hex')}.seat`);
    mkdirSync(join(orphan1, 'state'), {recursive: true});
    writeFileSync(join(orphan1, 'state', 'watches.json'), JSON.stringify(watchesDoc('w-old')));
    writeFileSync(join(orphan1, 'state', 'cursors.json'), JSON.stringify(cursorsDoc));
    writeFileSync(join(orphan1, 'state', 'pending.json'), JSON.stringify(pendingDoc));
    await new Promise(r => setTimeout(r, 25));
    mkdirSync(join(orphan2, 'state'), {recursive: true});
    writeFileSync(join(orphan2, 'state', 'watches.json'), JSON.stringify(watchesDoc('w-new')));
    writeFileSync(join(orphan2, 'state', 'cursors.json'), JSON.stringify(cursorsDoc));
    writeFileSync(join(orphan2, 'state', 'pending.json'), JSON.stringify(pendingDoc));
    // Touch orphan-1's pending.json so its newest file beats orphan-2's watches.json.
    await new Promise(r => setTimeout(r, 25));
    writeFileSync(join(orphan1, 'state', 'pending.json'), JSON.stringify({...pendingDoc, nextSeq: 7}));

    const bridge = new BridgeManager({dataDir, envConfig: cfgPath, homeDir});
    try {
      await bridge.registerSession('conv-fresh', {resetContinuations: true});
      const mgr = await bridge.requireManager('conv-fresh');
      expect(mgr.watches.has('w-old')).toBe(true);
      expect(mgr.watches.has('w-new')).toBe(false);
    } finally {
      await bridge.close();
    }
  });

  it('a burst over a tiny inbox loses no events (retryable backoff, not drop)', async () => {
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const bridge = new BridgeManager({
      dataDir: join(dir, 'data-burst'),
      envConfig: cfgPath,
      homeDir: join(dir, 'home'),
      inboxLimits: {maxItems: 2},
    });
    const fill = (id: string) => ({
      server: 'example',
      watch: 'w1',
      observation: {
        type: 'event' as const,
        event: {
          eventId: id,
          name: 'example.changed',
          timestamp: new Date().toISOString(),
          data: {channel: 'a'},
          cursor: id,
        },
      },
    });
    try {
      await bridge.registerSession('conv-burst', {resetContinuations: true});
      await bridge.start('conv-burst', {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});
      const mgr = await bridge.requireManager('conv-burst');
      // Fill the queue without draining so the burst hits a full inbox.
      await mgr.state.accept(fill('burst-1'));
      await mgr.state.accept(fill('burst-2'));
      expect(mgr.state.size).toBe(2);
      emitStdio('a', 101);
      emitStdio('a', 102);
      emitStdio('a', 103);
      // Let the client poll at least once while the queue is still full: every
      // overflow accept must fail here. Pre-fix the events were dropped with a
      // notice; post-fix they back off and redeliver once there is room.
      await new Promise(r => setTimeout(r, 3000));
      const seen = new Set<string>();
      const deadline = Date.now() + 15000;
      while (seen.size < 5 && Date.now() < deadline) {
        const batch = await mgr.delivery.drain(100);
        if (batch) {
          for (const item of batch.events) {
            if (item.observation.type === 'event') seen.add(item.observation.event.eventId);
          }
          await mgr.delivery.ack(batch.batchId);
        } else {
          await new Promise(r => setTimeout(r, 50));
        }
      }
      expect([...seen].sort()).toEqual(['burst-1', 'burst-2', 'evt-1', 'evt-2', 'evt-3']);
    } finally {
      await bridge.close();
    }
  });

  it('ignores seats with malformed store files instead of crashing adoption', async () => {
    const NUL = String.fromCharCode(0);
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const dataDir = join(dir, 'data-adopt-corrupt');
    const homeDir = join(dir, 'home');
    const stateRoot = join(dataDir, 'state');
    mkdirSync(stateRoot, {recursive: true});
    const badSeat = join(stateRoot, `${createHash('sha256').update(`${cfgPath}${NUL}bad-seat`).digest('hex')}.seat`);
    mkdirSync(join(badSeat, 'state'), {recursive: true});
    // Valid JSON with wrong shapes: object instead of array, scalar instead of record.
    writeFileSync(join(badSeat, 'state', 'watches.json'), JSON.stringify({v: 1, watches: {w1: true}}));
    writeFileSync(join(badSeat, 'state', 'cursors.json'), JSON.stringify({v: 1, cursors: 42}));

    const bridge = new BridgeManager({dataDir, envConfig: cfgPath, homeDir});
    try {
      await bridge.registerSession('conv-fresh', {resetContinuations: true});
      const mgr = await bridge.requireManager('conv-fresh');
      expect(mgr.state.mode).toBe('persistent');
      // Corrupt orphan is left alone, never adopted.
      expect(existsSync(badSeat)).toBe(true);
      expect(existsSync(join(stateRoot, `${createHash('sha256').update(`${cfgPath}${NUL}conv-fresh`).digest('hex')}.seat`))).toBe(true);
    } finally {
      await bridge.close();
    }
  });

  it('no webhook config means no webhook receiver', async () => {
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const bridge = new BridgeManager({dataDir: join(dir, 'data'), envConfig: cfgPath, homeDir: join(dir, 'home')});
    try {
      const discovered = await bridge.discover('conv-1');
      expect(discovered[0]).toMatchObject({server: 'example', webhookReceiver: false});
    } finally {
      await bridge.close();
    }
  });

  it('supports start, duplicate check, expiry validation, in-place & atomic replacement update, stop, and restart', async () => {
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const bridge = new BridgeManager({dataDir: join(dir, 'data'), envConfig: cfgPath, homeDir: join(dir, 'home')});
    try {
      const discovered = await bridge.discover('conv-1');
      expect(discovered[0]).toMatchObject({server: 'example', webhookReceiver: false});

      // Rejects both durationMs and expiresAt.
      await expect(bridge.start('conv-1', {
        server: 'example',
        name: 'example.changed',
        arguments: {channel: 'a'},
        durationMs: 60_000,
        expiresAt: Date.now() + 60_000,
      })).rejects.toThrow(WatchRequestError);

      // Default mode selects push first, poll for poll-only event.
      const started = await bridge.start('conv-1', {
        server: 'example',
        name: 'example.changed',
        arguments: {channel: 'a'},
      });
      expect(started.watch).toMatchObject({status: 'active', mode: 'push', payload: 'full'});

      const pollOnly = await bridge.start('conv-1', {
        server: 'example',
        name: 'example.poll_only',
        arguments: {channel: 'p'},
        payload: 'hint',
      });
      expect(pollOnly.watch).toMatchObject({status: 'active', mode: 'poll', payload: 'hint'});

      // Duplicate active returns existing: true, unless conflicting expiry.
      const dup = await bridge.start('conv-1', {
        server: 'example',
        name: 'example.changed',
        arguments: {channel: 'a'},
      });
      expect(dup.existing).toBe(true);
      expect(dup.watch.id).toBe(started.watch.id);

      await expect(bridge.start('conv-1', {
        server: 'example',
        name: 'example.changed',
        arguments: {channel: 'a'},
        durationMs: 30_000,
      })).rejects.toThrow(/different expiry/i);

      // In-place expiry + payload update keeps watch ID.
      const exp = Date.now() + 120_000;
      const inPlace = await bridge.update('conv-1', {
        id: started.watch.id,
        server: 'example',
        name: 'example.changed',
        arguments: {channel: 'a'},
        mode: 'push',
        expiresAt: exp,
        payload: 'hint',
      });
      expect(inPlace.watch.id).toBe(started.watch.id);
      expect(inPlace.watch.expiresAt).toBe(exp);
      expect(inPlace.watch.payload).toBe('hint');

      // Failed replacement leaves original watch active and untouched.
      await expect(bridge.update('conv-1', {
        id: started.watch.id,
        server: 'example',
        name: 'example.changed',
        arguments: {badField: 123},
      })).rejects.toThrow(WatchRequestError);
      const afterFailedUpdate = await bridge.list('conv-1');
      expect(afterFailedUpdate.watches.find(w => w.id === started.watch.id)?.status).toBe('active');

      // Emit an event on channel a to advance cursor, then atomically replace push -> poll (copies cursor!).
      emitStdio('a', 10);
      const mgr = await bridge.requireManager('conv-1');
      const firstBatch = await mgr.delivery.wait(3000);
      expect(firstBatch.batch?.text).toContain('evt-1');
      expect(firstBatch.batch?.text).not.toContain('"value":10'); // hint mode active

      const replaced = await bridge.update('conv-1', {
        id: started.watch.id,
        server: 'example',
        name: 'example.changed',
        arguments: {channel: 'a'},
        mode: 'poll',
        payload: 'full',
      });
      expect(replaced.watch.id).not.toBe(started.watch.id);
      expect(replaced.watch.mode).toBe('poll');
      expect(replaced.watch.status).toBe('active');
      expect((await bridge.list('conv-1')).watches.find(w => w.id === started.watch.id)?.status).toBe('stopped');

      // Emit event 2 and verify poll watch receives only event 2 (cursor was copied!).
      emitStdio('a', 20);
      const secondBatch = await mgr.delivery.wait(3000);
      expect(secondBatch.batch?.text).toContain('"value":20');
      expect(secondBatch.batch?.text).not.toContain('evt-1');

      // Stop single watch, reject restarting running watch, restart stopped watch.
      await expect(bridge.restart('conv-1', {id: replaced.watch.id})).rejects.toThrow(/already running/i);
      await bridge.stop('conv-1', {id: replaced.watch.id});
      const restarted = await bridge.restart('conv-1', {id: replaced.watch.id});
      expect(restarted.watch.status).toBe('active');

      // Status snapshot file is written atomically and sanitized.
      const snapshot = JSON.parse(readFileSync(bridge.statusPath, 'utf8'));
      expect(snapshot.version).toBe(1);
      expect(snapshot.watching).toBeGreaterThanOrEqual(2);

      // Stop all watches when id is omitted.
      const stoppedAll = await bridge.stop('conv-1', {});
      expect('stopped' in stoppedAll ? (stoppedAll.stopped?.length ?? 0) : 0).toBeGreaterThanOrEqual(2);
    } finally {
      await bridge.close();
    }
  });

  it('handles time-bound expiry catch-up filtering events after expiresAt', async () => {
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const bridge = new BridgeManager({dataDir: join(dir, 'data'), envConfig: cfgPath, homeDir: join(dir, 'home')});
    try {
      const started = await bridge.start('conv-exp', {
        server: 'example',
        name: 'example.changed',
        arguments: {channel: 'exp'},
        durationMs: 350,
      });
      const expiresAt = started.watch.expiresAt!;
      emitStdio('exp', 1, {timestamp: new Date(expiresAt - 100).toISOString()});
      emitStdio('exp', 2, {timestamp: new Date(expiresAt + 60_000).toISOString()});

      await expect.poll(async () => {
        const listed = await bridge.list('conv-exp');
        return listed.watches.find(w => w.id === started.watch.id)?.phase;
      }, {timeout: 5000}).toBe('expired');

      const mgr = await bridge.requireManager('conv-exp');
      const drained = await mgr.delivery.drain();
      expect(drained?.text).toContain('"value":1');
      expect(drained?.text).not.toContain('"value":2');

      // Cannot restart an expired watch.
      await expect(bridge.restart('conv-exp', {id: started.watch.id})).rejects.toThrow(/expired/i);

      // stopAll() preserves already-expired phase instead of overwriting to stopped.
      await bridge.stop('conv-exp', {});
      expect((await bridge.list('conv-exp')).watches.find(w => w.id === started.watch.id)?.phase).toBe('expired');
    } finally {
      await bridge.close();
    }
  });

  it('enforces post-invocation continuation cap when workspacePaths/cwd are passed on every call', async () => {
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const bridge = new BridgeManager({dataDir: join(dir, 'data-cap'), envConfig: cfgPath, homeDir: join(dir, 'home')});
    try {
      const mgr = await bridge.requireManager('conv-cap');
      const pushEvent = async (n: number) => mgr.state.accept({
        server: 'example',
        watch: 'w1',
        observation: {
          type: 'event',
          event: {
            eventId: `cap-${n}`,
            name: 'example.changed',
            timestamp: new Date().toISOString(),
            data: {channel: 'a', value: n},
            cursor: String(n),
          },
        },
      });

      for (let i = 1; i <= 3; i++) {
        await pushEvent(i);
        const drained = await bridge.hookDrain('conv-cap', {
          hookEvent: 'post-invocation',
          workspacePaths: [dir],
          cwd: dir,
        });
        expect(drained.batch).not.toBeNull();
      }
      // 4th post-invocation in the same turn is capped even with workspacePaths/cwd present.
      await pushEvent(4);
      const capped = await bridge.hookDrain('conv-cap', {
        hookEvent: 'post-invocation',
        workspacePaths: [dir],
        cwd: dir,
      });
      expect(capped.batch).toBeNull();
      expect(capped.continuationsRemaining).toBe(0);

      // Next turn's pre-invocation resets the counter and drains event 4.
      const pre = await bridge.hookDrain('conv-cap', {
        hookEvent: 'pre-invocation',
        workspacePaths: [dir],
        cwd: dir,
      });
      expect(pre.batch?.text).toContain('cap-4');
    } finally {
      await bridge.close();
    }
  });

  it('skips synthetic default conversation and uses round-robin + defer cooldown in relayNext()', async () => {
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const bridge = new BridgeManager({
      dataDir: join(dir, 'data-rr'),
      envConfig: cfgPath,
      homeDir: join(dir, 'home'),
      relayDeferCooldownMs: 200,
    });
    try {
      const addEvent = async (convId: string, id: string) => {
        const mgr = await bridge.requireManager(convId);
        await mgr.state.accept({
          server: 'example',
          watch: 'w1',
          observation: {
            type: 'event',
            event: {
              eventId: id,
              name: 'example.changed',
              timestamp: new Date().toISOString(),
              data: {channel: 'a', value: 1},
              cursor: id,
            },
          },
        });
      };

      await addEvent('default', 'def-1');
      await addEvent('conv-busy', 'busy-1');
      await addEvent('conv-idle', 'idle-1');

      const first = await bridge.relayNext({waitMs: 500});
      expect(first.conversationId).toBe('conv-busy');
      // Busy conversation defers -> enters cooldown, so idle conversation is served next without starvation.
      await bridge.relayAck({conversationId: first.conversationId!, batchId: first.batch!.batchId, delivered: false});

      const second = await bridge.relayNext({waitMs: 500});
      expect(second.conversationId).toBe('conv-idle');
      await bridge.relayAck({conversationId: second.conversationId!, batchId: second.batch!.batchId, delivered: true});

      // After cooldown elapses, busy conversation becomes eligible again; synthetic default is never offered.
      const third = await bridge.relayNext({waitMs: 600});
      expect(third.conversationId).toBe('conv-busy');
      await bridge.relayAck({conversationId: third.conversationId!, batchId: third.batch!.batchId, delivered: true});

      const none = await bridge.relayNext({waitMs: 50});
      expect(none.batch).toBeNull();
    } finally {
      await bridge.close();
    }
  });

  it('connects to SEP-3415 Streamable HTTP fixture over SSE push and poll', async () => {
    const httpFixture = createHttpEventsFixture();
    const {url} = await httpFixture.start();
    const cfgPath = join(dir, 'http-mcp-events.json');
    writeFileSync(cfgPath, JSON.stringify({
      servers: {remote: {transport: 'http', url}},
      client: {heartbeatMs: 500, pollFloorMs: 30},
    }));
    const bridge = new BridgeManager({dataDir: join(dir, 'data-http'), envConfig: cfgPath, homeDir: join(dir, 'home')});
    try {
      const discovered = await bridge.discover('conv-http');
      expect(discovered[0]).toMatchObject({server: 'remote'});
      const pushWatch = await bridge.start('conv-http', {
        server: 'remote',
        name: 'http.changed',
        arguments: {channel: 'live'},
        mode: 'push',
      });
      expect(pushWatch.watch.status).toBe('active');
      httpFixture.emit('live', 42, {note: '</mcp-events>safe'});

      const mgr = await bridge.requireManager('conv-http');
      const batch = await mgr.delivery.wait(3000);
      expect(batch.batch?.text).toContain('"value":42');
      expect(batch.batch?.text).toContain('\\u003c/mcp-events\\u003esafe');
    } finally {
      await bridge.close();
      await httpFixture.close();
    }
  });

  it('logs accepted events only when MCP_EVENTS_DELIVERY_LOG is set', async () => {
    const logPath = join(dir, 'delivery.jsonl');
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const bridge = new BridgeManager({dataDir: join(dir, 'data-log'), envConfig: cfgPath, homeDir: join(dir, 'home')});
    try {
      process.env.MCP_EVENTS_DELIVERY_LOG = logPath;
      const started = await bridge.start('conv-log', {
        server: 'example',
        name: 'example.changed',
        arguments: {channel: 'a'},
      });
      const ts = '2026-11-27T00:00:00.000Z';
      emitStdio('a', 1, {timestamp: ts});
      const mgr = await bridge.requireManager('conv-log');
      const first = await mgr.delivery.wait(3000);
      expect(first.batch?.text).toContain('evt-1');

      const rows = readFileSync(logPath, 'utf8').trim().split('\n').map(line => JSON.parse(line));
      expect(rows).toHaveLength(1);
      expect(rows[0]).toEqual({
        ts,
        watch: started.watch.id,
        name: 'example.changed',
        event_id: 'evt-1',
        cursor: '1',
      });
      expect(rows[0]).not.toHaveProperty('data');

      delete process.env.MCP_EVENTS_DELIVERY_LOG;
      emitStdio('a', 2);
      const second = await mgr.delivery.wait(3000);
      expect(second.batch?.text).toContain('evt-2');
      expect(readFileSync(logPath, 'utf8').trim().split('\n')).toHaveLength(1);
    } finally {
      await bridge.close();
    }
  });

  it('writes the delivery row before the cursor checkpoint', async () => {
    const logPath = join(dir, 'ordering.jsonl');
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const hasRow = () => existsSync(logPath) && readFileSync(logPath, 'utf8').includes('"event_id":"evt-1"');
    const loggedAtSchedule: boolean[] = [];
    const loggedAtCheckpoint: boolean[] = [];

    let inEventAccept = false;
    const originalAccept = SessionState.prototype.accept;
    vi.spyOn(SessionState.prototype, 'accept').mockImplementation(function (this: SessionState, item) {
      inEventAccept = item.observation.type === 'event';
      return originalAccept.call(this, item);
    });
    const originalSchedule = Delivery.prototype.schedule;
    vi.spyOn(Delivery.prototype, 'schedule').mockImplementation(function (this: Delivery) {
      if (inEventAccept) {
        inEventAccept = false;
        loggedAtSchedule.push(hasRow());
      }
      return originalSchedule.call(this);
    });
    const originalSetCursor = SessionState.prototype.setCursor;
    vi.spyOn(SessionState.prototype, 'setCursor').mockImplementation(function (this: SessionState, key: string, cursor: string | null) {
      if (cursor === '1') loggedAtCheckpoint.push(hasRow());
      return originalSetCursor.call(this, key, cursor);
    });

    process.env.MCP_EVENTS_DELIVERY_LOG = logPath;
    const bridge = new BridgeManager({dataDir: join(dir, 'data-order'), envConfig: cfgPath, homeDir: join(dir, 'home')});
    try {
      await bridge.start('conv-order', {
        server: 'example',
        name: 'example.changed',
        arguments: {channel: 'a'},
      });
      emitStdio('a', 1);
      const mgr = await bridge.requireManager('conv-order');
      const batch = await mgr.delivery.wait(3000);
      expect(batch.batch?.text).toContain('evt-1');

      expect(loggedAtSchedule).toContain(true);
      expect(loggedAtCheckpoint).toContain(true);
    } finally {
      await bridge.close();
    }
  });

  it('reuses one stable state file across bridge restart with same seat env and does not replay', async () => {
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const dataDir = join(dir, 'data-restart');
    const homeDir = join(dir, 'home');

    const bridge1 = new BridgeManager({dataDir, envConfig: cfgPath, homeDir});
    try {
      await bridge1.registerSession('conv-1', {resetContinuations: true});
      await bridge1.start('conv-1', {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});
      emitStdio('a', 1);
      const mgr1 = await bridge1.requireManager('conv-1');
      const batch = await mgr1.delivery.wait(3000);
      expect(batch.batch?.text).toContain('evt-1');
      await mgr1.delivery.ack(batch.batch!.batchId);
      await new Promise(r => setTimeout(r, 50));
    } finally {
      await bridge1.close();
    }

    const bridge2 = new BridgeManager({dataDir, envConfig: cfgPath, homeDir});
    try {
      await bridge2.registerSession('conv-1', {resetContinuations: true});
      const mgr2 = await bridge2.requireManager('conv-1');
      const drained = await mgr2.delivery.wait(300);
      expect(drained.batch ?? null).toBeNull();

      const stateRoot = bridge2.stateRoot;
      const baseFiles = existsSync(stateRoot)
        ? readdirSync(stateRoot).filter(n => /^[0-9a-f]{64}\.seat$/.test(n))
        : [];
      expect(baseFiles).toHaveLength(1);
    } finally {
      await bridge2.close();
    }
  });

  it('adopts newest-cursor same-sig candidate among two orphans and tombstones the loser', async () => {
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const nul = String.fromCharCode(0);
    const homeDir = join(dir, 'home');
    const shaName = (conv: string) => `${createHash('sha256').update(`${cfgPath}${nul}${conv}`).digest('hex')}.seat`;
    const copySeatDir = (from: string, to: string) => {
      mkdirSync(to, {recursive: true});
      for (const name of readdirSync(from)) {
        if (name === 'locks') continue;
        cpSync(join(from, name), join(to, name), {recursive: true});
      }
    };

    // Two independent conversations build v1 state with the same subscription sig.
    const snap = async (dataDir: string, conv: string, values: number[]) => {
      const b = new BridgeManager({dataDir, envConfig: cfgPath, homeDir});
      try {
        await b.registerSession(conv, {resetContinuations: true});
        await b.start(conv, {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});
        for (const v of values) {
          emitStdio('a', v);
          const mgr = await b.requireManager(conv);
          const batch = await mgr.delivery.wait(3000);
          expect(batch.batch).toBeTruthy();
          await mgr.delivery.ack(batch.batch!.batchId);
          await new Promise(r => setTimeout(r, 30));
        }
        await new Promise(r => setTimeout(r, 50));
      } finally { await b.close(); }
      return join(dataDir, 'state', shaName(conv));
    };
    const snap1 = await snap(join(dir, 'data-two-a'), 'conv-a', [101]);
    const snap2 = await snap(join(dir, 'data-two-b'), 'conv-b', [201, 202]);

    // Place both as orphans in a fresh seat state dir.
    const dataDir = join(dir, 'data-two-candidates');
    const stateRoot = join(dataDir, 'state');
    mkdirSync(stateRoot, {recursive: true});
    copySeatDir(snap1, join(stateRoot, shaName('orphan-1')));
    copySeatDir(snap2, join(stateRoot, shaName('orphan-2')));

    const bridge3 = new BridgeManager({dataDir, envConfig: cfgPath, homeDir});
    try {
      await bridge3.registerSession('conv-fresh', {resetContinuations: true});
      const mgr3 = await bridge3.requireManager('conv-fresh');
      const drained = await mgr3.delivery.wait(300);
      expect(drained.batch ?? null).toBeNull();

      // Winner (higher cursor progress) renamed to the fresh conversation dir.
      expect(existsSync(join(stateRoot, shaName('conv-fresh')))).toBe(true);
      expect(existsSync(join(stateRoot, shaName('conv-fresh'), 'state', 'watches.json'))).toBe(true);
      const tombstones = readdirSync(stateRoot).filter(n => n.endsWith('.adopted'));
      expect(tombstones.length).toBeGreaterThanOrEqual(1);
    } finally {
      await bridge3.close();
    }
  });

  it('adopts across overlap restart: old bridge recreates orphan, next new conversationId still adopts without replay', async () => {
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const nul = String.fromCharCode(0);
    const dataDir = join(dir, 'data-overlap');
    const homeDir = join(dir, 'home');
    const shaName = (conv: string) => `${createHash('sha256').update(`${cfgPath}${nul}${conv}`).digest('hex')}.seat`;
    const copySeatDir = (from: string, to: string) => {
      mkdirSync(to, {recursive: true});
      for (const name of readdirSync(from)) {
        if (name === 'locks') continue;
        cpSync(join(from, name), join(to, name), {recursive: true});
      }
    };

    // Restart 1: conv-1 creates state.
    const b1 = new BridgeManager({dataDir, envConfig: cfgPath, homeDir});
    try {
      await b1.registerSession('conv-1', {resetContinuations: true});
      await b1.start('conv-1', {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});
      emitStdio('a', 1);
      const mgr = await b1.requireManager('conv-1');
      const batch = await mgr.delivery.wait(3000);
      expect(batch.batch).toBeTruthy();
      await mgr.delivery.ack(batch.batch!.batchId);
      await new Promise(r => setTimeout(r, 50));
    } finally {
      await b1.close();
    }

    const stateRoot = join(dataDir, 'state');
    // Simulate overlap: keep a copy of conv-1 state as "old bridge recreated" orphan.
    copySeatDir(join(stateRoot, shaName('conv-1')), join(stateRoot, shaName('conv-old-overlap')));

    // Restart 2: new conversationId arrives while conv-1 dir still exists (simulated overlap).
    const b2 = new BridgeManager({dataDir, envConfig: cfgPath, homeDir});
    try {
      await b2.registerSession('conv-2', {resetContinuations: true});
      const mgr2 = await b2.requireManager('conv-2');
      const drained = await mgr2.delivery.wait(300);
      expect(drained.batch ?? null).toBeNull();
      expect(existsSync(join(stateRoot, shaName('conv-2')))).toBe(true);
    } finally {
      await b2.close();
    }

    // Simulate old bridge writing again after adoption (recreates a same-sig orphan).
    const stable2 = join(stateRoot, shaName('conv-2'));
    const recreated = join(stateRoot, shaName('conv-recreated'));
    const base1 = join(stateRoot, shaName('conv-1'));
    const orphan = join(stateRoot, shaName('conv-old-overlap'));
    copySeatDir(existsSync(stable2) ? stable2 : existsSync(base1) ? base1 : orphan, recreated);

    // Restart 3: another new conversationId; should not replay despite multiple same-sig dirs.
    const b3 = new BridgeManager({dataDir, envConfig: cfgPath, homeDir});
    try {
      await b3.registerSession('conv-3', {resetContinuations: true});
      const mgr3 = await b3.requireManager('conv-3');
      const drained = await mgr3.delivery.wait(300);
      expect(drained.batch ?? null).toBeNull();
    } finally {
      await b3.close();
    }
  });


  it('seat mode: bridge B starts while A alive with same seat dir and different conversationId -> one state file, no redelivery', async () => {
    const prev = process.env.MCP_EVENTS_STATE_DIR;
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const dataDirA = join(dir, 'data-seat-a');
    const dataDirB = join(dir, 'data-seat-b');
    const homeDir = join(dir, 'home');
    const seatStateDir = join(dir, 'seat-state');
    mkdirSync(seatStateDir, {recursive: true});
    process.env.MCP_EVENTS_STATE_DIR = seatStateDir;
    const a = new BridgeManager({dataDir: dataDirA, envConfig: cfgPath, homeDir});
    const b = new BridgeManager({dataDir: dataDirB, envConfig: cfgPath, homeDir});
    try {
      await a.registerSession('conv-A', {resetContinuations: true});
      await a.start('conv-A', {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});
      await b.registerSession('conv-B', {resetContinuations: true});
      await b.start('conv-B', {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});

      emitStdio('a', 1);
      const mgrA = await a.requireManager('conv-A');
      const batchA = await mgrA.delivery.wait(1500);
      const mgrB = await b.requireManager('conv-B');
      const batchB = await mgrB.delivery.wait(800);

      const delivered = [batchA.batch, batchB.batch].filter(Boolean);
      expect(delivered).toHaveLength(1);
      expect(delivered[0]!.text).toContain('evt-');

      const files = readdirSync(seatStateDir).filter(n => /^[0-9a-f]{64}\.seat$/.test(n));
      expect(files).toHaveLength(1);
    } finally {
      await a.close();
      await b.close();
      if (prev === undefined) delete process.env.MCP_EVENTS_STATE_DIR;
      else process.env.MCP_EVENTS_STATE_DIR = prev;
    }
  }, 120_000);

  it('seat mode: concurrent deliver from A and B -> each mail once', async () => {
    const prev = process.env.MCP_EVENTS_STATE_DIR;
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const homeDir = join(dir, 'home');
    const seatStateDir = join(dir, 'seat-state-concurrent');
    mkdirSync(seatStateDir, {recursive: true});
    process.env.MCP_EVENTS_STATE_DIR = seatStateDir;
    const a = new BridgeManager({dataDir: join(dir, 'data-ca'), envConfig: cfgPath, homeDir});
    const b = new BridgeManager({dataDir: join(dir, 'data-cb'), envConfig: cfgPath, homeDir});
    try {
      await a.registerSession('conv-A', {resetContinuations: true});
      await a.start('conv-A', {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});
      await b.registerSession('conv-B', {resetContinuations: true});
      await b.start('conv-B', {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});

      emitStdio('a', 1);
      emitStdio('a', 2);
      await new Promise(r => setTimeout(r, 500));

      const mgrA = await a.requireManager('conv-A');
      const mgrB = await b.requireManager('conv-B');
      const texts: string[] = [];
      for (const mgr of [mgrA, mgrB]) {
        const drained = await mgr.delivery.wait(1500);
        if (drained.batch) texts.push(drained.batch.text);
        const drained2 = await mgr.delivery.wait(300);
        if (drained2.batch) texts.push(drained2.batch.text);
      }
      const ids = texts.join('\n').match(/evt-\d+/g) ?? [];
      const uniq = new Set(ids);
      expect(uniq.size).toBe(ids.length);
      expect(uniq.size).toBeGreaterThanOrEqual(1);
    } finally {
      await a.close();
      await b.close();
      if (prev === undefined) delete process.env.MCP_EVENTS_STATE_DIR;
      else process.env.MCP_EVENTS_STATE_DIR = prev;
    }
  }, 120_000);

  it('no seat dir -> per-conversation files as before', async () => {
    const prev = process.env.MCP_EVENTS_STATE_DIR;
    delete process.env.MCP_EVENTS_STATE_DIR;
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const dataDir = join(dir, 'data-no-seat');
    const homeDir = join(dir, 'home');
    const bridge = new BridgeManager({dataDir, envConfig: cfgPath, homeDir});
    try {
      await bridge.registerSession('conv-1', {resetContinuations: true});
      await bridge.registerSession('conv-2', {resetContinuations: true});
      await bridge.start('conv-1', {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});
      await bridge.start('conv-2', {server: 'example', name: 'example.changed', arguments: {channel: 'b'}});
      await new Promise(r => setTimeout(r, 100));
      const stateRoot = bridge.stateRoot;
      const all = existsSync(stateRoot) ? readdirSync(stateRoot) : [];
      const watchFiles = all.filter(n => /^[0-9a-f]{64}\.seat$/.test(n));
      expect(watchFiles.length, `stateRoot=${stateRoot} all=${all.join(',')}`).toBeGreaterThanOrEqual(2);
    } finally {
      await bridge.close();
      if (prev === undefined) delete process.env.MCP_EVENTS_STATE_DIR;
      else process.env.MCP_EVENTS_STATE_DIR = prev;
    }
  });
});
