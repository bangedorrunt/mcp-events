import {appendFileSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync} from 'node:fs';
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
      // The first subscription handshake can outrun the fixed watchSettled
      // bound under parallel-suite load; retry a refused start.
      let burstStarted: Awaited<ReturnType<typeof bridge.start>> | undefined;
      const burstDeadline = Date.now() + 30000;
      for (;;) {
        try {
          burstStarted = await bridge.start('conv-burst', {server: 'example', name: 'example.changed', arguments: {channel: 'a'}});
          break;
        } catch (error) {
          if (!(error instanceof WatchRequestError) || Date.now() >= burstDeadline) throw error;
        }
      }
      const mgr = await bridge.requireManager('conv-burst');
      // Fill the queue without draining so the burst hits a full inbox.
      await mgr.state.accept(fill('burst-1'));
      await mgr.state.accept(fill('burst-2'));
      expect(mgr.state.size).toBe(2);
      // Drive the overflow path directly instead of via the poll loop: under
      // parallel load the runner's polls can stall for a minute, which made
      // every poll-timed variant of this test flake. The ingest path is
      // synchronous from here: with a full inbox every accept fails retryable
      // and parks in pendingRedelivery, deterministically.
      const entry = (mgr as any).watches.get(burstStarted.watch.id);
      // Raw observations (not InboxItem wrappers): deliverWithRetry takes the
      // observation itself, like the fold-ordered deliverObservation path does.
      const burstEvent = (n: number) => ({
        type: 'event' as const,
        event: {
          eventId: `burst-evt-${n}`,
          name: 'example.changed',
          timestamp: new Date().toISOString(),
          data: {channel: 'a'},
          cursor: `burst-evt-${n}`,
        },
      });
      await (mgr as any).deliverWithRetry(entry, false, burstEvent(1));
      await (mgr as any).deliverWithRetry(entry, false, burstEvent(2));
      await (mgr as any).deliverWithRetry(entry, false, burstEvent(3));
      const parkedCount = () => [...((mgr as any).pendingRedelivery as Map<string, unknown[]>).values()]
        .reduce((n, q) => n + q.length, 0);
      expect(parkedCount()).toEqual(3);
      // Drain in lockstep with the parked queue: each ack frees room and an
      // awaited flush moves parked observations into the freed room. Flush
      // and drain both write the store file, so they must never overlap: the
      // void flush fired by onChange is collapse-guarded, so awaiting an
      // explicit flush either does the work or yields to the in-flight one,
      // and the quiescence poll then waits until no flush is writing. Drains
      // run only after quiescence. No sleeps, no poll-loop timing.
      const seen = new Set<string>();
      const quiesceFlush = () =>
        expect.poll(() => ((mgr as any).flushing as Set<string>).size, {timeout: 15000, interval: 25}).toBe(0);
      const drainIds = async () => {
        const batch = await mgr.delivery.drain(100);
        expect(batch).toBeDefined();
        const ids: string[] = [];
        for (const item of batch!.events) {
          if (item.observation.type === 'event') {
            seen.add(item.observation.event.eventId);
            ids.push(item.observation.event.eventId);
          }
        }
        expect(await mgr.delivery.ack(batch!.batchId)).toBe(true);
        return ids;
      };
      const flushParked = async () => {
        await (mgr as any).flushAllPending();
        await quiesceFlush();
      };
      expect(await drainIds()).toEqual(['burst-1', 'burst-2']);
      await flushParked();
      // Room for two: the first two parked observations land, the third waits.
      expect(parkedCount()).toEqual(1);
      expect(await drainIds()).toEqual(['burst-evt-1', 'burst-evt-2']);
      await flushParked();
      // Room for the last one.
      expect(parkedCount()).toEqual(0);
      expect(await drainIds()).toEqual(['burst-evt-3']);
      expect([...seen].sort()).toEqual(['burst-1', 'burst-2', 'burst-evt-1', 'burst-evt-2', 'burst-evt-3']);
    } finally {
      await bridge.close();
    }
  }, 120_000);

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

      // Default mode selects push first, poll for poll-only event. The first
      // subscription handshake can outrun the fixed watchSettled bound under
      // parallel-suite load, so retry a refused start instead of flaking.
      let started: Awaited<ReturnType<typeof bridge.start>> | undefined;
      const startDeadline = Date.now() + 30000;
      for (;;) {
        try {
          started = await bridge.start('conv-1', {
            server: 'example',
            name: 'example.changed',
            arguments: {channel: 'a'},
          });
          break;
        } catch (error) {
          if (!(error instanceof WatchRequestError) || Date.now() >= startDeadline) throw error;
        }
      }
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

      // Failed replacement leaves original watch active and untouched. The
      // subscription may be mid-retry under load, so poll for active.
      await expect(bridge.update('conv-1', {
        id: started.watch.id,
        server: 'example',
        name: 'example.changed',
        arguments: {badField: 123},
      })).rejects.toThrow(WatchRequestError);
      await expect.poll(async () => {
        const listed = await bridge.list('conv-1');
        return listed.watches.find(w => w.id === started.watch.id)?.status;
      }, {timeout: 15000, interval: 100}).toBe('active');

      // Emit an event on channel a to advance cursor, then atomically replace push -> poll (copies cursor!).
      // Generous wait: resolves on arrival, so the bound only bites when broken.
      emitStdio('a', 10);
      const mgr = await bridge.requireManager('conv-1');
      const firstBatch = await mgr.delivery.wait(15000);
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
      const secondBatch = await mgr.delivery.wait(15000);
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
      // Start retries with a deadline: under parallel load the first
      // subscription handshake can outrun the fixed watchSettled bound and
      // the start throws while the watch is removed cleanly. Retry, don't widen sleeps.
      // No expiry at start: the 350ms guillotine used to race the handshake,
      // so a slow first poll left nothing to catch up (no cursor, replay
      // unavailable). The expiry is armed later via update, after arrival.
      let started: Awaited<ReturnType<typeof bridge.start>> | undefined;
      const startDeadline = Date.now() + 30000;
      for (;;) {
        try {
          started = await bridge.start('conv-exp', {
            server: 'example',
            name: 'example.changed',
            arguments: {channel: 'exp'},
          });
          break;
        } catch (error) {
          if (!(error instanceof WatchRequestError) || Date.now() >= startDeadline) throw error;
        }
      }
      emitStdio('exp', 1);
      const mgr = await bridge.requireManager('conv-exp');
      // Event wait for the eligible event to land while the watch is active.
      await expect.poll(() => mgr.state.size, {timeout: 15000, interval: 50}).toBeGreaterThanOrEqual(1);

      // Arm expiry in place (keeps the watch id): the pre-expiry event is
      // already queued, so the drain below cannot race the poll loop.
      const updated = await bridge.update('conv-exp', {
        id: started.watch.id,
        server: 'example',
        name: 'example.changed',
        arguments: {channel: 'exp'},
        expiresAt: Date.now() + 2000,
      });
      expect(updated.watch.id).toBe(started.watch.id);
      const expiresAt = updated.watch.expiresAt!;
      emitStdio('exp', 2, {timestamp: new Date(expiresAt + 60_000).toISOString()});

      await expect.poll(async () => {
        const listed = await bridge.list('conv-exp');
        return listed.watches.find(w => w.id === started.watch.id)?.phase;
      }, {timeout: 15000, interval: 100}).toBe('expired');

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
  }, 60000);

  it('drives watch lifecycle through the fold: starting -> running -> stopped', async () => {
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const bridge = new BridgeManager({dataDir: join(dir, 'data-fold'), envConfig: cfgPath, homeDir: join(dir, 'home')});
    try {
      const started = await bridge.start('conv-fold', {
        server: 'example',
        name: 'example.changed',
        arguments: {channel: 'a'},
      });
      const id = started.watch.id;
      const mgr = await bridge.requireManager('conv-fold');
      const interp = await mgr.delivery.supervisor();
      expect(interp?.watchModel(id)?.state).toBe('running');
      await bridge.stop('conv-fold', {id});
      expect(interp?.watchModel(id)?.state).toBe('stopped');
      const restarted = await bridge.restart('conv-fold', {id});
      expect(restarted.watch.status).toBe('active');
      expect(interp?.watchModel(id)?.state).toBe('running');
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

  it('shared seat queue: skips synthetic default record, round-robins + defer cooldown in relayNext()', async () => {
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

      // One flat store per seat: every conversation's events land in the same
      // queue, so each relay offer holds all three and releases them on defer.
      await addEvent('default', 'def-1');
      await addEvent('conv-busy', 'busy-1');
      await addEvent('conv-idle', 'idle-1');

      const first = await bridge.relayNext({waitMs: 500});
      expect(first.conversationId).toBe('conv-busy');
      expect(first.batch!.count).toBe(3);
      // Busy conversation defers -> enters cooldown, so idle conversation is served next without starvation.
      await bridge.relayAck({conversationId: first.conversationId!, batchId: first.batch!.batchId, delivered: false});

      const second = await bridge.relayNext({waitMs: 500});
      expect(second.conversationId).toBe('conv-idle');
      expect(second.batch!.count).toBe(3);
      await bridge.relayAck({conversationId: second.conversationId!, batchId: second.batch!.batchId, delivered: false});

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

  it('relayNext scan honors a frozen clock: the deadline needs no Date.now', async () => {
    const cfgPath = join(dir, 'mcp-events.json');
    writeStdioConfig(cfgPath);
    const bridge = new BridgeManager({
      dataDir: join(dir, 'data-frozen'),
      envConfig: cfgPath,
      homeDir: join(dir, 'home'),
      relayDeferCooldownMs: 50,
    });
    try {
      await bridge.requireManager('conv-frozen');
      // Freeze the host clock for the whole wait: a remaining computed from
      // Date.now would never decrease and the loop would spin past the
      // deadline. The deadline is a timer, so the wait still ends on time.
      const frozen = Date.now();
      const realNow = Date.now;
      Date.now = () => frozen;
      try {
        const idle = await bridge.relayNext({waitMs: 300});
        expect(idle.batch).toBeNull();
      } finally {
        Date.now = realNow;
      }
    } finally {
      await bridge.close();
    }
  }, 15000);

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
      const batch = await mgr.delivery.wait(30000);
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
      const first = await mgr.delivery.wait(30000);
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
      const second = await mgr.delivery.wait(30000);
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
      const batch = await mgr.delivery.wait(30000);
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
      const batch = await mgr1.delivery.wait(15000);
      expect(batch.batch?.text).toContain('evt-1');
      await mgr1.delivery.ack(batch.batch!.batchId);
      // Event wait for the ack to persist: close() flushes, but poll so a
      // loaded loop cannot reopen the second bridge before the store lands.
      await expect.poll(() => existsSync(join(bridge1.stateRoot, 'pending.json')), {timeout: 10000, interval: 50}).toBe(true);
    } finally {
      await bridge1.close();
    }

    const bridge2 = new BridgeManager({dataDir, envConfig: cfgPath, homeDir});
    try {
      await bridge2.registerSession('conv-1', {resetContinuations: true});
      const mgr2 = await bridge2.requireManager('conv-1');
      const drained = await mgr2.delivery.wait(300);
      expect(drained.batch ?? null).toBeNull();

      // Flat layout: the store lives directly in the state root, no seat dirs.
      const stateRoot = bridge2.stateRoot;
      expect(existsSync(join(stateRoot, 'load-marker.json'))).toBe(true);
      expect(existsSync(join(stateRoot, 'pending.json'))).toBe(true);
      expect(readdirSync(stateRoot).some(n => n.endsWith('.seat'))).toBe(false);
    } finally {
      await bridge2.close();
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
      // Generous first wait: resolves on arrival, so the bound only bites
      // when the event is lost. B keeps a short bound: it only pays when A won.
      const batchA = await mgrA.delivery.wait(20000);
      const mgrB = await b.requireManager('conv-B');
      const batchB = await mgrB.delivery.wait(800);

      const delivered = [batchA.batch, batchB.batch].filter(Boolean);
      expect(delivered).toHaveLength(1);
      expect(delivered[0]!.text).toContain('evt-');

      // Flat layout: one shared store directly in the seat dir, no seat subdirs.
      const files = readdirSync(seatStateDir);
      expect(files.some(n => n.endsWith('.seat'))).toBe(false);
      expect(existsSync(join(seatStateDir, 'load-marker.json'))).toBe(true);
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

      const mgrA = await a.requireManager('conv-A');
      const mgrB = await b.requireManager('conv-B');
      emitStdio('a', 1);
      emitStdio('a', 2);
      // Event wait, not a sleep: both events must be polled into the shared
      // store before draining, so the test exercises concurrent delivery
      // instead of streaming arrival. Resolves as soon as the store shows them.
      await expect.poll(() => mgrA.state.size, {timeout: 90_000, interval: 50}).toBeGreaterThanOrEqual(2);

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

  it('no seat dir -> conversations share one flat store, no seat dirs', async () => {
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
      // Event wait for the store layout to land instead of a fixed sleep.
      const stateRoot = bridge.stateRoot;
      await expect.poll(() => existsSync(join(stateRoot, 'load-marker.json')), {timeout: 10000, interval: 50}).toBe(true);
      const all = existsSync(stateRoot) ? readdirSync(stateRoot) : [];
      expect(all.some(n => n.endsWith('.seat')), `stateRoot=${stateRoot} all=${all.join(',')}`).toBe(false);
      expect(existsSync(join(stateRoot, 'load-marker.json'))).toBe(true);
    } finally {
      await bridge.close();
      if (prev === undefined) delete process.env.MCP_EVENTS_STATE_DIR;
      else process.env.MCP_EVENTS_STATE_DIR = prev;
    }
  });
});
