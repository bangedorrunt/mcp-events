import {mkdtempSync, rmSync, readFileSync, mkdirSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fork} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {dirname} from 'node:path';
import {describe, expect, it, afterEach} from 'vitest';
import {openStateStore} from '../../src/index.js';
import {createSeenSet, acquireStateLock, statePaths, storeDirForSeat} from '../../src/internals.js';

const dirs: string[] = [];
function tempDir() {
  const d = mkdtempSync(join(tmpdir(), 'mcp-events-state-'));
  dirs.push(d);
  return d;
}
afterEach(() => { for (const d of dirs.splice(0)) rmSync(d, {recursive: true, force: true}); });

describe('seen set', () => {
  it('is bounded FIFO and dedupes', () => {
    const seen = createSeenSet(3, ['a', 'b']);
    expect(seen.has('a')).toBe(true);
    expect(seen.mark('a')).toBe(false);
    expect(seen.mark('c')).toBe(true);
    expect(seen.mark('d')).toBe(true); // evicts a
    expect(seen.has('a')).toBe(false);
    expect(seen.has('b')).toBe(true);
    expect(seen.ids()).toEqual(['b', 'c', 'd']);
    expect(seen.toJSON()).toEqual({v: 1, max: 3, ids: ['b', 'c', 'd']});
  });
});

describe('state lock', () => {
  it('acquires and releases', async () => {
    const dir = tempDir();
    const lockPath = join(dir, 'locks', 'state.lock');
    const h = await acquireStateLock(lockPath, {timeoutMs: 200, pollMs: 10});
    await expect(acquireStateLock(lockPath, {timeoutMs: 50, pollMs: 10})).rejects.toThrow(/StateLockTimeout/);
    h.release();
    const h2 = await acquireStateLock(lockPath, {timeoutMs: 200, pollMs: 10});
    h2.release();
  });

  it('takes over stale lock from dead pid', async () => {
    const dir = tempDir();
    const lockPath = join(dir, 'locks', 'state.lock');
    mkdirSync(join(dir, 'locks'), {recursive: true});
    writeFileSync(lockPath, JSON.stringify({pid: 99999999, ts: Date.now() - 60_000}) + '\n');
    const h = await acquireStateLock(lockPath, {timeoutMs: 200, pollMs: 10, staleAfterMs: 30_000});
    h.release();
  });

  it('two contenders in one process: second waits then acquires without timeout', async () => {
    const dir = tempDir();
    const lockPath = join(dir, 'locks', 'state.lock');
    const h1 = await acquireStateLock(lockPath, {timeoutMs: 200, pollMs: 10});
    let acquired2 = false;
    const p2 = acquireStateLock(lockPath, {timeoutMs: 1000, pollMs: 10}).then(h2 => { acquired2 = true; return h2; });
    await new Promise(r => setTimeout(r, 60));
    expect(acquired2).toBe(false);
    h1.release();
    const h2 = await p2;
    expect(acquired2).toBe(true);
    h2.release();
  });

  it('staleness follows the injected clock, not Date.now', async () => {
    // C6: a pid-less record ages against the injected clock. Old code read
    // Date.now directly and saw a fresh record where the injected clock sees
    // an hour-old one.
    const dir = tempDir();
    const lockPath = join(dir, 'locks', 'state.lock');
    mkdirSync(join(dir, 'locks'), {recursive: true});
    writeFileSync(lockPath, JSON.stringify({ts: Date.now()}) + '\n');
    const h = await acquireStateLock(lockPath, {
      timeoutMs: 500, pollMs: 10, staleAfterMs: 30_000, heartbeatMs: 0,
      now: () => Date.now() + 3_600_000,
    });
    h.release();
  });

  it('a live holder never loses the lock by age', async () => {
    // C4: a slow fsync or long migration holds the lock past the stale
    // horizon. Old code treated a live pid as stale by age and handed the
    // lock to a contender mid-write (two writers); now the contender waits.
    const dir = tempDir();
    const lockPath = join(dir, 'locks', 'state.lock');
    const h = await acquireStateLock(lockPath, {timeoutMs: 200, pollMs: 10, staleAfterMs: 120, heartbeatMs: 0});
    try {
      await new Promise(r => setTimeout(r, 300));
      await expect(acquireStateLock(lockPath, {timeoutMs: 120, pollMs: 10, staleAfterMs: 120})).rejects.toThrow(/StateLockTimeout/);
    } finally {
      h.release();
    }
    const h2 = await acquireStateLock(lockPath, {timeoutMs: 200, pollMs: 10});
    h2.release();
  });

  it('the holder heartbeats its timestamp', async () => {
    const dir = tempDir();
    const lockPath = join(dir, 'locks', 'state.lock');
    const h = await acquireStateLock(lockPath, {timeoutMs: 200, pollMs: 10, heartbeatMs: 20});
    try {
      const before = JSON.parse(readFileSync(lockPath, 'utf8')).ts;
      await new Promise(r => setTimeout(r, 100));
      const after = JSON.parse(readFileSync(lockPath, 'utf8')).ts;
      expect(after).toBeGreaterThan(before);
    } finally {
      h.release();
    }
  });

  it('takeover never unlinks a fresh lock published after the stale observation', async () => {
    // C3: the takeover decision is made on one observed record. A lock
    // published between that observation and the rename (simulated here by a
    // fresh live record over a stale empty file) must be put back, not
    // unlinked — otherwise two processes believe they hold the lock.
    const dir = tempDir();
    const lockPath = join(dir, 'locks', 'state.lock');
    mkdirSync(join(dir, 'locks'), {recursive: true});
    writeFileSync(lockPath, '');
    const live = {pid: process.pid, ts: Date.now(), token: 'live-holder', purpose: 'state-mutation'};
    await expect(acquireStateLock(lockPath, {
      timeoutMs: 120, pollMs: 10, staleAfterMs: 30_000,
      _beforeTakeoverRename: () => { writeFileSync(lockPath, JSON.stringify(live) + '\n'); },
    })).rejects.toThrow(/StateLockTimeout/);
    const cur = JSON.parse(readFileSync(lockPath, 'utf8'));
    expect(cur.token).toBe('live-holder');
    expect(cur.pid).toBe(process.pid);
  });

  it('takeover mismatch puts live holder lock back at path', async () => {
    const dir = tempDir();
    const lockPath = join(dir, 'locks', 'state.lock');
    mkdirSync(join(dir, 'locks'), {recursive: true});
    // stale lock that will look stale
    writeFileSync(lockPath, JSON.stringify({pid: 99999999, ts: Date.now() - 60_000, token: 'stale'}) + '\n');
    const live = {pid: process.pid, ts: Date.now(), token: 'live-holder', purpose: 'state-mutation'};
    await expect(acquireStateLock(lockPath, {
      timeoutMs: 120, pollMs: 10, staleAfterMs: 30_000,
      _beforeTakeoverRename: () => { writeFileSync(lockPath, JSON.stringify(live) + '\n'); },
    })).rejects.toThrow(/StateLockTimeout/);
    const cur = JSON.parse(readFileSync(lockPath, 'utf8'));
    expect(cur.token).toBe('live-holder');
    expect(cur.pid).toBe(process.pid);
  });

  it('restart is immediate after a kill leaves an empty lock file', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    // Simulate SIGKILL between lock create and owner-record write: atomic
    // creation (temp + link) means new code never leaves this state, but a
    // legacy half-written lock must not stall restart to the stale horizon.
    writeFileSync(statePaths(storeDirForSeat(dir)).lock, '');
    const t0 = Date.now();
    const restarted = openStateStore({seatDir: dir, adapter: 'pi'});
    await restarted.initialize();
    expect(Date.now() - t0).toBeLessThan(10_000);
  });
});

describe('StateStore', () => {
  it('initializes layout and canonical files', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    const layout = store.readLayout();
    expect(layout?.v).toBe(1);
    expect(layout?.adapter).toBe('pi');
    expect(store.readSeen()).toEqual({v: 1, max: 8192, ids: []});
    expect(store.readCursors()).toEqual({v: 1, cursors: {}});
    expect(store.readPending()).toEqual({v: 1, items: [], nextSeq: 0});
  });

  it('storeBeforeAck is durable and dedupes by seen', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'agy'});
    await store.initialize();
    const r1 = await store.storeBeforeAck({
      watchKey: 'w1',
      seenEventId: 'e1',
      observation: {type: 'event', event: {eventId: 'e1', name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}},
      cursor: 'c1',
    });
    expect(r1).toEqual({accepted: true, duplicate: false, itemId: 'event:["w1","e1"]'});
    // persisted on disk
    const paths = statePaths(storeDirForSeat(dir));
    const seen = JSON.parse(readFileSync(paths.seen, 'utf8'));
    expect(seen.ids).toContain('["w1","e1"]');
    expect(seen.ids).not.toContain('e1');
    const pending = JSON.parse(readFileSync(paths.pending, 'utf8'));
    expect(pending.items[0]!.id).toBe('event:["w1","e1"]');
    const cursors = JSON.parse(readFileSync(paths.cursors, 'utf8'));
    expect(cursors.cursors.w1.cursor).toBe('c1');
    expect(typeof cursors.cursors.w1.seq).toBe('number');

    const r2 = await store.storeBeforeAck({
      watchKey: 'w1',
      seenEventId: 'e1',
      observation: {type: 'event', event: {eventId: 'e1', name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}},
      cursor: 'c1',
    });
    expect(r2.duplicate).toBe(true);
    expect(r2.accepted).toBe(false);
  });

  it('crash between store and ack leaves durable pending/seen/cursor', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'opencode'});
    await store.initialize();
    await store.storeBeforeAck({
      watchKey: 'w1', seenEventId: 'e1', cursor: 'c1',
      observation: {type: 'event', event: {eventId: 'e1', name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}},
    });
    // simulate crash: no acknowledge, open new store
    const store2 = openStateStore({seatDir: dir, adapter: 'opencode'});
    await store2.initialize();
    expect(store2.hasDelivered('e1')).toBe(true);
    expect(store2.getCursor('w1')).toBe('c1');
    expect(store2.readPending().items.map(i => i.id)).toEqual(['event:["w1","e1"]']);
    // replay same event => duplicate
    const r = await store2.storeBeforeAck({
      watchKey: 'w1', seenEventId: 'e1', cursor: 'c1',
      observation: {type: 'event', event: {eventId: 'e1', name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}},
    });
    expect(r.duplicate).toBe(true);
  });

  it('two processes on one seat dir: exactly one non-duplicate storeBeforeAck', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'agy'});
    await store.initialize();
    const worker = join(dirname(fileURLToPath(import.meta.url)), 'two-process-worker.mjs');
    const run = (id: string) => new Promise<any>((resolve, reject) => {
      const child = fork(worker, [dir, id], {stdio: ['ignore', 'pipe', 'pipe', 'ipc']});
      let out = ''; let err = '';
      child.stdout?.on('data', d => out += d);
      child.stderr?.on('data', d => err += d);
      child.on('error', reject);
      child.on('exit', code => {
        if (code !== 0) return reject(new Error(`worker ${id} exit ${code}: ${err}\n${out}`));
        try { resolve(JSON.parse(out.trim())); } catch (e) { reject(new Error(`bad worker output: ${out}\n${err}`)); }
      });
    });
    const [a, b] = await Promise.all([run('A'), run('B')]);
    const results = [a, b];
    expect(results.filter(r => r.accepted && !r.duplicate)).toHaveLength(1);
    expect(results.filter(r => r.duplicate)).toHaveLength(1);
    const final = openStateStore({seatDir: dir, adapter: 'agy'});
    await final.initialize();
    expect(final.hasDelivered('e1')).toBe(true);
    expect(final.readPending().items.filter(i => i.id === 'event:["w1","e1"]')).toHaveLength(1);
  });

  it('crash between seen and cursor writes: restart+ack gives cursor == item.cursor', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    // simulate: seen+pending persisted with prevCursor/cursor, but cursor file not advanced
    const paths = statePaths(storeDirForSeat(dir));
    writeFileSync(paths.seen, JSON.stringify({v:1,max:8192,ids:['e1']})+'\n');
    writeFileSync(paths.pending, JSON.stringify({v:1,nextSeq:1,items:[{
      id:'event:["w1","e1"]', watchKey:'w1',
      observation:{type:'event',event:{eventId:'e1',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{}}},
      enqueuedAt:'2026-01-01T00:00:00Z', seq:0, cursor:'c1'
    }]})+'\n');
    writeFileSync(paths.cursors, JSON.stringify({v:1,cursors:{}})+'\n');
    const restarted = openStateStore({seatDir: dir, adapter: 'pi'});
    await restarted.initialize();
    expect(restarted.getCursor('w1')).toBe('c1');
    await restarted.acknowledgePending(['event:["w1","e1"]']);
    expect(restarted.getCursor('w1')).toBe('c1');
  });

  it('two pending items acked out of order never move cursor back', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    await store.storeBeforeAck({
      watchKey:'w1', seenEventId:'e1', cursor:'c1',
      observation:{type:'event',event:{eventId:'e1',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{}}},
    });
    await store.storeBeforeAck({
      watchKey:'w1', seenEventId:'e2', cursor:'c2',
      observation:{type:'event',event:{eventId:'e2',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{}}},
    });
    expect(store.getCursor('w1')).toBe('c2');
    // ack older first (out of order) - should not move cursor back
    await store.acknowledgePending(['event:["w1","e1"]']);
    expect(store.getCursor('w1')).toBe('c2');
    await store.acknowledgePending(['event:["w1","e2"]']);
    expect(store.getCursor('w1')).toBe('c2');
  });

  it('out-of-order ack after crash window never strands or rewinds cursor', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    const paths = statePaths(storeDirForSeat(dir));
    // crash window: seen+pending persisted, cursor writes lagged (cursors still at seq0/c1)
    writeFileSync(paths.seen, JSON.stringify({v:1,max:8192,ids:['e1','e2','e3']})+'\n');
    writeFileSync(paths.pending, JSON.stringify({v:1,nextSeq:3,items:[
      {id:'event:["w1","e1"]',watchKey:'w1',seq:0,cursor:'c1',observation:{type:'event',event:{eventId:'e1',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{}}},enqueuedAt:'2026-01-01T00:00:00Z'},
      {id:'event:["w1","e2"]',watchKey:'w1',seq:1,cursor:'c2',observation:{type:'event',event:{eventId:'e2',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{}}},enqueuedAt:'2026-01-01T00:00:00Z'},
      {id:'event:["w1","e3"]',watchKey:'w1',seq:2,cursor:'c3',observation:{type:'event',event:{eventId:'e3',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{}}},enqueuedAt:'2026-01-01T00:00:00Z'},
    ]})+'\n');
    writeFileSync(paths.cursors, JSON.stringify({v:1,cursors:{w1:{cursor:'c1',seq:0}}})+'\n');
    const restarted = openStateStore({seatDir: dir, adapter: 'pi'});
    await restarted.initialize();
    expect(restarted.getCursor('w1')).toBe('c3');
    // ack out of order: middle, last, first
    await restarted.acknowledgePending(['event:["w1","e2"]']);
    expect(restarted.getCursor('w1')).toBe('c3');
    await restarted.acknowledgePending(['event:["w1","e3"]']);
    expect(restarted.getCursor('w1')).toBe('c3');
    await restarted.acknowledgePending(['event:["w1","e1"]']);
    expect(restarted.getCursor('w1')).toBe('c3');
  });

  it('claimPending gives disjoint items across two processes', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'agy'});
    await store.initialize();
    await store.storeBeforeAck({watchKey:'w1',seenEventId:'e1',cursor:'c1',observation:{type:'event',event:{eventId:'e1',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{}}}});
    await store.storeBeforeAck({watchKey:'w1',seenEventId:'e2',cursor:'c2',observation:{type:'event',event:{eventId:'e2',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{}}}});
    await store.storeBeforeAck({watchKey:'w1',seenEventId:'e3',cursor:'c3',observation:{type:'event',event:{eventId:'e3',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{}}}});
    await store.storeBeforeAck({watchKey:'w1',seenEventId:'e4',cursor:'c4',observation:{type:'event',event:{eventId:'e4',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{}}}});
    const worker = join(dirname(fileURLToPath(import.meta.url)), 'two-process-claim-worker.mjs');
    const run = (owner: string) => new Promise<string[]>((resolve, reject) => {
      const child = fork(worker, [dir, owner], {stdio: ['ignore', 'pipe', 'pipe', 'ipc']});
      let out = ''; let err = '';
      child.stdout?.on('data', d => out += d);
      child.stderr?.on('data', d => err += d);
      child.on('error', reject);
      child.on('exit', code => {
        if (code !== 0) return reject(new Error(`worker ${owner} exit ${code}: ${err}\n${out}`));
        try { resolve(JSON.parse(out.trim())); } catch (e) { reject(new Error(`bad worker output: ${out}\n${err}`)); }
      });
    });
    const runHold = (owner: string) => {
      const child = fork(worker, [dir, owner], {stdio: ['pipe', 'pipe', 'pipe', 'ipc']});
      let out = ''; let err = '';
      child.stdout?.on('data', d => out += d);
      child.stderr?.on('data', d => err += d);
      const result = new Promise<string[]>((resolve, reject) => {
        child.on('error', reject);
        child.on('exit', code => { if (code !== 0 && out.trim() === '') reject(new Error(`worker ${owner} exit ${code}: ${err}`)); });
        // resolve when we get a line
        const check = () => { const line = out.split('\n').find(l => l.startsWith('[')); if (line) { try { resolve(JSON.parse(line)); } catch {} } };
        child.stdout?.on('data', check);
      });
      return {child, result};
    };
    const A = runHold('A');
    const B = runHold('B');
    const [a, b] = await Promise.all([A.result, B.result]);
    try {
      expect(a.length + b.length).toBeLessThanOrEqual(4);
      expect(new Set([...a, ...b]).size).toBe(a.length + b.length);
      // with 4 items and max 10, one should get 4, other 0 (or split if timing differs) - but never overlap
      expect(new Set([...a, ...b]).size).toBe(4);
    } finally {
      A.child.stdin?.end(); B.child.stdin?.end();
      A.child.kill(); B.child.kill();
    }
  });

  it('dead owner claim is released and items redeliver once', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    await store.storeBeforeAck({watchKey:'w1',seenEventId:'e1',cursor:'c1',observation:{type:'event',event:{eventId:'e1',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{}}}});
    const paths = statePaths(storeDirForSeat(dir));
    // simulate dead owner claim
    const pending = JSON.parse(readFileSync(paths.pending, 'utf8'));
    pending.inflight = {id:'claim-dead', owner:'dead', pid:99999999, itemIds:['event:["w1","e1"]'], claimedAt:new Date(Date.now()-60_000).toISOString()};
    writeFileSync(paths.pending, JSON.stringify(pending)+'\n');
    const restarted = openStateStore({seatDir: dir, adapter: 'pi'});
    await restarted.initialize();
    const claimed = await restarted.claimPending({owner:'live', max:10, ceilingMs:30_000});
    expect(claimed.map(i => i.id)).toEqual(['event:["w1","e1"]']);
  });

  it('three claimers in turn: no item returned twice while owner lives', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    for (let i = 1; i <= 5; i++) {
      await store.storeBeforeAck({watchKey:'w1',seenEventId:`e${i}`,cursor:`c${i}`,observation:{type:'event',event:{eventId:`e${i}`,name:'n',timestamp:'2026-01-01T00:00:00Z',data:{}}}});
    }
    const a = await store.claimPending({owner:'A', max:2});
    const b = await store.claimPending({owner:'B', max:2});
    const c = await store.claimPending({owner:'C', max:2});
    const all = [...a, ...b, ...c].map(i => i.id);
    expect(all.length).toBe(5);
    expect(new Set(all).size).toBe(5);
    // A still lives (this process), so reclaim attempt gets nothing
    const d = await store.claimPending({owner:'D', max:2});
    expect(d).toEqual([]);
  });

  it('renewClaim keeps a long-lived claim from ceiling expiry, but not after it lapses', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    await store.storeBeforeAck({watchKey:'w1',seenEventId:'e1',cursor:'c1',observation:{type:'event',event:{eventId:'e1',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{}}}});
    const claimed = await store.claimPending({owner:'A', max:1, ceilingMs:10*60_000});
    expect(claimed.map(i=>i.id)).toEqual(['event:["w1","e1"]']);
    // Age it near but inside the ceiling, then renew: the lease extends.
    const paths = statePaths(storeDirForSeat(dir));
    const pending = JSON.parse(readFileSync(paths.pending, 'utf8'));
    pending.inflight[0]!.claimedAt = new Date(Date.now() - 9*60_000).toISOString();
    writeFileSync(paths.pending, JSON.stringify(pending)+'\n');
    const store2 = openStateStore({seatDir: dir, adapter: 'pi'});
    await store2.initialize();
    const liveId = store2.readPending().inflight![0]!.id;
    await store2.renewClaim('A', liveId);
    // A fresh claim cannot take items of a live renewed claim.
    const other = await store2.claimPending({owner:'B', max:1, ceilingMs:10*60_000});
    expect(other).toEqual([]);
    // Renewing a lapsed claim throws instead of silently extending it; the
    // items stay reclaimable.
    const pending2 = JSON.parse(readFileSync(paths.pending, 'utf8'));
    pending2.inflight[0]!.claimedAt = new Date(Date.now() - 11*60_000).toISOString();
    writeFileSync(paths.pending, JSON.stringify(pending2)+'\n');
    const store3 = openStateStore({seatDir: dir, adapter: 'pi'});
    await store3.initialize();
    const lapsedId = store3.readPending().inflight![0]!.id;
    await expect(store3.renewClaim('A', lapsedId)).rejects.toMatchObject({code: 'INVALID_OPTIONS'});
    expect(await store3.claimPending({owner:'B', max:1, ceilingMs:10*60_000})).toHaveLength(1);
  });
});

describe('corrupt checkpoints fail loudly and stay byte-identical', () => {
  const targets = [
    {file: 'cursors.json' as const, wrongV: {v: 2, cursors: {}}},
    {file: 'seen.json' as const, wrongV: {v: 2, max: 8192, ids: []}},
    {file: 'pending.json' as const, wrongV: {v: 2, items: []}},
  ];
  const bodies = (wrongV: unknown) => [
    {kind: 'non-JSON', body: '{ corrupt!!!'},
    {kind: 'wrong v', body: JSON.stringify(wrongV)},
  ];

  for (const t of targets) {
    for (const b of bodies(t.wrongV)) {
      it(`initialize rejects on ${b.kind} ${t.file} and leaves it byte-identical`, async () => {
        const dir = tempDir();
        const store = openStateStore({seatDir: dir, adapter: 'pi'});
        await store.initialize();
        const p = join(storeDirForSeat(dir), t.file);
        writeFileSync(p, b.body);
        const before = readFileSync(p);
        const fresh = openStateStore({seatDir: dir, adapter: 'pi'});
        await expect(fresh.initialize()).rejects.toThrow(/InvalidState/);
        expect(readFileSync(p).equals(before)).toBe(true);
      });
    }
  }

  for (const t of targets) {
    for (const b of bodies(t.wrongV)) {
      it(`every write rejects on ${b.kind} ${t.file} and leaves it byte-identical`, async () => {
        const dir = tempDir();
        const store = openStateStore({seatDir: dir, adapter: 'pi'});
        await store.initialize();
        await store.storeBeforeAck({
          watchKey: 'w1', seenEventId: 'e1', cursor: 'c1',
          observation: {type: 'event', event: {eventId: 'e1', name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}},
        });
        const p = join(storeDirForSeat(dir), t.file);
        writeFileSync(p, b.body);
        const before = readFileSync(p);
        const writes: Array<() => Promise<unknown>> = [
          () => store.setCursor('w1', 'c9'),
          () => store.markDelivered('e9'),
          () => store.storeBeforeAck({
            watchKey: 'w1', seenEventId: 'e9', cursor: 'c9',
            observation: {type: 'event', event: {eventId: 'e9', name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}},
          }),
          () => store.claimPending({owner: 'A', max: 1}),
          () => store.renewClaim('A', 'claim-nope'),
          () => store.acknowledgePending(['event:["w1","e1"]']),
          () => store.reloadCheckpoints(),
          () => store.retainCursors(['w1']),
          () => store.flushCheckpoints(),
        ];
        for (const w of writes) {
          await expect(w()).rejects.toThrow(/InvalidState/);
          expect(readFileSync(p).equals(before)).toBe(true);
        }
      });
    }
  }
});

describe('per-subscription eventId dedupe (bd-k6cfk item 1)', () => {
  const evt = (eventId: string) => ({type: 'event' as const, event: {eventId, name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}});

  it('two watches with the same eventId both deliver', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    const mk = (watchKey: string) => store.storeBeforeAck({watchKey, seenEventId: 'e1', cursor: 'c1', observation: evt('e1')});
    const r1 = await mk('w1');
    const r2 = await mk('w2');
    expect(r1).toEqual({accepted: true, duplicate: false, itemId: 'event:["w1","e1"]'});
    expect(r2).toEqual({accepted: true, duplicate: false, itemId: 'event:["w2","e1"]'});
    expect(store.readPending().items).toHaveLength(2);
  });

  it('two servers reusing event numbers both deliver', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    for (const n of ['1', '2']) {
      for (const w of ['srv-a', 'srv-b']) {
        const r = await store.storeBeforeAck({watchKey: w, seenEventId: n, cursor: `c-${w}-${n}`, observation: evt(n)});
        expect(r.accepted).toBe(true);
      }
    }
    expect(store.readPending().items).toHaveLength(4);
    expect(store.getCursor('srv-a')).toBe('c-srv-a-2');
    expect(store.getCursor('srv-b')).toBe('c-srv-b-2');
  });

  it('same watch replaying the same eventId is still deduped', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    const first = await store.storeBeforeAck({watchKey: 'w1', seenEventId: 'e1', cursor: 'c1', observation: evt('e1')});
    expect(first.accepted).toBe(true);
    const replay = await store.storeBeforeAck({watchKey: 'w1', seenEventId: 'e1', cursor: 'c1', observation: evt('e1')});
    expect(replay).toEqual({accepted: false, duplicate: true});
    expect(store.readPending().items).toHaveLength(1);
    expect(store.hasDelivered('e1', 'w1')).toBe(true);
    expect(store.hasDelivered('e1', 'w-other')).toBe(false);
  });

  it('legacy bare seen id still suppresses a replay after upgrade, and scoped marks stay scoped', async () => {
    const dir = tempDir();
    writeFileSync(join(dir, 'seen.json'), JSON.stringify({v: 1, max: 8192, ids: ['e-old']}) + '\n');
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    expect(store.hasDelivered('e-old')).toBe(true);
    expect(store.hasDelivered('e-old', 'w1')).toBe(true);
    const r = await store.storeBeforeAck({watchKey: 'w1', seenEventId: 'e-old', cursor: 'c9', observation: evt('e-old')});
    expect(r).toEqual({accepted: false, duplicate: true});
    expect(store.readPending().items).toHaveLength(0);
    // Write only scoped keys from now on: bare queries still match, other watches do not.
    await store.markDelivered('e-new', 'w1');
    expect(store.hasDelivered('e-new', 'w1')).toBe(true);
    expect(store.hasDelivered('e-new', 'w9')).toBe(false);
    expect(store.hasDelivered('e-new')).toBe(true);
    const raw = JSON.parse(readFileSync(statePaths(storeDirForSeat(dir)).seen, 'utf8'));
    expect(raw.ids).toContain('["w1","e-new"]');
    expect(raw.ids).not.toContain('e-new');
  });
});

describe('claim fencing and release (core review C1/C2)', () => {
  it('claim age follows the injected clock, not Date.now', async () => {
    // C6: claimedAt ages against the store clock so tests and skewed hosts
    // decide expiry deterministically. Freeze the clock in the past: by the
    // store clock the claim is brand new, even though Date.now is far ahead.
    // Old code read Date.now directly and called it expired.
    const now = new Date('2026-01-01T00:00:00Z');
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi', now: () => now});
    await store.initialize();
    await store.storeBeforeAck({watchKey: 'w1', seenEventId: 'e1', observation: {type: 'event', event: {eventId: 'e1', name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}}});
    await store.claimPending({owner: 'A', max: 10});
    const claimId = store.readPending().inflight![0]!.id;
    await store.renewClaim('A', claimId);
    expect(store.readPending().inflight).toHaveLength(1);
  });
  const evt = (id: string) => ({type: 'event' as const, event: {eventId: id, name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}});
  async function seeded(dir: string, ids: string[]) {
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    for (const [i, id] of ids.entries()) {
      await store.storeBeforeAck({watchKey: 'w1', seenEventId: id, cursor: `c${i}`, observation: evt(id)});
    }
    return store;
  }

  it('releaseClaim frees claimed items without dropping them', async () => {
    const dir = tempDir();
    const store = await seeded(dir, ['e1']);
    const claimed = await store.claimPending({owner: 'A', max: 10});
    expect(claimed).toHaveLength(1);
    expect(await store.claimPending({owner: 'B', max: 10})).toHaveLength(0);
    expect(await store.releaseClaim('no-such-claim')).toBe(false);
    const claimId = store.readPending().inflight![0]!.id;
    expect(await store.releaseClaim(claimId)).toBe(true);
    expect(await store.releaseClaim(claimId)).toBe(false);
    // Items are still pending and claimable again: nothing was lost.
    expect(store.readPending().items).toHaveLength(1);
    expect(await store.claimPending({owner: 'B', max: 10})).toHaveLength(1);
  });

  it('acknowledgeClaim requires a live claim covering the items', async () => {
    const dir = tempDir();
    const store = await seeded(dir, ['e1', 'e2']);
    await expect(store.acknowledgeClaim('claim-missing')).rejects.toMatchObject({code: 'INVALID_OPTIONS'});
    const [a] = await store.claimPending({owner: 'A', max: 1});
    const claimId = store.readPending().inflight!.find(c => c.owner === 'A')!.id;
    // Wrong owner is rejected.
    await expect(store.acknowledgeClaim(claimId, {owner: 'B'})).rejects.toMatchObject({code: 'INVALID_OPTIONS'});
    // Item outside the claim is rejected; nothing is dropped.
    await expect(store.acknowledgeClaim(claimId, {owner: 'A', itemIds: ['event:["w1","e2"]']})).rejects.toMatchObject({code: 'INVALID_OPTIONS'});
    expect(store.readPending().items).toHaveLength(2);
    // The covered item acks and clears a fully-consumed claim.
    await store.acknowledgeClaim(claimId, {owner: 'A', itemIds: [a!.id]});
    expect(store.readPending().items.map(i => i.id)).toEqual(['event:["w1","e2"]']);
    expect(store.readPending().inflight ?? []).toEqual([]);
  });

  it('stale claims cannot be renewed or acked: re-claim instead', async () => {
    const dir = tempDir();
    const store = await seeded(dir, ['e1']);
    await store.claimPending({owner: 'A', max: 1, ceilingMs: 50});
    const claimId = store.readPending().inflight![0]!.id;
    await new Promise(r => setTimeout(r, 80));
    await expect(store.renewClaim('A', claimId)).rejects.toMatchObject({code: 'INVALID_OPTIONS'});
    await expect(store.acknowledgeClaim(claimId, {owner: 'A'})).rejects.toMatchObject({code: 'INVALID_OPTIONS'});
    // The items are still pending and claimable under a fresh claim.
    expect(store.readPending().items).toHaveLength(1);
    expect(await store.claimPending({owner: 'B', max: 10})).toHaveLength(1);
  });

  it('renewClaim adopts the caller pid (crashed owner resumes live)', async () => {
    const dir = tempDir();
    const store = await seeded(dir, ['e1']);
    await store.claimPending({owner: 'A', max: 1});
    const paths = statePaths(storeDirForSeat(dir));
    const pending = JSON.parse(readFileSync(paths.pending, 'utf8'));
    pending.inflight[0]!.pid = 99999999; // owner died, claim still within ceiling
    pending.inflight[0]!.claimedAt = new Date().toISOString();
    writeFileSync(paths.pending, JSON.stringify(pending) + '\n');
    const claimId = pending.inflight[0]!.id;
    await store.renewClaim('A', claimId);
    const after = store.readPending().inflight!.find(c => c.id === claimId)!;
    expect(after.pid).toBe(process.pid);
  });
});

describe('typed store errors (core review C5)', () => {
  it('lock timeout carries a STATE_LOCK_TIMEOUT code (message preserved)', async () => {
    const dir = tempDir();
    const lockPath = join(dir, 'locks', 'state.lock');
    const h = await acquireStateLock(lockPath, {timeoutMs: 200, pollMs: 10});
    try {
      await expect(acquireStateLock(lockPath, {timeoutMs: 50, pollMs: 10})).rejects.toMatchObject({
        code: 'STATE_LOCK_TIMEOUT',
        message: expect.stringContaining('StateLockTimeout'),
      });
    } finally { h.release(); }
  });

  it('pending bounds carry retryable LIMIT_EXCEEDED', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi', limits: {maxPendingItems: 1}});
    await store.initialize();
    const obs = (id: string) => ({type: 'event' as const, event: {eventId: id, name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}});
    await store.storeBeforeAck({watchKey: 'w1', seenEventId: 'e1', observation: obs('e1')});
    await expect(store.storeBeforeAck({watchKey: 'w1', seenEventId: 'e2', observation: obs('e2')})).rejects.toMatchObject({
      code: 'LIMIT_EXCEEDED',
      retryable: true,
    });
  });

  it('corrupt v1 files carry INVALID_STATE', async () => {
    const dir = tempDir();
    mkdirSync(storeDirForSeat(dir), {recursive: true});
    writeFileSync(join(storeDirForSeat(dir), 'seen.json'), '{ corrupt\n');
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await expect(store.initialize()).rejects.toMatchObject({code: 'INVALID_STATE'});
  });
});

describe('core pending rewrite and claim session binding (core review C9)', () => {
  const evt = (id: string) => ({type: 'event' as const, event: {eventId: id, name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}});

  it('bindClaimSession compare-and-sets the session id', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    await store.storeBeforeAck({watchKey: 'w1', seenEventId: 'e1', observation: evt('e1')});
    await expect(store.bindClaimSession('claim-missing', 's1')).rejects.toMatchObject({code: 'INVALID_OPTIONS'});
    const [item] = await store.claimPending({owner: 'A', max: 1});
    const claimId = store.readPending().inflight![0]!.id;
    expect(await store.bindClaimSession(claimId, 's1')).toBe(true);
    expect(await store.bindClaimSession(claimId, 's1')).toBe(true);
    expect(await store.bindClaimSession(claimId, 's2')).toBe(false);
    expect(item).toBeDefined();
  });

  it('replacePendingItems swaps the queue and refuses live claims', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    await store.storeBeforeAck({watchKey: 'w1', seenEventId: 'e1', observation: evt('e1')});
    await store.claimPending({owner: 'A', max: 10});
    await expect(store.replacePendingItems([])).rejects.toMatchObject({code: 'INVALID_OPTIONS'});
    await store.acknowledgePending(['event:["w1","e1"]']);
    await store.replacePendingItems([{
      id: 'event:["w1","e9"]', watchKey: 'w1',
      observation: evt('e9'), enqueuedAt: new Date().toISOString(),
    }]);
    expect(store.readPending().items.map(i => i.id)).toEqual(['event:["w1","e9"]']);
    // Delivered through the normal path afterwards.
    const claimed = await store.claimPending({owner: 'B', max: 10});
    expect(claimed.map(i => i.id)).toEqual(['event:["w1","e9"]']);
    await store.acknowledgePending(claimed.map(i => i.id));
    expect(store.readPending().items).toHaveLength(0);
  });

  it('saveWatchOverrides replaces the overrides map', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    await store.saveWatch({id: 'w1', server: 's', name: 'n', arguments: {}, mode: 'poll', phase: 'active', status: 'active'} as any);
    await store.saveWatchOverrides({cfg1: 'w1'});
    expect(store.readWatches().overrides).toEqual({cfg1: 'w1'});
    await store.saveWatchOverrides({cfg2: 'w1'});
    expect(store.readWatches().overrides).toEqual({cfg2: 'w1'});
  });
});

describe('releaseClaim owner fence', () => {
  it('releases for the owner and rejects a foreign owner', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    await store.storeBeforeAck({watchKey: 'w1', seenEventId: 'e1', observation: {type: 'event', event: {eventId: 'e1', name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}}});
    await store.claimPending({owner: 'A', max: 10});
    const claimId = store.readPending().inflight![0]!.id;
    await expect(store.releaseClaim(claimId, 'B')).rejects.toMatchObject({code: 'INVALID_OPTIONS'});
    expect(store.readPending().inflight).toHaveLength(1);
    expect(await store.releaseClaim(claimId, 'A')).toBe(true);
    expect(store.readPending().inflight ?? []).toHaveLength(0);
    expect(await store.releaseClaim(claimId)).toBe(false);
  });
});

describe('setCursor seq (core review C7)', () => {
  const evt = (id: string) => ({type: 'event' as const, event: {eventId: id, name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}});
  it('stays monotonic against externally advanced cursors, at set and at initialize', async () => {
    // C7: a cursor advanced by another process (seq 10 on disk) must push
    // nextSeq ahead, not leave items allocated behind it.
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    await store.setCursor('w1', 'c1');
    const paths = statePaths(storeDirForSeat(dir));
    const cursors = JSON.parse(readFileSync(paths.cursors, 'utf8'));
    cursors.cursors.w1.seq = 10;
    writeFileSync(paths.cursors, JSON.stringify(cursors) + '\n');
    await store.setCursor('w1', 'c2');
    expect(store.readCursors().cursors.w1!.seq).toBeGreaterThan(10);
    const r = await store.storeBeforeAck({watchKey: 'w1', seenEventId: 'e1', cursor: 'c3', observation: evt('e1')});
    const item = store.readPending().items.find(i => i.id === r.itemId);
    expect(item!.seq).toBeGreaterThan(10);
    // Initialize also starts nextSeq past every cursor seq.
    const cursors2 = JSON.parse(readFileSync(paths.cursors, 'utf8'));
    cursors2.cursors.w1.seq = 50;
    writeFileSync(paths.cursors, JSON.stringify(cursors2) + '\n');
    const store2 = openStateStore({seatDir: dir, adapter: 'pi'});
    await store2.initialize();
    const r2 = await store2.storeBeforeAck({watchKey: 'w1', seenEventId: 'e2', cursor: 'c4', observation: evt('e2')});
    const item2 = store2.readPending().items.find(i => i.id === r2.itemId);
    expect(item2!.seq).toBeGreaterThan(50);
  });
});

describe('v1 file schemas (core review C8)', () => {
  async function rejectsOn(file: string, value: unknown) {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    writeFileSync(join(storeDirForSeat(dir), file), JSON.stringify(value) + '\n');
    const reopened = openStateStore({seatDir: dir, adapter: 'pi'});
    await expect(reopened.initialize()).rejects.toMatchObject({code: 'INVALID_STATE'});
  }
  it('rejects pending items without id/watchKey', async () => {
    // Old asPending checked only v and Array, then cast: garbage items were
    // accepted and exploded downstream instead of failing loudly here.
    await rejectsOn('pending.json', {v: 1, nextSeq: 0, items: [{watchKey: 'w1'}, {id: 'x'}]});
  });
  it('rejects watch entries without id', async () => {
    await rejectsOn('watches.json', {v: 1, watches: [{server: 's'}]});
  });
  it('rejects event observations without an event payload', async () => {
    await rejectsOn('pending.json', {v: 1, nextSeq: 0, items: [{id: 'a', watchKey: 'w1', observation: {type: 'event'}, enqueuedAt: '2026-01-01T00:00:00Z'}]});
  });
  it('still accepts adapter-shaped watch entries and wrapped observations', async () => {
    // pi/claude share these files until P1: entries with only an id, and
    // non-observation wrapper objects, must keep loading.
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    writeFileSync(join(storeDirForSeat(dir), 'watches.json'), JSON.stringify({v: 1, watches: [{id: 'w1', server: 's'}]}) + '\n');
    writeFileSync(join(storeDirForSeat(dir), 'pending.json'), JSON.stringify({v: 1, nextSeq: 0, items: [{id: 'a', watchKey: 'w1', observation: {server: 's', watch: 'w1'}, enqueuedAt: '2026-01-01T00:00:00Z'}]}) + '\n');
    const reopened = openStateStore({seatDir: dir, adapter: 'pi'});
    await reopened.initialize();
    expect(reopened.readWatches().watches).toHaveLength(1);
    expect(reopened.readPending().items).toHaveLength(1);
  });
});

describe('unscoped dedupe legacy fallback (core review C11)', () => {
  it('unscoped reads still see scoped and bare ids until the key is required', async () => {
    // Pins the deprecated contract step 3 removes: unscoped has() matches an
    // id delivered on any watch; bare marks suppress every watch.
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    await store.markDelivered('e1', 'w1');
    expect(store.hasDelivered('e1')).toBe(true);
    expect(store.hasDelivered('e1', 'w2')).toBe(false);
    await store.markDelivered('e2');
    expect(store.hasDelivered('e2', 'w1')).toBe(true);
  });
});
