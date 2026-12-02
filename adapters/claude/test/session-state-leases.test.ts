import {mkdirSync, mkdtempSync, rmSync, utimesSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {acquireStateLock} from '@mcp-events/core/internals';
import {statePaths, storeDirForSeat} from '@mcp-events/core';
import {SessionState} from '../src/core/session-state.js';

const dirs: string[] = [];
afterEach(() => { for (const d of dirs.splice(0)) rmSync(d, {recursive: true, force: true}); });
function tempDir() { const d = mkdtempSync(join(tmpdir(), 'claude-leases-')); dirs.push(d); return d; }

const event = (id: string, cursor: string) => ({
  server: 's',
  watch: 'w',
  observation: {type: 'event' as const, event: {eventId: id, name: 'test.event', timestamp: '2026-01-01T00:00:00.000Z', data: {}, cursor}},
});

describe('delivery leases', () => {
  it('defers the claim ceiling to the core 10-minute default and renews the lease', async () => {
    // Delivery waits on the host and can run past a minute; a 60s override
    // would let a second bridge take the claim and deliver again.
    const state = new SessionState(tempDir());
    await state.initialize();
    await state.accept(event('e1', 'c1'));
    const store = (state as any).store;
    const claim = vi.spyOn(store, 'claimPending');
    const renew = vi.spyOn(store, 'renewClaim');

    const first = await state.claimForDelivery('owner-a', 10);
    expect(first.map(i => i.id)).toHaveLength(1);
    expect(claim).toHaveBeenCalledWith({owner: 'owner-a', max: 10});
    expect(claim.mock.calls[0]![0]).not.toHaveProperty('ceilingMs');

    const claimId = store.readPending().inflight?.[0]?.id;
    expect(claimId).toBeDefined();
    await state.renewDeliveryClaim('owner-a');
    expect(renew).toHaveBeenCalledWith('owner-a', claimId);
    // Still leased: a second deliverer must not take it.
    expect(await state.claimForDelivery('owner-b', 10)).toEqual([]);
    await state.acknowledgeDelivered(first.map(i => i.id));
    expect(state.size).toBe(0);
  });

  it('same-owner re-claim appends instead of freeing the in-flight batch', async () => {
    const state = new SessionState(); // memory path
    await state.initialize();
    await state.accept(event('e1', 'c1'));
    await state.accept(event('e2', 'c2'));

    const first = await state.claimForDelivery('owner-a', 1);
    expect(first.map(i => i.id)).toHaveLength(1);
    const second = await state.claimForDelivery('owner-a', 1);
    expect(second.map(i => i.id)).toHaveLength(1);
    expect(second[0]!.id).not.toBe(first[0]!.id); // must be e2, not e1 again.
    expect(await state.claimForDelivery('owner-a', 1)).toEqual([]); // both leased.
    expect(await state.claimForDelivery('owner-b', 10)).toEqual([]);

    await state.acknowledgeDelivered(first.map(i => i.id));
    expect(await state.claimForDelivery('owner-b', 10)).toEqual([]); // e2 still leased.
    await state.acknowledgeDelivered(second.map(i => i.id));
    expect(state.size).toBe(0);
  });

  it('recovers a lock file left half-written by a killed holder instead of degrading', async () => {
    // A SIGKILL between lock-file create and payload write leaves an empty
    // lock file; once stale, core takes it over at once instead of wedging open.
    const dir = tempDir();
    const paths = statePaths(storeDirForSeat(dir));
    mkdirSync(join(storeDirForSeat(dir), 'locks'), {recursive: true});
    writeFileSync(paths.lock, '');
    const old = new Date(Date.now() - 60_000);
    utimesSync(paths.lock, old, old);
    const state = new SessionState(dir);
    await state.initialize();
    expect(state.mode).toBe('persistent');
    await state.accept(event('e1', 'c1'));
    expect((await state.claimForDelivery('owner-a', 10)).map(i => i.id)).toHaveLength(1);
  }, 30000);

  it('gives up promptly on a lock held by a live holder instead of hanging', async () => {
    // A live holder keeps its lease: without a retry loop there is nothing to
    // wait out, so open fails fast and degrades instead of hanging.
    const dir = tempDir();
    const first = new SessionState(dir);
    await first.initialize();
    const paths = statePaths(storeDirForSeat(dir));
    const held = await acquireStateLock(paths.lock);
    try {
      const second = new SessionState(dir);
      const t0 = Date.now();
      await second.initialize();
      expect(Date.now() - t0).toBeLessThan(15000);
      expect(second.mode).toBe('degraded');
      expect(second.warning).toBeDefined();
    } finally {
      held.release();
    }
  }, 30000);

  it('degrades immediately on deterministic open failures', async () => {
    // A path that can never become a state dir must fail fast, not hang.
    const dir = tempDir();
    const file = join(dir, 'not-a-dir');
    writeFileSync(file, 'x');
    const state = new SessionState(file);
    const t0 = Date.now();
    await state.initialize();
    expect(Date.now() - t0).toBeLessThan(15000);
    expect(state.warning).toBeDefined();
  }, 30000);

  it('releasing a failed send drops the claim but keeps the items claimable (P4)', async () => {
    const state = new SessionState(tempDir());
    await state.initialize();
    await state.accept(event('e1', 'c1'));
    const first = await state.claimForDelivery('owner-a', 10);
    expect(first).toHaveLength(1);
    const store = (state as any).store;
    expect(store.readPending().inflight).toHaveLength(1);
    await state.releaseDelivered('owner-a');
    expect(store.readPending().inflight ?? []).toHaveLength(0);
    const again = await state.claimForDelivery('owner-b', 10);
    expect(again.map(i => i.id)).toEqual(first.map(i => i.id));
  });

  it('renew is throttled and fenced by claim id (P4)', async () => {
    const state = new SessionState(tempDir());
    await state.initialize();
    await state.accept(event('e1', 'c1'));
    const store = (state as any).store;
    await state.claimForDelivery('owner-a', 10);
    const renew = vi.spyOn(store, 'renewClaim');
    const c0 = store.readPending().inflight[0].claimedAt;
    await state.renewDeliveryClaim('owner-a');
    const c1 = store.readPending().inflight[0].claimedAt;
    expect(Date.parse(c1)).toBeGreaterThanOrEqual(Date.parse(c0));
    await state.renewDeliveryClaim('owner-a');
    expect(store.readPending().inflight[0].claimedAt).toBe(c1);
    expect(renew).toHaveBeenCalledTimes(1);
    expect(renew).toHaveBeenCalledWith('owner-a', store.readPending().inflight[0].id);
  });
});
