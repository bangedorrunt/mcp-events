import {mkdirSync, mkdtempSync, rmSync, utimesSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {acquireStateLock, statePaths} from '@mcp-events/core';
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

    await state.renewDeliveryClaim('owner-a');
    expect(renew).toHaveBeenCalledWith('owner-a');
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
    // A SIGKILL between lock-file create and payload write leaves an empty,
    // fresh lock file: not takeover-eligible until the core stale horizon, so
    // open must ride it out instead of permanently degrading to memory.
    const dir = tempDir();
    const paths = statePaths(dir);
    mkdirSync(join(dir, 'locks'), {recursive: true});
    writeFileSync(paths.lock, '');
    const old = new Date(Date.now() - 60_000);
    utimesSync(paths.lock, old, old);
    const state = new SessionState(dir);
    await state.initialize();
    expect(state.mode).toBe('persistent');
    await state.accept(event('e1', 'c1'));
    expect((await state.claimForDelivery('owner-a', 10)).map(i => i.id)).toHaveLength(1);
  }, 30000);

  it('rides out a lock held across the acquire timeout instead of degrading', async () => {
    // Hold the store lock validly, start a second initialize past the 5s lock
    // timeout, then release: the retry loop recovers instead of degrading.
    const dir = tempDir();
    const first = new SessionState(dir);
    await first.initialize();
    const paths = statePaths(dir);
    const held = await acquireStateLock(paths.lock);
    try {
      const second = new SessionState(dir);
      const pending = second.initialize();
      await new Promise(r => setTimeout(r, 6000));
      held.release();
      await pending;
      expect(second.mode).toBe('persistent');
      await second.accept(event('e9', 'c9'));
      expect((await second.claimForDelivery('owner-b', 10)).map(i => i.id)).toHaveLength(1);
    } finally {
      try { held.release(); } catch {}
    }
  }, 30000);

  it('degrades immediately on deterministic open failures', async () => {
    // A path that can never become a state dir must not burn the 35s retry budget.
    const dir = tempDir();
    const file = join(dir, 'not-a-dir');
    writeFileSync(file, 'x');
    const state = new SessionState(file);
    const t0 = Date.now();
    await state.initialize();
    expect(Date.now() - t0).toBeLessThan(15000);
    expect(state.warning).toBeDefined();
  }, 30000);
});
