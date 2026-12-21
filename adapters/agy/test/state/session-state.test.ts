import {chmodSync, existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {EventProtocolError} from '@mcp-events/core';
import {
  DEFAULT_INBOX_LIMITS,
  SessionState,
  type WatchDefinition,
} from '../../src/state/index.js';

const dirs: string[] = [];
function tempDir() {
  const dir = mkdtempSync(join(tmpdir(), 'agy-mcp-state-'));
  dirs.push(dir);
  return dir;
}

afterEach(() => {
  const restore = (dir: string) => {
    let entries: string[] = [];
    try { entries = readdirSync(dir); } catch { return; }
    for (const entry of entries) {
      if (entry === '.' || entry === '..') continue;
      const full = join(dir, entry);
      try {
        if (statSync(full).isDirectory()) restore(full);
      } catch { /* ignore */ }
    }
    try { chmodSync(dir, 0o700); } catch { /* ignore */ }
  };
  for (const dir of dirs.splice(0)) {
    restore(dir);
    rmSync(dir, {recursive: true, force: true, maxRetries: 5, retryDelay: 50});
  }
});

function makeEventItem(id: string) {
  return {
    server: 'weather',
    watch: 'w1',
    observation: {
      type: 'event' as const,
      event: {
        eventId: id,
        name: 'weather.alert',
        timestamp: '2026-10-25T12:00:00+0200',
        cursor: `c-${id}`,
        data: {temp: 20},
      },
    },
  };
}

describe('SessionState on core StateStore', () => {
  it('persists pending, cursors, webhooks, and watches as v1 files and restores cleanly', async () => {
    const dir = join(tempDir(), 'seat');
    const state = new SessionState(dir);
    await state.initialize();
    expect(state.mode).toBe('persistent');
    expect(DEFAULT_INBOX_LIMITS).toEqual({maxItems: 1000, maxBytes: 4 * 1024 * 1024});

    await state.accept(makeEventItem('e1'));
    await state.accept({
      server: 'weather',
      watch: 'w1',
      observation: {
        type: 'status',
        status: 'webhook-delivery',
        deliveryStatus: {active: true, throttled: true, retryAfterMs: 12_000},
      },
    });
    await state.accept({
      server: 'weather',
      watch: 'w1',
      observation: {
        type: 'status',
        status: 'source-error',
        error: new EventProtocolError({code: -32603, message: 'backend down', data: {retry: true}}),
      },
    });
    await state.setCursor('k1', 'cursor-1');
    const identity = state.webhookIdentity('wh-1');
    const rotated = state.rotateWebhookIdentity('wh-1');
    expect(rotated.routeId).toBe(identity.routeId);
    expect(rotated.secret).not.toBe(identity.secret);

    await state.saveWatch({
      id: 'w1',
      server: 'weather',
      name: 'weather.alert',
      arguments: {station: 'harbor'},
      mode: 'push',
      payload: 'hint',
      durationMs: 60_000,
      expiresAt: Date.now() + 60_000,
      configuredId: 'cfg-1',
      phase: 'active',
    }, 'cfg-1');

    if (process.platform !== 'win32') {
      expect(statSync(dir).mode & 0o777).toBe(0o700);
      for (const file of ['pending.json', 'cursors.json', 'watches.json', 'webhook-identities.json']) {
        expect(existsSync(join(dir, file))).toBe(true);
        expect(statSync(join(dir, file)).mode & 0o600).toBe(0o600);
      }
      const marker = JSON.parse(readFileSync(join(dir, 'load-marker.json'), 'utf8'));
      expect(marker.package).toBe('agy-mcp-events');
      expect(marker.v).toBe(1);
      // Live-gate contract: the store lives directly in the configured dir.
      expect(marker.stateDir).toBe(dir);
    }

    const restored = new SessionState(dir);
    await restored.initialize();
    expect(restored.mode).toBe('persistent');
    expect(restored.size).toBe(3);
    const items = restored.snapshot();
    expect(items[1]?.observation).toEqual({
      type: 'status',
      status: 'webhook-delivery',
      deliveryStatus: {active: true, throttled: true, retryAfterMs: 12_000},
    });
    expect(items[2]?.observation).toMatchObject({type: 'status', status: 'source-error'});
    expect(restored.getCursor('k1')).toBe('cursor-1');
    expect(restored.webhookIdentity('wh-1')).toEqual(rotated);
    expect(restored.watches).toHaveLength(1);
    expect(restored.watches[0]?.durationMs).toBe(60_000);
    expect(restored.watches[0]?.payload).toBe('hint');
    expect(restored.configuredOverrides).toEqual({'cfg-1': 'w1'});

    const claimed = await restored.claimItems('test-owner', 1);
    expect(claimed.items).toHaveLength(1);
    expect(claimed.claimId).toBeDefined();
    await restored.acknowledgeClaim(claimed.claimId!, claimed.items.map(i => i.id), 'test-owner');
    expect(restored.size).toBe(2);
  });

  it('claims unclaimed items only, so two bridges never deliver the same item', async () => {
    const dir = join(tempDir(), 'seat');
    const first = new SessionState(dir);
    await first.initialize();
    await first.accept(makeEventItem('a'));
    await first.accept(makeEventItem('b'));

    const second = new SessionState(dir);
    await second.initialize();

    const claimedA = await first.claimItems('owner-a', 10);
    expect(claimedA.items.map(i => i.id)).toHaveLength(2);
    expect(claimedA.claimId).toBeDefined();
    const claimedB = await second.claimItems('owner-b', 10);
    expect(claimedB.items).toHaveLength(0);
    expect(claimedB.claimId).toBeUndefined();

    await first.acknowledgeClaim(claimedA.claimId!, claimedA.items.map(i => i.id), 'owner-a');
    const claimedC = await second.claimItems('owner-b', 10);
    expect(claimedC.items).toHaveLength(0);
    expect(second.size).toBe(0);
  });

  it('acknowledges claimed ids (no position-based ack)', async () => {
    const dir = join(tempDir(), 'seat');
    const state = new SessionState(dir);
    await state.initialize();
    for (let i = 0; i < 5; i++) await state.accept(makeEventItem(`s-${i}`));
    const claimed = await state.claimItems('test-owner', 10);
    expect(claimed.items.map(i => i.observation.type === 'event' && i.observation.event.eventId)).toEqual([
      's-0', 's-1', 's-2', 's-3', 's-4',
    ]);
    // Drop the middle two by id; order in the store is unchanged otherwise.
    const drop = [claimed.items[1]!.id, claimed.items[2]!.id];
    await state.acknowledgeClaim(claimed.claimId!, drop, 'test-owner');
    const reloaded = new SessionState(dir);
    await reloaded.initialize();
    expect(reloaded.snapshot().map(item => item.observation.type === 'event' ? item.observation.event.eventId : '')).toEqual([
      's-0', 's-3', 's-4',
    ]);
  });

  it('fenced ack rejects a foreign owner and a stale claim without dropping items', async () => {
    const dir = join(tempDir(), 'seat');
    const first = new SessionState(dir);
    await first.initialize();
    await first.accept(makeEventItem('x'));

    const second = new SessionState(dir);
    await second.initialize();

    const claimed = await first.claimItems('owner-a', 10);
    expect(claimed.claimId).toBeDefined();
    // Foreign owner cannot ack: the claim and its items survive.
    await expect(first.acknowledgeClaim(claimed.claimId!, claimed.items.map(i => i.id), 'owner-b'))
      .rejects.toThrow();
    expect(first.size).toBe(1);

    // Releasing the claim makes the items claimable again without waiting.
    expect(await first.releaseClaim(claimed.claimId!)).toBe(true);
    expect(await first.releaseClaim(claimed.claimId!)).toBe(false);
    const retaken = await second.claimItems('owner-b', 10);
    expect(retaken.items.map(i => i.id)).toEqual(claimed.items.map(i => i.id));
    // The released claim id no longer acks.
    await expect(first.acknowledgeClaim(claimed.claimId!, claimed.items.map(i => i.id), 'owner-a'))
      .rejects.toThrow();
    // The new owner acks cleanly.
    await second.acknowledgeClaim(retaken.claimId!, retaken.items.map(i => i.id), 'owner-b');
    expect(second.size).toBe(0);
  });

  it('leaves legacy per-conversation files alone (core owns migration)', async () => {
    const base = join(tempDir(), 'conv');
    const dir = `${base}.seat`;
    const {mkdirSync} = await import('node:fs');
    mkdirSync(dir, {recursive: true});
    // The paths the old adapter-side migration consumed and renamed.
    writeFileSync(`${base}.json`, JSON.stringify({version: 1, items: [makeEventItem('legacy-1')]}));
    const state = new SessionState(dir);
    await state.initialize();
    expect(state.size).toBe(0);
    expect(existsSync(`${base}.json`)).toBe(true);
    expect(existsSync(`${base}.json.migrated`)).toBe(false);
    expect(state.snapshot()).toEqual([]);
  });

  it('prunes oldest unprotected stopped/expired watches at 512 entries and derives overrides', async () => {
    const dir = join(tempDir(), 'seat');
    const state = new SessionState(dir);
    await state.initialize();
    const makeDef = (i: number, overrides: Partial<WatchDefinition> = {}): WatchDefinition => ({
      id: `w-${i}`,
      server: 'weather',
      name: 'weather.alert',
      arguments: {},
      mode: 'poll',
      phase: 'stopped',
      ...overrides,
    });
    await state.saveWatch(makeDef(0, {phase: 'stopped', configuredId: 'cfg-0'}), 'cfg-0', 4);
    await state.saveWatch(makeDef(1, {phase: 'stopped'}), undefined, 4);
    await state.saveWatch(makeDef(2, {phase: 'expired'}), undefined, 4);
    await state.saveWatch(makeDef(3, {phase: 'active'}), undefined, 4);
    await state.saveWatch(makeDef(4, {phase: 'active'}), undefined, 4);

    const ids = state.watches.map(w => w.id);
    expect(ids).toEqual(['w-0', 'w-2', 'w-3', 'w-4']);
    expect(state.configuredOverrides).toEqual({'cfg-0': 'w-0'});
  });

  it('degrades gracefully to memory on read corruption', async () => {
    const dir = tempDir();
    const corrupted = join(dir, 'corrupted');
    const {mkdirSync} = await import('node:fs');
    mkdirSync(corrupted, {recursive: true});
    writeFileSync(join(corrupted, 'pending.json'), '{broken-json');
    const onReadWarning = vi.fn();
    const readDegraded = new SessionState(corrupted, {onWarning: onReadWarning});
    await readDegraded.initialize();
    expect(readDegraded.mode).toBe('degraded');
    expect(readDegraded.warning?.code).toBe('PERSISTENCE_UNAVAILABLE');
    expect(readDegraded.warning?.operation).toBe('read');
    expect(onReadWarning).toHaveBeenCalledOnce();
    await readDegraded.accept(makeEventItem('mem-1'));
    expect(readDegraded.size).toBe(1);
  });

  // Root ignores directory permissions, so chmod cannot make the seat
  // unwritable there; GitHub runners run as a normal user and keep this case.
  it.skipIf(process.getuid?.() === 0)('degrades gracefully to memory on write failure', async () => {
    const unwritable = join(tempDir(), 'noroot');
    const onWriteWarning = vi.fn();
    const writeDegraded = new SessionState(unwritable, {onWarning: onWriteWarning});
    await writeDegraded.initialize();
    expect(writeDegraded.mode).toBe('persistent');
    await writeDegraded.accept(makeEventItem('keep-1'));
    await writeDegraded.accept(makeEventItem('keep-2'));
    expect(writeDegraded.size).toBe(2);
    chmodSync(unwritable, 0o500);
    await writeDegraded.setCursor('c1', 'v1');
    expect(writeDegraded.mode).toBe('degraded');
    expect(writeDegraded.warning?.operation).toBe('write');
    expect(writeDegraded.getCursor('c1')).toBe('v1');
    // The queued events survive the swap: delivery keeps working in memory.
    expect(writeDegraded.size).toBe(2);
    expect(writeDegraded.snapshot().map(i => i.observation.type === 'event' ? i.observation.event.eventId : '').sort())
      .toEqual(['keep-1', 'keep-2']);
    expect(onWriteWarning).toHaveBeenCalledOnce();
  });
});
