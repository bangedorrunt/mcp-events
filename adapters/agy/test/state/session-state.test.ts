import {chmodSync, existsSync, mkdtempSync, rmSync, statSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {EventProtocolError, EventsClientErrorCode} from '../../src/core/index.js';
import {
  canonical,
  DEFAULT_INBOX_LIMITS,
  eventTime,
  Inbox,
  SessionState,
  WatchDefinitions,
  type WatchDefinition,
} from '../../src/state/index.js';

const dirs: string[] = [];
function tempDir() {
  const dir = mkdtempSync(join(tmpdir(), 'agy-mcp-state-'));
  dirs.push(dir);
  return dir;
}

afterEach(() => {
  for (const dir of dirs.splice(0)) {
    try { chmodSync(dir, 0o700); } catch { /* ignore */ }
    rmSync(dir, {recursive: true, force: true});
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

describe('SessionState atomic persistence and companion files', () => {
  it('persists inbox, cursors, webhooks, and watches with 0700/0600 permissions and restores cleanly', () => {
    const base = join(tempDir(), 'nested');
    const statePath = join(base, 'session.json');
    const state = new SessionState(statePath);
    expect(state.mode).toBe('persistent');
    expect(DEFAULT_INBOX_LIMITS).toEqual({maxItems: 1000, maxBytes: 4 * 1024 * 1024});

    state.accept(makeEventItem('e1'));
    state.accept({
      server: 'weather',
      watch: 'w1',
      observation: {
        type: 'status',
        status: 'webhook-delivery',
        deliveryStatus: {active: true, throttled: true, retryAfterMs: 12_000},
      },
    });
    state.accept({
      server: 'weather',
      watch: 'w1',
      observation: {
        type: 'status',
        status: 'source-error',
        error: new EventProtocolError({code: -32603, message: 'backend down', data: {retry: true}}),
      },
    });
    state.setCursor('k1', 'cursor-1');
    const identity = state.webhookIdentity('wh-1');
    const rotated = state.rotateWebhookIdentity('wh-1');
    expect(rotated.routeId).toBe(identity.routeId);
    expect(rotated.secret).not.toBe(identity.secret);

    state.saveWatch({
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
      expect(statSync(base).mode & 0o777).toBe(0o700);
      for (const file of [statePath, `${statePath}.cursors.json`, `${statePath}.webhooks.json`, `${statePath}.watches.json`]) {
        expect(existsSync(file)).toBe(true);
        expect(statSync(file).mode & 0o777).toBe(0o600);
      }
    }

    const restored = new SessionState(statePath);
    expect(restored.mode).toBe('persistent');
    expect(restored.size).toBe(3);
    const items = restored.snapshot();
    expect(items[1]?.observation).toEqual({
      type: 'status',
      status: 'webhook-delivery',
      deliveryStatus: {active: true, throttled: true, retryAfterMs: 12_000},
    });
    expect(items[2]?.observation).toMatchObject({type: 'status', status: 'source-error'});
    if (items[2]?.observation.type === 'status' && items[2].observation.status === 'source-error') {
      expect(items[2].observation.error).toBeInstanceOf(EventProtocolError);
      expect(items[2].observation.error.code).toBe(-32603);
    }
    expect(restored.getCursor('k1')).toBe('cursor-1');
    expect(restored.webhookIdentity('wh-1')).toEqual(rotated);
    expect(restored.watches).toHaveLength(1);
    expect(restored.watches[0]?.durationMs).toBe(60_000);
    expect(restored.watches[0]?.payload).toBe('hint');
    expect(restored.configuredOverrides).toEqual({'cfg-1': 'w1'});

    restored.acknowledge(1);
    expect(restored.size).toBe(2);
  });

  it('defaults Inbox capacity to 1000 items / 4 MiB and supports atomic acknowledgeRange', () => {
    const inbox = new Inbox();
    for (let i = 0; i < 600; i++) inbox.accept(makeEventItem(`id-${i}`));
    expect(inbox.size).toBe(600);

    // Acknowledge 100 items after a 10-item offered prefix in one atomic operation.
    inbox.acknowledgeRange(10, 100);
    expect(inbox.size).toBe(500);
    const snap = inbox.snapshot();
    expect(snap[0]?.observation).toMatchObject({type: 'event', event: {eventId: 'id-0'}});
    expect(snap[9]?.observation).toMatchObject({type: 'event', event: {eventId: 'id-9'}});
    expect(snap[10]?.observation).toMatchObject({type: 'event', event: {eventId: 'id-110'}});

    // Zero count is a no-op; invalid bounds throw InvalidOptions.
    inbox.acknowledgeRange(5, 0);
    expect(inbox.size).toBe(500);
    expect(() => inbox.acknowledgeRange(-1, 1)).toThrow(expect.objectContaining({code: EventsClientErrorCode.InvalidOptions}));
    expect(() => inbox.acknowledgeRange(499, 2)).toThrow(expect.objectContaining({code: EventsClientErrorCode.InvalidOptions}));

    // Verify SessionState.acknowledgeRange persists atomically across reload.
    const statePath = join(tempDir(), 'range.json');
    const state = new SessionState(statePath);
    for (let i = 0; i < 5; i++) state.accept(makeEventItem(`s-${i}`));
    state.acknowledgeRange(1, 2);
    const reloaded = new SessionState(statePath);
    expect(reloaded.snapshot().map(item => item.observation.type === 'event' ? item.observation.event.eventId : '')).toEqual([
      's-0', 's-3', 's-4',
    ]);
  });

  it('prunes oldest unprotected stopped/expired WatchDefinitions at 512 entries', () => {
    const defs = new WatchDefinitions();
    const makeDef = (i: number, overrides: Partial<WatchDefinition> = {}): WatchDefinition => ({
      id: `w-${i}`,
      server: 'weather',
      name: 'weather.alert',
      arguments: {},
      mode: 'poll',
      phase: 'stopped',
      ...overrides,
    });
    defs.set(makeDef(0, {phase: 'stopped', configuredId: 'cfg-0'}), 'cfg-0', 4);
    defs.set(makeDef(1, {phase: 'stopped'}), undefined, 4);
    defs.set(makeDef(2, {phase: 'expired'}), undefined, 4);
    defs.set(makeDef(3, {phase: 'active'}), undefined, 4);
    defs.set(makeDef(4, {phase: 'active'}), undefined, 4);

    const ids = defs.list().map(w => w.id);
    expect(ids).toEqual(['w-0', 'w-2', 'w-3', 'w-4']);
    expect(defs.configuredOverrides()).toEqual({'cfg-0': 'w-0'});
  });

  it('degrades gracefully to memory on read corruption and write failure', () => {
    const dir = tempDir();
    const corrupted = join(dir, 'corrupted.json');
    writeFileSync(corrupted, '{broken-json');
    const onReadWarning = vi.fn();
    const readDegraded = new SessionState(corrupted, {onWarning: onReadWarning});
    expect(readDegraded.mode).toBe('degraded');
    expect(readDegraded.warning?.code).toBe('PERSISTENCE_UNAVAILABLE');
    expect(readDegraded.warning?.operation).toBe('read');
    expect(onReadWarning).toHaveBeenCalledOnce();
    readDegraded.accept(makeEventItem('mem-1'));
    expect(readDegraded.size).toBe(1);

    const readOnlyDir = tempDir();
    const unwritablePath = join(readOnlyDir, 'state.json');
    const onWriteWarning = vi.fn();
    const writeDegraded = new SessionState(unwritablePath, {onWarning: onWriteWarning});
    expect(writeDegraded.mode).toBe('persistent');
    chmodSync(readOnlyDir, 0o500);
    writeDegraded.setCursor('c1', 'v1');
    expect(writeDegraded.mode).toBe('degraded');
    expect(writeDegraded.warning?.operation).toBe('write');
    expect(writeDegraded.getCursor('c1')).toBe('v1');
    expect(onWriteWarning).toHaveBeenCalledOnce();
  });

  it('provides canonical and eventTime helpers', () => {
    expect(canonical({z: 1, a: 2})).toBe('{"a":2,"z":1}');
    expect(eventTime('2026-10-25T12:00:00+0200')).toBe(Date.parse('2026-10-25T12:00:00+02:00'));
  });
});
