import {mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it} from 'vitest';
import {
  acquireStateLock,
  createSeenSet,
  parseSeenFile,
  readJsonFile,
  writeJsonFileAtomic,
} from '@mcp-events/core';
import type {ConformanceShim} from './shim.js';

/**
 * One test set per C-* rule in docs/conformance.md. Every adapter runs this
 * suite against its own host shim.
 *
 * Store-dependent cases are todo until openStateStore lands. Keep the case
 * names and intent stable so flipping todo->test is the only change needed.
 */
export function defineConformance(shim: ConformanceShim) {
  describe(`conformance: ${shim.adapter}`, () => {
    const dirs: string[] = [];
    const savedDeliveryLog = process.env.MCP_EVENTS_DELIVERY_LOG;

    afterEach(() => {
      if (savedDeliveryLog === undefined) delete process.env.MCP_EVENTS_DELIVERY_LOG;
      else process.env.MCP_EVENTS_DELIVERY_LOG = savedDeliveryLog;
      for (const dir of dirs.splice(0)) rmSync(dir, {recursive: true, force: true});
    });

    function tempDir(): string {
      const dir = mkdtempSync(join(tmpdir(), `mcp-events-conformance-${shim.adapter}-`));
      dirs.push(dir);
      return dir;
    }

    describe('C-STORE-BEFORE-ACK', () => {
      it.todo('MUST persist event observation + seen + pending mutation durably before cursor checkpoint/ack (StateStore.storeBeforeAck)');
    });

    describe('C-NO-REPEAT', () => {
      it.todo('MUST NOT redeliver an event id already in durable seen/cursor-acked state after restart (StateStore)');
    });

    describe('C-NO-LOSS', () => {
      it.todo('MUST retain durably-stored pre-ack event across crash/restart until delivered/acked (StateStore)');
    });

    describe('C-SEEN-BOUNDED', () => {
      it('MUST bound seen ids (default 8192) with FIFO eviction', () => {
        const seen = createSeenSet(3);
        expect(seen.mark('e1')).toBe(true);
        expect(seen.mark('e2')).toBe(true);
        expect(seen.mark('e3')).toBe(true);
        expect(seen.mark('e1')).toBe(false); // idempotent
        expect(seen.mark('e4')).toBe(true); // evicts e1
        expect(seen.has('e1')).toBe(false);
        expect(seen.has('e2')).toBe(true);
        expect(seen.has('e3')).toBe(true);
        expect(seen.has('e4')).toBe(true);
        expect(seen.ids()).toEqual(['e2', 'e3', 'e4']);
        expect(seen.toJSON()).toEqual({v: 1, max: 3, ids: ['e2', 'e3', 'e4']});

        const parsed = parseSeenFile({v: 1, max: 2, ids: ['a', 'b', 'c']});
        expect(parsed).toEqual({v: 1, max: 2, ids: ['b', 'c']});
      });
    });

    describe('C-LOCK', () => {
      it('MUST guard mutating state ops with lock; timeout 5s; stale takeover dead pid or age>30s', async () => {
        const dir = tempDir();
        mkdirSync(join(dir, 'locks'), {recursive: true});
        const lockPath = join(dir, 'locks', 'state.lock');
        const lock = acquireStateLock(lockPath, {timeoutMs: 200, staleAfterMs: 30_000, pollMs: 5});
        expect(() => acquireStateLock(lockPath, {timeoutMs: 50, staleAfterMs: 30_000, pollMs: 5})).toThrow(/StateLockTimeout/);
        lock.release();

        // Stale takeover: dead pid.
        writeFileSync(lockPath, JSON.stringify({pid: 999_999_999, ts: Date.now()}) + '\n');
        const lock2 = acquireStateLock(lockPath, {timeoutMs: 200, staleAfterMs: 30_000, pollMs: 5});
        lock2.release();

        // Stale takeover: old age.
        writeFileSync(lockPath, JSON.stringify({pid: process.pid, ts: Date.now() - 60_000}) + '\n');
        const lock3 = acquireStateLock(lockPath, {timeoutMs: 200, staleAfterMs: 30_000, pollMs: 5});
        lock3.release();
      });
    });

    describe('C-ATOMIC-WRITE', () => {
      it('MUST write JSON via temp+fsync+rename; fsync dir where supported', () => {
        const dir = tempDir();
        const path = join(dir, 'state.json');
        writeJsonFileAtomic(path, {v: 1, ok: true});
        const raw = readFileSync(path, 'utf8');
        expect(raw.endsWith('\n')).toBe(true);
        expect(JSON.parse(raw)).toEqual({v: 1, ok: true});

        const read = readJsonFile<{v: 1; ok: boolean}>(path, {
          parse: (x) => x as {v: 1; ok: boolean},
        });
        expect(read).toEqual({v: 1, ok: true});
      });
    });

    describe('C-VERSION', () => {
      it('MUST hard-error on unknown v', () => {
        const dir = tempDir();
        const path = join(dir, 'bad.json');
        writeFileSync(path, JSON.stringify({v: 2, data: true}) + '\n');
        expect(() => readJsonFile(path, {parse: (x) => x})).toThrow(/unsupported version/);
      });
    });

    describe('C-MIGRATION-IDEMPOTENT', () => {
      it.todo('MUST be idempotent when layout.json.v==1; never rewind cursor (migrateLegacyState)');
    });

    describe('C-MIGRATION-SEEN-INCOMPLETE', () => {
      it.todo('MUST record migration.json.seen_incomplete=true when legacy cursor exists without seen ids (migrateLegacyState)');
    });

    describe('C-STATE-DIR-CANONICAL', () => {
      it.todo('MUST treat stateDir as canonical; opencode KV optional cache only (adapter + core store)');
    });

    describe('C-DELIVERY-LOG', () => {
      it('MUST preserve MCP_EVENTS_DELIVERY_LOG env behavior', () => {
        const dir = tempDir();
        const logPath = join(dir, 'delivery.jsonl');
        delete process.env.MCP_EVENTS_DELIVERY_LOG;
        shim.recordDelivery({ts: '2026-01-01T00:00:00.000Z', watch: 'w1', name: 'n', event_id: 'e1', cursor: 'c1'});
        expect(() => readFileSync(logPath, 'utf8')).toThrow();

        process.env.MCP_EVENTS_DELIVERY_LOG = logPath;
        shim.recordDelivery({ts: '2026-01-01T00:00:00.001Z', watch: 'w1', name: 'n', event_id: 'e2', cursor: 'c2'});
        const rows = readFileSync(logPath, 'utf8').trim().split('\n').map((l) => JSON.parse(l));
        expect(rows).toEqual([
          {ts: '2026-01-01T00:00:00.001Z', watch: 'w1', name: 'n', event_id: 'e2', cursor: 'c2'},
        ]);
      });
    });
  });
}
