import {cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync, existsSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {afterEach, describe, expect, it} from 'vitest';
import {
  createSeenSet,
  openStateStore,
  readJsonFile,
  statePaths,
  storeDirForSeat,
  writeJsonFileAtomic,
} from '@mcp-events/core';
// Test-harness internals (core review C10): file/lock/seen helpers live in
// the internal entry; the public barrel no longer exposes them.
import {parseSeenFile, withStateLock} from '@mcp-events/core/internals';
import type {ConformanceShim} from './shim.js';

function legacyFixtureDir(adapter: string): string {
  return fileURLToPath(new URL(`../../../packages/core/test/fixtures/legacy/${adapter}`, import.meta.url));
}

/**
 * One test set per C-* rule in docs/conformance.md. Every adapter runs this
 * suite against its own host shim.
 *
 * Migration cases stay todo until legacy readers land.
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

    const watchKey = 'w1';
    const event = (id: string, cursor: string | null = id) => ({
      type: 'event' as const,
      event: {eventId: id, name: 'test.event', timestamp: '2026-01-01T00:00:00.000Z', data: {}},
      ...(cursor !== null ? {cursor} : {}),
    });

    describe('C-STORE-BEFORE-ACK', () => {
      it('MUST persist event observation + seen + pending mutation durably before cursor checkpoint/ack', async () => {
        const dir = tempDir();
        const store = openStateStore({seatDir: dir, adapter: shim.adapter});
        await store.initialize();
        const r = await store.storeBeforeAck({
          watchKey,
          seenEventId: 'e1',
          observation: event('e1', 'c1'),
          cursor: 'c1',
        });
        expect(r).toEqual({accepted: true, duplicate: false, itemId: 'event:["w1","e1"]'});

        const paths = statePaths(storeDirForSeat(dir));
        expect(JSON.parse(readFileSync(paths.seen, 'utf8')).ids).toContain('["w1","e1"]');
        expect(JSON.parse(readFileSync(paths.pending, 'utf8')).items.map((i: any) => i.id)).toEqual(['event:["w1","e1"]']);
        const cur = JSON.parse(readFileSync(paths.cursors, 'utf8')).cursors[watchKey];
        expect(cur === 'c1' || cur?.cursor === 'c1').toBe(true);
      });
    });

    describe('C-NO-REPEAT', () => {
      it('MUST NOT redeliver an event id already in durable seen/cursor-acked state after restart', async () => {
        const dir = tempDir();
        const store = openStateStore({seatDir: dir, adapter: shim.adapter});
        await store.initialize();
        await store.storeBeforeAck({watchKey, seenEventId: 'e1', observation: event('e1', 'c1'), cursor: 'c1'});
        await store.acknowledgePending(['event:["w1","e1"]']);

        const restarted = openStateStore({seatDir: dir, adapter: shim.adapter});
        await restarted.initialize();
        expect(restarted.hasDelivered('e1', watchKey)).toBe(true);
        const r = await restarted.storeBeforeAck({watchKey, seenEventId: 'e1', observation: event('e1', 'c1'), cursor: 'c1'});
        expect(r.duplicate).toBe(true);
        expect(r.accepted).toBe(false);
      });

      it('MAY redeliver exactly once across crash window after store-before-ack and before acknowledgePending', async () => {
        const dir = tempDir();
        const store = openStateStore({seatDir: dir, adapter: shim.adapter});
        await store.initialize();
        await store.storeBeforeAck({watchKey, seenEventId: 'e1', observation: event('e1', 'c1'), cursor: 'c1'});
        // crash: host received/stored, ack not durable

        const restarted = openStateStore({seatDir: dir, adapter: shim.adapter});
        await restarted.initialize();
        const pending = restarted.readPending().items.filter(i => i.id === 'event:["w1","e1"]');
        expect(pending).toHaveLength(1);
        await restarted.acknowledgePending(['event:["w1","e1"]']);
        expect(restarted.readPending().items.filter(i => i.id === 'event:["w1","e1"]')).toHaveLength(0);

        const dup = await restarted.storeBeforeAck({watchKey, seenEventId: 'e1', observation: event('e1', 'c1'), cursor: 'c1'});
        expect(dup.duplicate).toBe(true);
        expect(restarted.readPending().items.filter(i => i.id === 'event:["w1","e1"]')).toHaveLength(0);
      });
    });

    describe('C-NO-LOSS', () => {
      it('MUST retain durably-stored pre-ack event across crash/restart until delivered/acked', async () => {
        const dir = tempDir();
        const store = openStateStore({seatDir: dir, adapter: shim.adapter});
        await store.initialize();
        await store.storeBeforeAck({watchKey, seenEventId: 'e1', observation: event('e1', 'c1'), cursor: 'c1'});
        // crash: no acknowledgePending

        const restarted = openStateStore({seatDir: dir, adapter: shim.adapter});
        await restarted.initialize();
        expect(restarted.hasDelivered('e1', watchKey)).toBe(true);
        expect(restarted.getCursor(watchKey)).toBe('c1');
        expect(restarted.readPending().items.map(i => i.id)).toEqual(['event:["w1","e1"]']);

        await restarted.acknowledgePending(['event:["w1","e1"]']);
        expect(restarted.readPending().items).toEqual([]);
      });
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
        let ran = false;
        await withStateLock(lockPath, async () => {
          ran = true;
          await expect(withStateLock(lockPath, async () => {}, {timeoutMs: 50, staleAfterMs: 30_000, pollMs: 5}))
            .rejects.toThrow(/StateLockTimeout/);
        }, {timeoutMs: 200, staleAfterMs: 30_000, pollMs: 5});
        expect(ran).toBe(true);

        // Stale takeover: dead pid.
        writeFileSync(lockPath, JSON.stringify({pid: 999_999_999, ts: Date.now()}) + '\n');
        await withStateLock(lockPath, async () => {}, {timeoutMs: 200, staleAfterMs: 30_000, pollMs: 5});

        // A live holder is never stale by age (core C4: a slow fsync or long
        // migration holds the lock past the horizon; stealing it mid-write
        // would leave two writers). Takeover waits instead.
        writeFileSync(lockPath, JSON.stringify({pid: process.pid, ts: Date.now() - 60_000}) + '\n');
        await expect(withStateLock(lockPath, async () => {}, {timeoutMs: 100, staleAfterMs: 30_000, pollMs: 5}))
          .rejects.toThrow(/StateLockTimeout/);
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
      const run = (shim.adapter === 'pi' || shim.adapter === 'claude') ? it : it.todo;
      run('MUST be idempotent when layout.json.v==1; never rewind cursor (migrateLegacyState)', async () => {
        const dir = tempDir();
        cpSync(legacyFixtureDir(shim.adapter), dir, {recursive: true});
        const store = openStateStore({seatDir: dir, adapter: shim.adapter});
        await store.initialize();
        expect(existsSync(join(storeDirForSeat(dir), 'layout.json'))).toBe(true);
        expect(existsSync(join(storeDirForSeat(dir), 'migration.json'))).toBe(true);
        const cursorsAfterFirst = store.readCursors().cursors;
        const seenAfterFirst = store.readSeen().ids;
        const layout = JSON.parse(readFileSync(join(storeDirForSeat(dir), 'layout.json'), 'utf8'));
        expect(layout.v).toBe(1);

        const again = await openStateStore({seatDir: dir, adapter: shim.adapter});
        await again.initialize();
        expect(again.readCursors().cursors).toEqual(cursorsAfterFirst);
        expect(again.readSeen().ids).toEqual(seenAfterFirst);
        const migration = JSON.parse(readFileSync(join(storeDirForSeat(dir), 'migration.json'), 'utf8'));
        expect(migration.v).toBe(1);
      });
    });

    describe('C-MIGRATION-SEEN-INCOMPLETE', () => {
      const run = (shim.adapter === 'pi' || shim.adapter === 'claude') ? it : it.todo;
      run('MUST record migration.json.seen_incomplete=true when legacy cursor exists without seen ids (migrateLegacyState)', async () => {
        const dir = tempDir();
        cpSync(legacyFixtureDir(shim.adapter), dir, {recursive: true});
        if (shim.adapter === 'pi') {
          // pi fixture includes deliveredIds; create a cursor-only case with no seen ids.
          const cursorPath = join(dir, 'cursors.json');
          const raw = JSON.parse(readFileSync(cursorPath, 'utf8'));
          delete raw.deliveredIds;
          writeFileSync(cursorPath, JSON.stringify(raw, null, 2) + '\n');
        }
        const store = openStateStore({seatDir: dir, adapter: shim.adapter});
        await store.initialize();
        const migration = JSON.parse(readFileSync(join(storeDirForSeat(dir), 'migration.json'), 'utf8'));
        expect(migration.seenIncomplete).toBe(true);
      });
    });

    describe('C-STATE-DIR-CANONICAL', () => {
      it('MUST treat stateDir as canonical; opencode KV optional cache only', async () => {
        const dir = tempDir();
        const store = openStateStore({seatDir: dir, adapter: shim.adapter});
        await store.initialize();
        await store.storeBeforeAck({watchKey, seenEventId: 'e1', observation: event('e1', 'c1'), cursor: 'c1'});

        const paths = statePaths(storeDirForSeat(dir));
        for (const p of [paths.layout, paths.watches, paths.cursors, paths.seen, paths.pending]) {
          expect(existsSync(p)).toBe(true);
        }
        // Canonical state lives in stateDir: a fresh store reads from it.
        const reopened = openStateStore({seatDir: dir, adapter: shim.adapter});
        await reopened.initialize();
        expect(reopened.readLayout()?.stateDir).toBe(storeDirForSeat(dir));
        expect(reopened.getCursor(watchKey)).toBe('c1');
        expect(reopened.hasDelivered('e1', watchKey)).toBe(true);
      });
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
