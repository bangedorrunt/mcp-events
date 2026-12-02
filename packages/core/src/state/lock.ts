import {closeSync, fsyncSync, linkSync, mkdirSync, openSync, readFileSync, renameSync, statSync, unlinkSync, writeSync} from 'node:fs';
import {dirname} from 'node:path';
import {randomUUID} from 'node:crypto';
import {EventsClientError, EventsClientErrorCode} from '../errors.js';

export interface LockHandle {
  path: string;
  pid: number;
  token: string;
  acquiredAt: number;
  release(): void;
}

export interface LockOptions {
  timeoutMs?: number;    // default 5000
  staleAfterMs?: number; // default 30000
  pollMs?: number;       // default 25
  /** Refresh the holder's timestamp this often; default staleAfterMs/3 capped
   * at 5 s. 0 disables. The timer is unref'd and stops on release. */
  heartbeatMs?: number;
  /** Clock for staleness decisions and record timestamps (ms). Defaults to
   * Date.now; inject a fake in tests so lock timing is deterministic. */
  now?: () => number;
  /** @internal test hook: called before takeover rename */
  _beforeTakeoverRename?: () => void;
}

function sleep(ms: number) {
  return new Promise<void>(resolve => setTimeout(resolve, Math.max(0, ms)));
}

export function pidAlive(pid: number): boolean {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try { process.kill(pid, 0); return true; }
  catch (error: any) { return error?.code === 'EPERM'; }
}

function readLock(path: string): {pid?: number; ts?: number; token?: string} | undefined {
  try {
    const raw = JSON.parse(readFileSync(path, 'utf8'));
    if (raw && typeof raw === 'object') return {pid: raw.pid, ts: raw.ts, token: raw.token};
  } catch {}
  return undefined;
}

type ObservedLock =
  | {present: true; size: number; mtimeMs: number; info: {pid?: number; ts?: number; token?: string} | undefined}
  | {present: false};

/** Read the lock file once. Callers must decide on THIS record: a fresh lock
 * published afterwards must never be mistaken for the observed one. */
function observeLock(path: string): ObservedLock {
  let st: {size: number; mtimeMs: number};
  try {
    const s = statSync(path);
    st = {size: s.size, mtimeMs: s.mtimeMs};
  } catch {
    return {present: false};
  }
  return {present: true, size: st.size, mtimeMs: st.mtimeMs, info: readLock(path)};
}

function isStaleRecord(rec: ObservedLock, staleAfterMs: number, now: number): boolean {
  if (!rec.present) return false;
  // Empty file: kill after create/link. Atomic creation means no live holder
  // ever presents this state, so take over at once instead of stalling.
  if (rec.size === 0) return true;
  // A live local holder never goes stale by age: a slow fsync or a long
  // migration holds the lock past any horizon, and taking it mid-write would
  // leave two writers. The holder heartbeats its timestamp instead, so the
  // record always shows recent life; only a dead pid (or a pid-less legacy
  // record past the horizon) is taken over.
  if (rec.info?.pid !== undefined) return !pidAlive(rec.info.pid);
  // No pid to check: fall back to the record timestamp, then mtime.
  const ageRef = typeof rec.info?.ts === 'number' ? rec.info.ts : rec.mtimeMs;
  if (ageRef === undefined) return true;
  return now - ageRef > staleAfterMs;
}

function tryTakeover(path: string, staleAfterMs: number, now: number, beforeRename?: () => void): boolean {
  const current = observeLock(path);
  if (!isStaleRecord(current, staleAfterMs, now)) return false;
  const takeover = `${path}.${randomUUID()}.takeover`;
  beforeRename?.();
  try { renameSync(path, takeover); } catch { return false; }
  const moved = readLock(takeover);
  // Compare against the single observed record, never a fresh read: a lock
  // published between the observation and the rename must be put back, not
  // unlinked (that would leave two writers believing they hold the lock).
  const cur = current.present ? current.info : undefined;
  const sameToken = (cur?.token ?? null) === (moved?.token ?? null);
  const samePid = (cur?.pid ?? null) === (moved?.pid ?? null);
  if (!sameToken || !samePid) {
    // Put back without clobbering a newer lock.
    try { linkSync(takeover, path); } catch { /* EEXIST or missing: path already claimed */ }
    try { unlinkSync(takeover); } catch {}
    return false;
  }
  try { unlinkSync(takeover); } catch {}
  return true;
}

/** Refresh the holder timestamp so the record always shows recent life.
 * Skips when the lock is gone or belongs to someone else: a heartbeat must
 * never clobber a successor. Safe against takeovers racing it: a contender
 * only takes over a dead pid (or pid-less record), and a dead process does
 * not heartbeat. */
function heartbeatLock(path: string, token: string, now: number): void {
  try {
    const cur = readLock(path);
    if (!cur || cur.token !== token || cur.pid !== process.pid) return;
    const tmp = `${path}.${process.pid}.${token}.beat`;
    const payload = JSON.stringify({pid: process.pid, ts: now, token, purpose: 'state-mutation'}) + '\n';
    const fd = openSync(tmp, 'w', 0o644);
    try { writeSync(fd, payload, null, 'utf8'); fsyncSync(fd); } finally { closeSync(fd); }
    try { renameSync(tmp, path); }
    finally { try { unlinkSync(tmp); } catch {} }
  } catch {}
}

/** Acquire O_EXCL state lock; a stale lock (dead pid, empty, or pid-less past
 * the horizon) is taken over. A live holder never loses the lock by age.
 * Async to avoid blocking event loop. */
export async function acquireStateLock(lockPath: string, options: LockOptions = {}): Promise<LockHandle> {
  const timeoutMs = options.timeoutMs ?? 5000;
  const staleAfterMs = options.staleAfterMs ?? 30000;
  const pollMs = options.pollMs ?? 25;
  const now = options.now ?? Date.now;
  const heartbeatMs = options.heartbeatMs ?? Math.min(Math.floor(staleAfterMs / 3), 5000);
  mkdirSync(dirname(lockPath), {recursive: true, mode: 0o755});
  const deadline = now() + timeoutMs;
  while (true) {
    const token = randomUUID();
    const acquiredAt = now();
    const payload = JSON.stringify({pid: process.pid, ts: acquiredAt, token, purpose: 'state-mutation'}) + '\n';
    // Atomic publish: write the owner record to a temp file, fsync, then link
    // it to the lock path (link fails EEXIST like O_EXCL). A killed holder
    // leaves either nothing or a complete record — never a half-written lock.
    const tmp = `${lockPath}.${process.pid}.${token}.tmp`;
    try {
      const fd = openSync(tmp, 'w', 0o644);
      try { writeSync(fd, payload, null, 'utf8'); fsyncSync(fd); } finally { closeSync(fd); }
      try {
        linkSync(tmp, lockPath);
      } finally {
        try { unlinkSync(tmp); } catch {}
      }
      let released = false;
      let beat: ReturnType<typeof setInterval> | undefined;
      const stopBeat = () => { if (beat !== undefined) { clearInterval(beat); beat = undefined; } };
      if (heartbeatMs > 0) {
        beat = setInterval(() => heartbeatLock(lockPath, token, now()), heartbeatMs);
        beat.unref?.();
      }
      return {
        path: lockPath, pid: process.pid, token, acquiredAt,
        release() {
          if (released) return;
          released = true;
          stopBeat();
          try {
            const cur = readLock(lockPath);
            if (cur?.token === token && cur?.pid === process.pid) unlinkSync(lockPath);
          } catch {}
        },
      };
    } catch (error: any) {
      if (error?.code !== 'EEXIST') throw error;
      if (tryTakeover(lockPath, staleAfterMs, now(), options._beforeTakeoverRename)) continue;
      if (now() >= deadline) {
        throw new EventsClientError(EventsClientErrorCode.StateLockTimeout, `StateLockTimeout: could not acquire ${lockPath} within ${timeoutMs}ms`, {details: {path: lockPath, timeoutMs}});
      }
      await sleep(pollMs);
    }
  }
}

/** Run operation while holding state lock. */
export async function withStateLock<T>(lockPath: string, operation: () => Promise<T> | T, options: LockOptions = {}): Promise<T> {
  const lock = await acquireStateLock(lockPath, options);
  try { return await operation(); }
  finally { lock.release(); }
}
