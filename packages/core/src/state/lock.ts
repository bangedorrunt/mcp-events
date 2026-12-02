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

function isStale(path: string, staleAfterMs: number): boolean {
  try {
    // Empty file: kill between O_EXCL create and owner-record write. Atomic
    // creation (temp + link) means no live holder ever presents this state, so
    // take over at once instead of stalling to the horizon.
    if (statSync(path).size === 0) return true;
  } catch { return true; }
  const info = readLock(path);
  if (info?.pid !== undefined && !pidAlive(info.pid)) return true;
  const ageRef = typeof info?.ts === 'number' ? info.ts : undefined;
  if (ageRef !== undefined) return Date.now() - ageRef > staleAfterMs;
  try { return Date.now() - statSync(path).mtimeMs > staleAfterMs; }
  catch { return true; }
}

function tryTakeover(path: string, staleAfterMs: number, beforeRename?: () => void): boolean {
  if (!isStale(path, staleAfterMs)) return false;
  const current = readLock(path);
  const takeover = `${path}.${randomUUID()}.takeover`;
  beforeRename?.();
  try { renameSync(path, takeover); } catch { return false; }
  const moved = readLock(takeover);
  const mismatch = (current?.token && moved?.token !== current.token) || (current?.pid && moved?.pid !== current.pid);
  if (mismatch) {
    // Put back without clobbering a newer lock.
    try { linkSync(takeover, path); } catch { /* EEXIST or missing: path already claimed */ }
    try { unlinkSync(takeover); } catch {}
    return false;
  }
  try { unlinkSync(takeover); } catch {}
  return true;
}

/** Acquire O_EXCL state lock with stale takeover by dead pid or age. Async to avoid blocking event loop. */
export async function acquireStateLock(lockPath: string, options: LockOptions = {}): Promise<LockHandle> {
  const timeoutMs = options.timeoutMs ?? 5000;
  const staleAfterMs = options.staleAfterMs ?? 30000;
  const pollMs = options.pollMs ?? 25;
  mkdirSync(dirname(lockPath), {recursive: true, mode: 0o755});
  const deadline = Date.now() + timeoutMs;
  while (true) {
    const token = randomUUID();
    const acquiredAt = Date.now();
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
      return {
        path: lockPath, pid: process.pid, token, acquiredAt,
        release() {
          if (released) return;
          released = true;
          try {
            const cur = readLock(lockPath);
            if (cur?.token === token && cur?.pid === process.pid) unlinkSync(lockPath);
          } catch {}
        },
      };
    } catch (error: any) {
      if (error?.code !== 'EEXIST') throw error;
      if (tryTakeover(lockPath, staleAfterMs, options._beforeTakeoverRename)) continue;
      if (Date.now() >= deadline) {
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
