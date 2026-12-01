import {closeSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, statSync, unlinkSync, writeSync} from 'node:fs';
import {dirname, join} from 'node:path';
import {randomUUID} from 'node:crypto';

export interface LockHandle {
  path: string;
  pid: number;
  acquiredAt: number;
  release(): void;
}

export interface LockOptions {
  timeoutMs?: number;    // default 5000
  staleAfterMs?: number; // default 30000
  pollMs?: number;       // default 25
}

function sleepSync(ms: number) {
  if (ms <= 0) return;
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

function pidAlive(pid: number): boolean {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try { process.kill(pid, 0); return true; }
  catch (error: any) { return error?.code === 'EPERM'; }
}

function readLock(path: string): {pid?: number; ts?: number} | undefined {
  try {
    const raw = JSON.parse(readFileSync(path, 'utf8'));
    if (raw && typeof raw === 'object') return {pid: raw.pid, ts: raw.ts};
  } catch {}
  return undefined;
}

function isStale(path: string, staleAfterMs: number): boolean {
  const info = readLock(path);
  if (info?.pid !== undefined && !pidAlive(info.pid)) return true;
  const ageRef = typeof info?.ts === 'number' ? info.ts : undefined;
  if (ageRef !== undefined) return Date.now() - ageRef > staleAfterMs;
  try {
    const st = statSync(path);
    return Date.now() - st.mtimeMs > staleAfterMs;
  } catch { return true; }
}

function tryTakeover(path: string, staleAfterMs: number): boolean {
  if (!isStale(path, staleAfterMs)) return false;
  const takeover = `${path}.${randomUUID()}.takeover`;
  try { renameSync(path, takeover); } catch { return false; }
  try { unlinkSync(takeover); } catch {}
  return true;
}

/** Acquire O_EXCL state lock with stale takeover by dead pid or age. */
export function acquireStateLock(lockPath: string, options: LockOptions = {}): LockHandle {
  const timeoutMs = options.timeoutMs ?? 5000;
  const staleAfterMs = options.staleAfterMs ?? 30000;
  const pollMs = options.pollMs ?? 25;
  mkdirSync(dirname(lockPath), {recursive: true, mode: 0o755});
  const deadline = Date.now() + timeoutMs;
  while (true) {
    try {
      const fd = openSync(lockPath, 'wx', 0o644);
      const acquiredAt = Date.now();
      const payload = JSON.stringify({pid: process.pid, ts: acquiredAt, purpose: 'state-mutation'}) + '\n';
      try { writeSync(fd, payload, null, 'utf8'); fsyncSync(fd); } finally { closeSync(fd); }
      let released = false;
      return {
        path: lockPath, pid: process.pid, acquiredAt,
        release() {
          if (released) return;
          released = true;
          try {
            const cur = readLock(lockPath);
            if (cur?.pid === process.pid) unlinkSync(lockPath);
          } catch {}
        },
      };
    } catch (error: any) {
      if (error?.code !== 'EEXIST') throw error;
      if (tryTakeover(lockPath, staleAfterMs)) continue;
      if (Date.now() >= deadline) {
        throw new Error(`StateLockTimeout: could not acquire ${lockPath} within ${timeoutMs}ms`);
      }
      sleepSync(pollMs);
    }
  }
}

/** Run operation while holding state lock. */
export async function withStateLock<T>(lockPath: string, operation: () => Promise<T> | T, options: LockOptions = {}): Promise<T> {
  const lock = acquireStateLock(lockPath, options);
  try { return await operation(); }
  finally { lock.release(); }
}
