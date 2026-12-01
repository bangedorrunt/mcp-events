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

/** Acquire O_EXCL state lock with stale takeover by dead pid or age. */
export function acquireStateLock(_lockPath: string, _options?: LockOptions): LockHandle {
  throw new Error("NotImplemented: acquireStateLock");
}

/** Run operation while holding state lock. */
export async function withStateLock<T>(_lockPath: string, _operation: () => Promise<T> | T, _options?: LockOptions): Promise<T> {
  throw new Error("NotImplemented: withStateLock");
}
