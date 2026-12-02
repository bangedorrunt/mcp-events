import type {ChildProcess} from 'node:child_process';

/**
 * Tracked runner children for the e2e suite. Every spawned runner must die
 * with its test: kill points mid-test use killChild, and reapChildren in
 * afterEach/afterAll catches timeouts and throws between spawn and kill.
 */
const live = new Set<ChildProcess>();
const groupKill = new Set<ChildProcess>();
let leaked = 0;

export function trackChild(c: ChildProcess, opts?: {group?: boolean}): ChildProcess {
  live.add(c);
  if (opts?.group) groupKill.add(c);
  c.on('exit', () => {
    live.delete(c);
    groupKill.delete(c);
  });
  return c;
}

/** SIGKILL one child: its process group when spawned detached, else direct. */
export function killChild(c: ChildProcess): void {
  try {
    if (c.exitCode !== null || c.signalCode !== null) return;
    const pid = c.pid;
    if (typeof pid === 'number' && groupKill.has(c)) {
      try {
        process.kill(-pid, 'SIGKILL');
        return;
      } catch {
        // Not a group leader after all: fall through to direct kill.
      }
    }
    c.kill('SIGKILL');
  } catch {}
}

/**
 * SIGKILL every still-live tracked child and wait for the exits. Returns
 * survivor pids; survivors are force-removed and counted as leaks so the
 * suite fails in afterAll instead of leaking runners for hours.
 */
export async function reapChildren(graceMs = 2000): Promise<number[]> {
  const targets = [...live].filter(c => c.exitCode === null && c.signalCode === null);
  if (targets.length === 0) return [];
  for (const c of targets) killChild(c);
  const deadline = Date.now() + Math.max(0, graceMs);
  while (Date.now() < deadline) {
    if (targets.every(c => c.exitCode !== null || c.signalCode !== null)) break;
    await new Promise(r => setTimeout(r, 50));
  }
  const survivors = targets.filter(c => c.exitCode === null && c.signalCode === null);
  for (const c of survivors) {
    try {
      c.kill('SIGKILL');
    } catch {}
    live.delete(c);
    groupKill.delete(c);
  }
  leaked += survivors.length;
  return survivors.map(c => c.pid ?? -1);
}

export function leakedChildCount(): number {
  return leaked;
}

export function liveChildCount(): number {
  return [...live].filter(c => c.exitCode === null && c.signalCode === null).length;
}
