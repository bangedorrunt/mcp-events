import {readFileSync, realpathSync} from 'node:fs';
import {homedir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {z} from 'zod';
import {isProcessAlive, readRuntimePointer} from './host/ipc.js';

export function resolveStatusPaths(
  argv: readonly string[] = [],
  env: NodeJS.ProcessEnv = process.env,
  homeDir = homedir(),
  checkPid: (pid: number) => boolean = isProcessAlive,
): string[] {
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--data-dir' && argv[i + 1]) return [join(argv[i + 1]!, 'status.json')];
    if (arg?.startsWith('--data-dir=')) return [join(arg.slice('--data-dir='.length), 'status.json')];
  }
  const candidates: string[] = [];
  if (env.PLUGIN_DATA) candidates.push(join(env.PLUGIN_DATA, 'status.json'));
  if (env.MCP_EVENTS_DATA_DIR) candidates.push(join(env.MCP_EVENTS_DATA_DIR, 'status.json'));
  if (!candidates.length) {
    const pointer = readRuntimePointer(homeDir, checkPid);
    if (pointer) candidates.push(pointer.statusPath);
  }
  candidates.push(join(homeDir, '.gemini', 'config', 'mcp-events', 'status.json'));
  candidates.push(join(homeDir, '.gemini', 'config', 'mcp-events-state', 'status.json'));
  return [...new Set(candidates)];
}

export function formatStatusLine(snapshot: {
  readonly version?: number | undefined;
  readonly pid?: number | undefined;
  readonly watching?: number | undefined;
  readonly queued?: number | undefined;
  readonly failing?: number | undefined;
  readonly degraded?: boolean | undefined;
}, checkPid: (pid: number) => boolean = isProcessAlive): string {
  if (snapshot.version !== 1) return '';
  if (typeof snapshot.pid === 'number' && !checkPid(snapshot.pid)) return '';
  const watching = typeof snapshot.watching === 'number' && snapshot.watching > 0 ? snapshot.watching : 0;
  const queued = typeof snapshot.queued === 'number' && snapshot.queued > 0 ? snapshot.queued : 0;
  const failing = typeof snapshot.failing === 'number' && snapshot.failing > 0 ? snapshot.failing : 0;
  const degraded = snapshot.degraded === true;

  const parts: string[] = [];
  if (watching > 0) parts.push(`${watching} watching`);
  if (queued > 0) parts.push(`${queued} queued`);
  if (failing > 0) parts.push(`${failing} failing`);
  if (degraded) parts.push('degraded');
  if (!parts.length) return '';
  return `events: ${parts.join(' · ')}`;
}

const statusSnapshotSchema = z.strictObject({
  version: z.literal(1).optional(),
  pid: z.number().optional(),
  watching: z.number().optional(),
  queued: z.number().optional(),
  failing: z.number().optional(),
  degraded: z.boolean().optional(),
}).catchall(z.unknown());

export function readStatusLine(options: {
  argv?: readonly string[];
  env?: NodeJS.ProcessEnv;
  homeDir?: string;
  checkPid?: (pid: number) => boolean;
} = {}): string {
  const paths = resolveStatusPaths(options.argv, options.env, options.homeDir, options.checkPid);
  for (const statusPath of paths) {
    try {
      const parsed = statusSnapshotSchema.safeParse(JSON.parse(readFileSync(statusPath, 'utf8')));
      if (!parsed.success) continue;
      const line = formatStatusLine(parsed.data, options.checkPid);
      if (line) return line;
    } catch {
      // Missing or unreadable status file fails open.
    }
  }
  return '';
}

function isDirectRun(metaUrl: string): boolean {
  if (!process.argv[1]) return false;
  try {
    return realpathSync(process.argv[1]) === realpathSync(fileURLToPath(metaUrl));
  } catch {
    return false;
  }
}

if (isDirectRun(import.meta.url)) {
  const line = readStatusLine({argv: process.argv.slice(2)});
  if (line) process.stdout.write(`${line}\n`);
  process.exit(0);
}
