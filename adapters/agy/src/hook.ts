import {realpathSync} from 'node:fs';
import {homedir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {ipcCall, isProcessAlive, readRuntimePointer, resolveSocketPath} from './host/ipc.js';

export type HookEventName = 'session-start' | 'pre-invocation' | 'post-invocation' | 'stop';

export type HookInput = {
  conversationId?: string;
  workspacePaths?: string[];
  cwd?: string;
  hookEventName?: string;
  continuationActive?: boolean;
  terminationReason?: string;
  executionNum?: number;
};

export type HookOutput = {
  injectSteps?: Array<{
    systemMessage: {
      systemMessage: string;
    };
  }>;
  terminationBehavior?: 'force_continue' | 'terminate';
  decision?: 'continue' | 'stop';
  reason?: string;
};

type RegisterSessionResult = {
  ok: boolean;
  watching: number;
  queued: number;
  failing: number;
  persistence: 'persistent' | 'memory' | 'degraded';
  warning?: string;
};

type HookDrainResult = {
  batch: {batchId: string; count: number; text: string} | null;
  notices: string[];
  continuationsRemaining: number;
};

function explicitHookDataDir(argv: readonly string[] = [], env: NodeJS.ProcessEnv = process.env): string | undefined {
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--data-dir' && argv[i + 1]) return argv[i + 1]!;
    if (arg?.startsWith('--data-dir=')) return arg.slice('--data-dir='.length);
  }
  return env.PLUGIN_DATA || env.MCP_EVENTS_DATA_DIR || undefined;
}

export function resolveHookDataDir(argv: readonly string[] = [], env: NodeJS.ProcessEnv = process.env, homeDir = homedir()): string {
  return explicitHookDataDir(argv, env)
    || join(homeDir, '.gemini', 'config', 'mcp-events');
}

export function resolveHookSocketPath(
  argv: readonly string[] = [],
  env: NodeJS.ProcessEnv = process.env,
  homeDir = homedir(),
  checkPid: (pid: number) => boolean = isProcessAlive,
): string {
  const explicit = explicitHookDataDir(argv, env);
  if (explicit) return resolveSocketPath(explicit);
  const pointer = readRuntimePointer(homeDir, checkPid);
  if (pointer) return pointer.socketPath;
  return resolveSocketPath(join(homeDir, '.gemini', 'config', 'mcp-events'));
}

function formatSessionMarkdown(result: RegisterSessionResult): string | undefined {
  const parts: string[] = [];
  if (result.watching > 0) parts.push(`${result.watching} active watch${result.watching === 1 ? '' : 'es'}`);
  if (result.queued > 0) parts.push(`${result.queued} queued`);
  if (result.failing > 0) parts.push(`${result.failing} failing`);
  if (result.persistence === 'degraded') parts.push('degraded memory persistence');
  if (!parts.length) return undefined;
  return `**MCP Events:** ${parts.join(' · ')}`;
}

export async function runHook(
  event: HookEventName,
  input: HookInput,
  options: {socketPath: string; timeoutMs?: number},
): Promise<HookOutput> {
  const timeoutMs = options.timeoutMs ?? 3000;
  const conversationId = typeof input.conversationId === 'string' && input.conversationId.trim()
    ? input.conversationId.trim()
    : 'default';
  const sessionParams = {
    conversationId,
    workspacePaths: Array.isArray(input.workspacePaths) ? input.workspacePaths : undefined,
    cwd: typeof input.cwd === 'string' ? input.cwd : undefined,
  };

  try {
    switch (event) {
      case 'session-start': {
        const reg = await ipcCall<RegisterSessionResult>(options.socketPath, 'register_session', sessionParams, {timeoutMs});
        const summary = formatSessionMarkdown(reg);
        if (!summary) return {};
        // Omit systemMessage.metadata: AGY's hookcaller panics converting string metadata values to proto messages.
        return {
          injectSteps: [{
            systemMessage: {
              systemMessage: summary,
            },
          }],
        };
      }
      case 'pre-invocation': {
        const drained = await ipcCall<HookDrainResult>(
          options.socketPath,
          'hook_drain',
          {...sessionParams, hookEvent: 'pre-invocation'},
          {timeoutMs},
        );
        if (!drained.batch) return {};
        return {
          injectSteps: [{
            systemMessage: {
              systemMessage: drained.batch.text,
            },
          }],
        };
      }
      case 'post-invocation': {
        const drained = await ipcCall<HookDrainResult>(
          options.socketPath,
          'hook_drain',
          {...sessionParams, hookEvent: 'post-invocation'},
          {timeoutMs},
        );
        if (!drained.batch) return {};
        return {
          injectSteps: [{
            systemMessage: {
              systemMessage: drained.batch.text,
            },
          }],
          terminationBehavior: 'force_continue',
        };
      }
      case 'stop': {
        if (input.continuationActive === true) return {};
        if (input.terminationReason && input.terminationReason !== 'NO_TOOL_CALL') return {};
        const drained = await ipcCall<HookDrainResult>(
          options.socketPath,
          'hook_drain',
          {...sessionParams, hookEvent: 'stop', continuationActive: false},
          {timeoutMs},
        );
        if (!drained.batch) return {};
        return {
          decision: 'continue',
          reason: drained.batch.text,
        };
      }
    }
  } catch {
    // Hooks always fail open so an unavailable bridge never blocks a turn.
    return {};
  }
}

async function readStdinJson(timeoutMs = 1500): Promise<HookInput> {
  if (process.stdin.isTTY) return {};
  return new Promise<HookInput>(resolveInput => {
    const chunks: Buffer[] = [];
    let settled = false;
    const finish = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      const raw = Buffer.concat(chunks).toString('utf8').trim();
      if (!raw) { resolveInput({}); return; }
      try {
        const parsed = JSON.parse(raw);
        resolveInput(typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed) ? parsed as HookInput : {});
      } catch {
        resolveInput({});
      }
    };
    const timer = setTimeout(finish, timeoutMs);
    timer.unref();
    process.stdin.on('data', chunk => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
    process.stdin.on('end', finish);
    process.stdin.on('error', finish);
  });
}

function isDirectRun(metaUrl: string): boolean {
  if (!process.argv[1]) return false;
  try {
    return realpathSync(process.argv[1]) === realpathSync(fileURLToPath(metaUrl));
  } catch {
    return false;
  }
}

async function main() {
  const args = process.argv.slice(2);
  const event = args.find(arg => !arg.startsWith('--')) as HookEventName | undefined;
  if (!event || !['session-start', 'pre-invocation', 'post-invocation', 'stop'].includes(event)) {
    process.stdout.write('{}\n');
    process.exit(0);
  }
  const socketPath = resolveHookSocketPath(args);
  const input = await readStdinJson();
  const output = await runHook(event, input, {socketPath, timeoutMs: 3000});
  process.stdout.write(`${JSON.stringify(output)}\n`);
  process.exit(0);
}

if (isDirectRun(import.meta.url)) {
  void main().catch(() => {
    process.stdout.write('{}\n');
    process.exit(0);
  });
}
