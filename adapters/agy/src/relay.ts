import {execFile} from 'node:child_process';
import {realpathSync} from 'node:fs';
import {homedir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {ipcCall, readRuntimePointer, resolveSocketPath} from './host/ipc.js';

export type RelayNextResult = {
  conversationId?: string;
  batch: {batchId: string; count: number; text: string} | null;
  notices: string[];
};

export type RelayDeps = {
  socketPath?: string;
  resolveSocketPath?: () => string;
  env?: NodeJS.ProcessEnv;
  fetchImpl?: typeof fetch;
  execAgentApi?: (exe: string, args: string[], signal?: AbortSignal) => Promise<boolean>;
  callIpc?: <T>(socketPath: string, method: 'relay_next' | 'relay_ack', params: Record<string, unknown>, options?: {timeoutMs?: number; signal?: AbortSignal}) => Promise<T>;
  waitMs?: number;
  log?: (text: string) => void;
};

function explicitDataDir(argv: readonly string[] = [], env: NodeJS.ProcessEnv = process.env): string | undefined {
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--data-dir' && argv[i + 1]) return argv[i + 1]!;
    if (arg?.startsWith('--data-dir=')) return arg.slice('--data-dir='.length);
  }
  if (env.PLUGIN_DATA) return env.PLUGIN_DATA;
  if (env.MCP_EVENTS_DATA_DIR) return env.MCP_EVENTS_DATA_DIR;
  return undefined;
}

export function resolveRelaySocketPath(
  argv: readonly string[] = [],
  env: NodeJS.ProcessEnv = process.env,
  homeDir = homedir(),
  checkPid?: (pid: number) => boolean,
): string {
  const explicit = explicitDataDir(argv, env);
  if (explicit) return resolveSocketPath(explicit);
  const pointer = readRuntimePointer(homeDir, checkPid);
  if (pointer) return pointer.socketPath;
  return resolveSocketPath(join(homeDir, '.gemini', 'config', 'mcp-events'));
}

export async function checkConversationIdle(
  conversationId: string,
  env: NodeJS.ProcessEnv = process.env,
  fetchImpl: typeof fetch = fetch,
  signal?: AbortSignal,
): Promise<boolean> {
  const lsAddress = env.ANTIGRAVITY_LS_ADDRESS?.trim();
  const csrfToken = env.ANTIGRAVITY_CSRF_TOKEN?.trim();
  if (!lsAddress || !csrfToken) return true;
  const baseUrl = lsAddress.startsWith('http://') || lsAddress.startsWith('https://')
    ? lsAddress
    : `http://${lsAddress}`;
  const response = await fetchImpl(`${baseUrl}/product.v1.ConversationService/GetConversation`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Connect-Protocol-Version': '1',
      'x-antigravity-csrf-token': csrfToken,
    },
    body: JSON.stringify({conversationId}),
    ...(signal !== undefined ? {signal} : {}),
  });
  if (!response.ok) return false;
  const payload = await response.json() as {state?: {runState?: string}};
  return payload.state?.runState === 'RUN_STATE_IDLE';
}

export function sendViaAgentApi(
  exe: string,
  args: string[],
  signal?: AbortSignal,
): Promise<boolean> {
  return new Promise<boolean>(resolveSend => {
    execFile(exe, args, {timeout: 15_000, signal}, error => {
      resolveSend(!error);
    });
  });
}

export async function relayOnce(
  deps: RelayDeps,
  signal?: AbortSignal,
): Promise<'delivered' | 'deferred' | 'empty' | 'failed'> {
  const env = deps.env ?? process.env;
  const callIpc = deps.callIpc ?? ipcCall;
  const fetchImpl = deps.fetchImpl ?? fetch;
  const execAgentApi = deps.execAgentApi ?? sendViaAgentApi;
  const waitMs = deps.waitMs ?? 20_000;
  const socketPath = deps.resolveSocketPath ? deps.resolveSocketPath() : deps.socketPath;
  if (!socketPath) throw new Error('Relay requires a socketPath or resolveSocketPath');

  const next = await callIpc<RelayNextResult>(
    socketPath,
    'relay_next',
    {waitMs},
    {timeoutMs: waitMs + 5000, ...(signal !== undefined ? {signal} : {})},
  );
  if (!next.batch || !next.conversationId) return 'empty';

  const {conversationId, batch} = next;
  let idle = false;
  try {
    idle = await checkConversationIdle(conversationId, env, fetchImpl, signal);
  } catch (error) {
    deps.log?.(`GetConversation check failed for ${conversationId}: ${error instanceof Error ? error.message : String(error)}`);
    idle = false;
  }

  if (!idle) {
    await callIpc(socketPath, 'relay_ack', {
      conversationId,
      batchId: batch.batchId,
      delivered: false,
    }, {timeoutMs: 3000, ...(signal !== undefined ? {signal} : {})}).catch(() => {});
    return 'deferred';
  }

  const exe = env.ANTIGRAVITY_AGENTAPI_EXE?.trim() || 'agentapi';
  const delivered = await execAgentApi(
    exe,
    ['send-message', '--title=MCP Events', conversationId, batch.text],
    signal,
  );

  await callIpc(socketPath, 'relay_ack', {
    conversationId,
    batchId: batch.batchId,
    delivered,
  }, {timeoutMs: 3000, ...(signal !== undefined ? {signal} : {})}).catch(() => {});

  return delivered ? 'delivered' : 'failed';
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0 || signal.aborted) return Promise.resolve();
  return new Promise(resolveSleep => {
    const done = () => {
      clearTimeout(timer);
      signal.removeEventListener('abort', done);
      resolveSleep();
    };
    const timer = setTimeout(done, ms);
    signal.addEventListener('abort', done, {once: true});
  });
}

export async function runRelayLoop(deps: RelayDeps, signal: AbortSignal): Promise<void> {
  let backoffMs = 500;
  while (!signal.aborted) {
    try {
      const outcome = await relayOnce(deps, signal);
      if (outcome === 'delivered' || outcome === 'empty') {
        backoffMs = 500;
      } else if (outcome === 'deferred') {
        await sleep(1000, signal);
      } else {
        await sleep(backoffMs, signal);
        backoffMs = Math.min(30_000, backoffMs * 2);
      }
    } catch (error) {
      if (signal.aborted) break;
      deps.log?.(`Relay poll error: ${error instanceof Error ? error.message : String(error)}`);
      await sleep(backoffMs, signal);
      backoffMs = Math.min(30_000, backoffMs * 2);
    }
  }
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
  const args = process.argv.slice(2);
  const controller = new AbortController();
  const stop = () => controller.abort();
  process.on('SIGTERM', stop);
  process.on('SIGINT', stop);
  const log = (text: string) => process.stderr.write(`[mcp-events-relay] ${text}\n`);
  void runRelayLoop({
    resolveSocketPath: () => resolveRelaySocketPath(args),
    log,
  }, controller.signal).finally(() => process.exit(0));
}
