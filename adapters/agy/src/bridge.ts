import {homedir} from 'node:os';
import {join} from 'node:path';
import {StdioServerTransport} from '@modelcontextprotocol/sdk/server/stdio.js';
import {
  IpcServer,
  removeRuntimePointer,
  resolveSocketPath,
  writeRuntimePointer,
} from './host/ipc.js';
import {BridgeManager} from './host/manager.js';
import {createServer} from './host/server.js';
import {writeLoadMarker} from './load-marker.js';

function parseDataDir(argv: readonly string[]): string {
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--data-dir' && argv[i + 1]) return argv[i + 1]!;
    if (arg?.startsWith('--data-dir=')) return arg.slice('--data-dir='.length);
  }
  return process.env.PLUGIN_DATA
    || process.env.MCP_EVENTS_DATA_DIR
    || join(homedir(), '.gemini', 'config', 'mcp-events');
}

const dataDir = parseDataDir(process.argv.slice(2));
const log = (text: string) => process.stderr.write(`[mcp-events] ${text}\n`);

const bridge = new BridgeManager({dataDir, log});
writeLoadMarker(bridge.stateRoot, {package: 'agy-mcp-events'});
const server = createServer(bridge);

const ipc = new IpcServer(resolveSocketPath(dataDir), async (method, params, signal) => {
  const conversationId = typeof params.conversationId === 'string' && params.conversationId.trim()
    ? params.conversationId.trim()
    : 'default';
  switch (method) {
    case 'register_session':
      return bridge.registerSession(conversationId, {
        workspacePaths: Array.isArray(params.workspacePaths) ? params.workspacePaths as string[] : undefined,
        cwd: typeof params.cwd === 'string' ? params.cwd : undefined,
        resetContinuations: true,
      });
    case 'hook_drain':
      return bridge.hookDrain(conversationId, {
        hookEvent: typeof params.hookEvent === 'string' ? params.hookEvent : undefined,
        continuationActive: params.continuationActive === true,
        workspacePaths: Array.isArray(params.workspacePaths) ? params.workspacePaths as string[] : undefined,
        cwd: typeof params.cwd === 'string' ? params.cwd : undefined,
      });
    case 'relay_next':
      return bridge.relayNext({
        conversationId: typeof params.conversationId === 'string' && params.conversationId.trim()
          ? params.conversationId.trim()
          : undefined,
        waitMs: typeof params.waitMs === 'number' ? params.waitMs : undefined,
      }, signal);
    case 'relay_ack': {
      if (typeof params.batchId !== 'string' || !params.batchId) {
        throw new Error('batchId is required');
      }
      return bridge.relayAck({
        conversationId,
        batchId: params.batchId,
        delivered: params.delivered !== false,
      });
    }
    case 'status': {
      const snapshot = bridge.statusSnapshot();
      if (typeof params.conversationId === 'string' && params.conversationId.trim()) {
        return {
          ...snapshot,
          conversation: snapshot.conversations[conversationId] ?? null,
        };
      }
      return snapshot;
    }
    case 'reload':
      return bridge.reload(typeof params.conversationId === 'string' && params.conversationId.trim()
        ? params.conversationId.trim()
        : undefined);
  }
}, log);

let exiting = false;
async function shutdown() {
  if (exiting) return;
  exiting = true;
  const timer = setTimeout(() => process.exit(0), 5000);
  timer.unref();
  removeRuntimePointer(process.pid);
  await ipc.close().catch(() => {});
  await bridge.close().catch(() => {});
  process.exit(0);
}

process.stdin.on('end', () => void shutdown());
process.stdin.on('close', () => void shutdown());
process.on('SIGTERM', () => void shutdown());
process.on('SIGINT', () => void shutdown());

await server.connect(new StdioServerTransport());

try {
  await ipc.start();
  writeRuntimePointer({
    version: 1,
    pid: process.pid,
    dataDir: bridge.dataDir,
    socketPath: ipc.socketPath,
    statusPath: bridge.statusPath,
    updatedAt: Date.now(),
  });
} catch (error) {
  log(`IPC server could not start: ${error instanceof Error ? error.message : String(error)}`);
}

bridge.writeStatusSnapshot();
