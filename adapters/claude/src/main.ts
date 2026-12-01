import {appendFileSync} from 'node:fs';
import {pluginLoadMarker, pluginStateDirectory, writeLoadMarker} from './load-marker.js';
import {randomUUID} from 'node:crypto';
import {homedir} from 'node:os';
import {join, resolve} from 'node:path';
import {StdioServerTransport} from '@modelcontextprotocol/sdk/server/stdio.js';
import {isBatchId, type BatchId} from './delivery-core.js';
import {systemClock, type DeliveryRoute, type TraceObservation} from './delivery.js';
import {failureDiagnostic} from './diagnostics.js';
import {WatchManager} from './manager.js';
import {createServer} from './server.js';

const env = process.env;
const projectDir = env.CLAUDE_PROJECT_DIR ?? process.cwd();
const configPath = resolve(env.MCP_EVENTS_CONFIG || join(projectDir, '.claude', 'mcp-events.json'));
const stateRoot = resolve(env.MCP_EVENTS_STATE_DIR || (env.CLAUDE_PLUGIN_DATA ? join(env.CLAUDE_PLUGIN_DATA, 'state') : join(homedir(), '.claude', 'mcp-events')));
// The bridge process owns the events client. Stamp it at load so the live
// verifier can report the pid the kill step must drop.
writeLoadMarker(pluginStateDirectory(configPath, stateRoot), pluginLoadMarker());
const channel = env.MCP_EVENTS_DELIVERY === 'channel';
const tracePath = env.MCP_EVENTS_TRACE;
const log = (text: string) => process.stderr.write(`[mcp-events] ${text}\n`);

function newBatchId(): BatchId {
  const id = randomUUID();
  if (!isBatchId(id)) throw new Error(`randomUUID returned ${id}, which is not a UUID`);
  return id;
}

const services = {
  clock: systemClock,
  newId: randomUUID,
  newBatchId,
  trace: tracePath ? (observation: TraceObservation) => appendFileSync(tracePath, `${JSON.stringify(observation)}\n`) : undefined,
};

let manager: WatchManager | undefined;
let failure: string | undefined;

const server = createServer({
  manager: () => manager,
  unavailable: () => failure ?? `No MCP Events configuration at ${configPath}. Create it (see the mcp-events skill), then run /mcp-events reload.`,
  reload: async () => {
    await reopen();
    return manager?.status() ?? failure ?? `No MCP Events configuration at ${configPath}.`;
  },
  log,
}, channel);

function route(): DeliveryRoute {
  if (!channel) return {kind: 'lease'};
  return {kind: 'channel', push: (content, meta) => server.notification({method: 'notifications/claude/channel', params: {content, meta}})};
}

let opening = Promise.resolve();
function reopen(): Promise<void> {
  const run = opening.then(open);
  opening = run.catch(() => {});
  return run;
}

async function open() {
  const previous = manager;
  manager = undefined;
  failure = undefined;
  await previous?.close();
  if (!WatchManager.exists(configPath)) return;
  try {
    manager = new WatchManager({
      configPath, stateRoot, sessionId: env.CLAUDE_CODE_SESSION_ID, log, services, route: route(),
    });
  } catch (error) {
    failure = `MCP Events could not start. ${failureDiagnostic(error)} Config: ${configPath}`;
    log(failure);
    return;
  }
  const current = manager;
  void current.start().catch(error => {
    if (!current.closed) log(`Starting watches failed: ${failureDiagnostic(error)}`);
  });
}

let exiting = false;
async function shutdown() {
  if (exiting) return;
  exiting = true;
  const timer = setTimeout(() => process.exit(0), 5000);
  timer.unref();
  await manager?.close().catch(() => {});
  process.exit(0);
}
process.stdin.on('end', () => void shutdown());
process.stdin.on('close', () => void shutdown());
process.on('SIGTERM', () => void shutdown());
process.on('SIGINT', () => void shutdown());

await server.connect(new StdioServerTransport());
await reopen();
