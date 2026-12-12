import { mkdtempSync, readFileSync, rmSync, writeFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { ExtensionAPI, ExtensionContext } from '@earendil-works/pi-coding-agent';
import { EventsClient } from '@mcp-events/core';
import { ConversationDelivery } from '../src/conversation.js';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import mcpEvents from '../src/extension.js';

let prevEnv: string | undefined;
let directory: string;

beforeEach(() => {
  prevEnv = process.env.PI_MCP_EVENTS_CONFIG;
  delete process.env.PI_MCP_EVENTS_CONFIG;
  directory = mkdtempSync(join(tmpdir(), 'pi-duplicate-'));
});

afterEach(() => {
  if (prevEnv === undefined) delete process.env.PI_MCP_EVENTS_CONFIG;
  else process.env.PI_MCP_EVENTS_CONFIG = prevEnv;
  rmSync(directory, { recursive: true, force: true });
  vi.restoreAllMocks();
});

async function waitFor(predicate: () => boolean, what: string): Promise<void> {
  const deadline = Date.now() + 10000;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise(resolve => setTimeout(resolve, 25));
  }
}

function load() {
  const handlers = new Map<string, (event: unknown, ctx: ExtensionContext) => unknown>();
  const api = {
    registerMessageRenderer: vi.fn(),
    sendMessage: vi.fn(),
    on: vi.fn((event: string, handler: (event: unknown, ctx: ExtensionContext) => unknown) => {
      handlers.set(event, handler);
    }),
    registerTool: vi.fn(),
    registerCommand: vi.fn(),
  } as unknown as ExtensionAPI;
  mcpEvents(api);
  return { api, handlers };
}

/// bd-2a5wn: a saved watch for the same subscription as a configured watch
/// (same configuredId, explicit mode where the configured entry omits it)
/// must not register a second runner beside the configured one.
it('registers a configured watch once beside a saved copy of the same subscription', async () => {
  const stateDir = join(directory, 'state');
  const configPath = join(directory, 'mcp-events.json');
  writeFileSync(configPath, JSON.stringify({
    stateDir,
    servers: { toron: { transport: 'http', url: 'http://127.0.0.1:9/mcp' } },
    watches: [
      { id: 'mail-addressed-normal', server: 'toron', name: 'mail.addressed', arguments: { project: 'x' }, mode: 'push' },
    ],
  }));
  process.env.PI_MCP_EVENTS_CONFIG = configPath;

  let runners = 0;
  // The real interpreter needs a workflow store the unit env does not
  // provide; a fake supervisor drives the arm the extension registered.
  vi.spyOn(ConversationDelivery.prototype, 'supervisor').mockImplementation(async function (this: ConversationDelivery) {
    const arms = (this as unknown as { watchArms: { onClientStart?: (id: string) => unknown } }).watchArms;
    return {
      dispatchWatch: async (id: string, msg: { type: string }) => {
        if (msg.type === 'start.requested') await arms.onClientStart?.(id);
      },
      watchModel: () => undefined,
      detachTransport: () => {},
      attachTransport: () => {},
      watchSettled: async () => {},
      close: () => {},
    } as never;
  });
  vi.spyOn(EventsClient.prototype, 'connect').mockResolvedValue(undefined as never);
  vi.spyOn(EventsClient.prototype, 'list').mockReturnValue([
    { name: 'mail.addressed', delivery: ['push'] },
  ] as never);
  vi.spyOn(EventsClient.prototype, 'createRunner').mockImplementation(((_spec, report) => {
    runners++;
    return {
      status: 'active',
      position: null,
      closed: new Promise(() => {}),
      start: () => { report({ type: 'stream.active', next: null, truncated: false, nowMs: Date.now() }); },
      openStream: async () => {},
      fetchPage: async () => {},
      relist: async () => {},
      stop: async () => {},
      close: async () => {},
    } as never;
  }));

  const { api, handlers } = load();
  const ctx = {
    cwd: directory,
    sessionManager: { getSessionFile: () => join(directory, 'session.jsonl') },
  } as unknown as ExtensionContext;
  const start = handlers.get('session_start')!;
  const shutdown = handlers.get('session_shutdown')!;

  await start(undefined, ctx);
  await waitFor(() => runners >= 1, 'first session runner').catch(error => {
    const warnings = (api.sendMessage as unknown as ReturnType<typeof vi.fn>).mock.calls
      .map(call => String((call[0] as { content?: unknown }).content ?? ''))
      .join('\n');
    throw new Error(`${error instanceof Error ? error.message : String(error)}; warnings: ${warnings}`);
  });
  await shutdown(undefined, ctx);

  const watchesPath = join(stateDir, 'watches.json');
  const saved = existsSync(watchesPath)
    ? JSON.parse(readFileSync(watchesPath, 'utf8')) as { watches: unknown[] }
    : { watches: [] };
  saved.watches.push({
    id: 'saved-copy-1',
    server: 'toron',
    name: 'mail.addressed',
    arguments: { project: 'x' },
    mode: 'poll',
    configuredId: 'mail-addressed-normal',
    phase: 'active',
  });
  writeFileSync(watchesPath, JSON.stringify({ v: 1, watches: saved.watches }));

  runners = 0;
  await start(undefined, ctx);
  await waitFor(() => runners >= 1, 'second session runner');
  await new Promise(resolve => setTimeout(resolve, 700));
  expect(runners).toBe(1);
  const warnings = (api.sendMessage as unknown as ReturnType<typeof vi.fn>).mock.calls
    .map(call => String((call[0] as { content?: unknown }).content ?? ''))
    .join('\n');
  expect(warnings).not.toContain('conflicts with running watch');
  await shutdown(undefined, ctx);
}, 30000);
