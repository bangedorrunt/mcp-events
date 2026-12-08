import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { ExtensionAPI, ExtensionContext } from '@earendil-works/pi-coding-agent';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import mcpEvents from '../src/extension.js';

let prevEnv: string | undefined;
let directory: string;

beforeEach(() => {
  prevEnv = process.env.PI_MCP_EVENTS_CONFIG;
  delete process.env.PI_MCP_EVENTS_CONFIG;
  directory = mkdtempSync(join(tmpdir(), 'pi-quiet-'));
});

afterEach(() => {
  if (prevEnv === undefined) delete process.env.PI_MCP_EVENTS_CONFIG;
  else process.env.PI_MCP_EVENTS_CONFIG = prevEnv;
  rmSync(directory, { recursive: true, force: true });
  vi.restoreAllMocks();
});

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

it('starts nothing with no PI_MCP_EVENTS_CONFIG and no project config file', async () => {
  const { api, handlers } = load();
  const start = handlers.get('session_start');
  expect(start).toBeDefined();
  const ctx = {
    cwd: directory,
    sessionManager: { getSessionFile: () => undefined },
  } as unknown as ExtensionContext;

  await start!(undefined, ctx);

  expect((api.sendMessage as unknown as ReturnType<typeof vi.fn>)).not.toHaveBeenCalled();
  expect(readdirSync(directory)).toEqual([]);
});
