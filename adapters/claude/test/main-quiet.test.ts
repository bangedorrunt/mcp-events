import { spawn } from 'node:child_process';
import { mkdtempSync, readdirSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, beforeEach, expect, it } from 'vitest';

const bridge = join(dirname(fileURLToPath(import.meta.url)), '..', 'plugins', 'mcp-events', 'dist', 'bridge.mjs');

function tree(root: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(root)) {
    const path = join(root, entry);
    out.push(path);
    if (statSync(path).isDirectory()) out.push(...tree(path));
  }
  return out;
}

let home: string;
let workdir: string;

beforeEach(() => {
  home = mkdtempSync(join(tmpdir(), 'claude-quiet-home-'));
  workdir = mkdtempSync(join(tmpdir(), 'claude-quiet-work-'));
});

afterEach(() => {
  rmSync(home, { recursive: true, force: true });
  rmSync(workdir, { recursive: true, force: true });
});

it('makes no connection and writes no state with no config anywhere', async () => {
  const env = { ...process.env };
  env.HOME = home;
  env.XDG_CONFIG_HOME = join(home, '.config');
  env.XDG_DATA_HOME = join(home, '.local', 'share');
  env.XDG_STATE_HOME = join(home, '.local', 'state');
  delete env.MCP_EVENTS_CONFIG;
  delete env.MCP_EVENTS_STATE_DIR;
  delete env.MCP_EVENTS_DELIVERY;
  delete env.CLAUDE_PROJECT_DIR;
  delete env.CLAUDE_PLUGIN_DATA;
  delete env.CLAUDE_CODE_SESSION_ID;

  const child = spawn(process.execPath, [bridge], { cwd: workdir, env, stdio: ['pipe', 'pipe', 'pipe'] });
  let stderr = '';
  child.stderr!.on('data', (chunk) => { stderr += String(chunk); });
  const closed = new Promise<number | null>((resolve) => { child.on('close', resolve); });
  await new Promise((resolve) => setTimeout(resolve, 2000));

  expect(stderr).toBe('');
  expect(tree(home)).toEqual([]);
  expect(tree(workdir)).toEqual([]);

  child.kill('SIGTERM');
  const code = await Promise.race([
    closed,
    new Promise<'timeout'>((resolve) => setTimeout(() => resolve('timeout'), 10000)),
  ]);
  if (code === 'timeout') child.kill('SIGKILL');
  expect(code).toBe(0);
}, 30000);
