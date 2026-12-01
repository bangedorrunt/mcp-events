import {existsSync, mkdirSync, readFileSync, writeFileSync} from 'node:fs';
import {dirname, join, resolve} from 'node:path';

declare const __CLAUDE_MCP_EVENTS_VERSION__: string;

export interface LoadMarker {
  package: string;
  version: string;
  rev: string;
  pid: number;
  ppid: number;
}

const MARKER = 'load-marker.json';

/** Stamp the process that actually runs the bridge, so a live kill can target it. */
export function writeLoadMarker(directory: string, marker: Omit<LoadMarker, 'pid' | 'ppid'>): void {
  mkdirSync(directory, {recursive: true});
  const stamped: LoadMarker = {...marker, pid: process.pid, ppid: process.ppid};
  writeFileSync(join(directory, MARKER), `${JSON.stringify(stamped)}\n`, {mode: 0o600});
}

export function readLoadMarker(directory: string): LoadMarker | undefined {
  try {
    return JSON.parse(readFileSync(join(directory, MARKER), 'utf8')) as LoadMarker;
  } catch {
    return undefined;
  }
}

/// The bridge does not inherit the seat's MCP_EVENTS_STATE_DIR under Claude
/// Code. The cursors writer resolves its directory from the plugin config's
/// stateDir, so the marker must use the same resolver to land beside it.
export function pluginStateDirectory(configPath: string, stateRoot: string): string {
  try {
    const config = JSON.parse(readFileSync(configPath, 'utf8')) as {stateDir?: unknown};
    if (typeof config.stateDir === 'string' && config.stateDir.length > 0) {
      return resolve(dirname(configPath), config.stateDir);
    }
  } catch {
    // No config yet: fall back to the env-derived root.
  }
  return stateRoot;
}

export function pluginLoadMarker(): Omit<LoadMarker, 'pid' | 'ppid'> {
  let rev = 'unknown';
  const revision = new URL('./REVISION', import.meta.url);
  if (existsSync(revision)) rev = readFileSync(revision, 'utf8').trim();
  const version = typeof __CLAUDE_MCP_EVENTS_VERSION__ !== 'undefined' ? __CLAUDE_MCP_EVENTS_VERSION__ : 'dev';
  return {package: 'claude-mcp-events', version, rev};
}
