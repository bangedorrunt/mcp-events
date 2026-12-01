import {readFileSync} from 'node:fs';
import {dirname, resolve} from 'node:path';
import {writeLoadMarkerV1, type LoadMarker} from '@mcp-events/core';

export type {LoadMarker};

export function writeLoadMarker(directory: string, _marker?: unknown): void {
  writeLoadMarkerV1({stateDir: directory, adapter: 'claude'});
}

export function readLoadMarker(directory: string): LoadMarker | undefined {
  try {
    return JSON.parse(readFileSync(`${directory}/load-marker.json`, 'utf8')) as LoadMarker;
  } catch {
    return undefined;
  }
}

export function pluginStateDirectory(configPath: string, stateRoot: string): string {
  try {
    const config = JSON.parse(readFileSync(configPath, 'utf8')) as {stateDir?: unknown};
    if (typeof config.stateDir === 'string' && config.stateDir.length > 0) {
      return resolve(dirname(configPath), config.stateDir);
    }
  } catch {}
  return stateRoot;
}

export function pluginLoadMarker(): {package: string} {
  return {package: 'claude-mcp-events'};
}
