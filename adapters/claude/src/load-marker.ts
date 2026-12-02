import {existsSync, readFileSync} from 'node:fs';
import {fileURLToPath} from 'node:url';
import {type LoadMarker} from '@mcp-events/core';

export type {LoadMarker};

/**
 * Pinned build rev for the v1 load marker. The installer stamps dist/REVISION
 * (from FLYWHEEL_PLUGIN_REV or the pin); read it at runtime like agy and
 * opencode do, so the marker carries the real rev instead of "unknown". No
 * runtime package.json read: in a bundle import.meta.url is the bundle.
 */
export function coreRev(): string {
  try {
    const revPath = fileURLToPath(new URL('./REVISION', import.meta.url));
    if (existsSync(revPath)) return readFileSync(revPath, 'utf8').trim() || 'unknown';
  } catch {}
  return 'unknown';
}

export function readLoadMarker(directory: string): LoadMarker | undefined {
  try {
    return JSON.parse(readFileSync(`${directory}/load-marker.json`, 'utf8')) as LoadMarker;
  } catch {
    return undefined;
  }
}
