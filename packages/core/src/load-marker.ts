/*
 * Ported from pi-mcp-events (https://github.com/sanity-io/pi-mcp-events)
 * Copyright (c) 2026 Sanity AS
 * SPDX-License-Identifier: MIT
 */
import {existsSync, mkdirSync, readFileSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';

export interface LoadMarker {
  package: string;
  version: string;
  rev: string;
  pid: number;
  ppid: number;
}

const MARKER = 'load-marker.json';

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

export function pluginLoadMarker(): Omit<LoadMarker, 'pid' | 'ppid'> {
  const version = (JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')) as {version: string}).version;
  let rev = 'unknown';
  const revision = new URL('./REVISION', import.meta.url);
  if (existsSync(revision)) rev = readFileSync(revision, 'utf8').trim();
  return {package: 'pi-mcp-events', version, rev};
}
