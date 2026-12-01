/*
 * Ported from pi-mcp-events (https://github.com/sanity-io/pi-mcp-events)
 * Copyright (c) 2026 Sanity AS
 * SPDX-License-Identifier: MIT
 */
import {mkdirSync, readFileSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';

declare const __MCP_EVENTS_VERSION__: string | undefined;

export interface LoadMarker {
  v: 1;
  package: string;
  version: string;
  rev?: string;
  adapter: string;
  pid: number;
  ppid: number;
  startedAt: string;
  stateDir: string;
}

const MARKER = 'load-marker.json';

export function coreVersion(): string {
  return typeof __MCP_EVENTS_VERSION__ !== 'undefined' && __MCP_EVENTS_VERSION__
    ? __MCP_EVENTS_VERSION__
    : '0.0.0-dev';
}

export function pluginLoadMarker(
  pkg = 'pi-mcp-events',
  adapter = 'pi',
  rev = 'unknown',
): Omit<LoadMarker, 'pid' | 'ppid' | 'v' | 'startedAt' | 'stateDir'> {
  return {package: pkg, adapter, version: coreVersion(), rev};
}

export function writeLoadMarker(
  directory: string,
  marker: Omit<LoadMarker, 'pid' | 'ppid' | 'v' | 'startedAt' | 'stateDir'>,
): void {
  mkdirSync(directory, {recursive: true});
  const stamped: LoadMarker = {
    v: 1,
    ...marker,
    pid: process.pid,
    ppid: process.ppid,
    startedAt: new Date().toISOString(),
    stateDir: directory,
  };
  writeFileSync(join(directory, MARKER), `${JSON.stringify(stamped)}\n`, {mode: 0o600});
}

export function writeLoadMarkerV1(options: {stateDir: string; adapter: string; rev?: string}): LoadMarker {
  const marker = pluginLoadMarker(`${options.adapter}-mcp-events`, options.adapter, options.rev ?? 'unknown');
  const stamped: LoadMarker = {
    v: 1,
    ...marker,
    pid: process.pid,
    ppid: process.ppid,
    startedAt: new Date().toISOString(),
    stateDir: options.stateDir,
  };
  mkdirSync(options.stateDir, {recursive: true});
  writeFileSync(join(options.stateDir, MARKER), `${JSON.stringify(stamped)}\n`, {mode: 0o600});
  return stamped;
}

export function readLoadMarker(directory: string): LoadMarker | undefined {
  try {
    return JSON.parse(readFileSync(join(directory, MARKER), 'utf8')) as LoadMarker;
  } catch {
    return undefined;
  }
}
