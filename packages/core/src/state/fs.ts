import {closeSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, unlinkSync, writeSync} from 'node:fs';
import {dirname, join} from 'node:path';
import {randomUUID} from 'node:crypto';
import type { JsonValue, StatePaths } from './types.js';
import {EventsClientError, EventsClientErrorCode} from '../errors.js';

export interface AtomicWriteOptions {
  mode?: number;
  fsyncDir?: boolean;
}

export interface AtomicReadOptions<T> {
  maxBytes?: number;
  parse: (raw: unknown) => T;
}

/** Core-owned placement: a seat holds its v1 store at <seatDir>/state.
 * Adapters resolve per-session seat dirs; they never build store paths. */
export function storeDirForSeat(seatDir: string): string {
  return join(seatDir, 'state');
}

/** Resolve canonical v1 file paths under a store dir. */
export function statePaths(stateDir: string): StatePaths {
  return {
    root: stateDir,
    layout: join(stateDir, 'layout.json'),
    loadMarker: join(stateDir, 'load-marker.json'),
    watches: join(stateDir, 'watches.json'),
    cursors: join(stateDir, 'cursors.json'),
    seen: join(stateDir, 'seen.json'),
    pending: join(stateDir, 'pending.json'),
    webhooks: join(stateDir, 'webhooks.json'),
    migration: join(stateDir, 'migration.json'),
    locksDir: join(stateDir, 'locks'),
    lock: join(stateDir, 'locks', 'state.lock'),
  };
}

function fsyncDirBestEffort(dir: string) {
  try {
    const fd = openSync(dir, 'r');
    try { fsyncSync(fd); } finally { closeSync(fd); }
  } catch {
    // Some platforms/filesystems may not support dir fsync.
  }
}

function checkVersion(raw: unknown, path: string) {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    throw new EventsClientError(EventsClientErrorCode.InvalidState, `InvalidState: ${path} is not a JSON object`);
  }
  const v = (raw as any).v;
  if (v !== 1) throw new EventsClientError(EventsClientErrorCode.InvalidState, `InvalidState: unsupported version ${String(v)} in ${path}`);
}

/** Read and parse a JSON file. Missing file returns undefined. Unknown v / invalid schema throws. */
export function readJsonFile<T>(path: string, options: AtomicReadOptions<T>): T | undefined {
  let text: string;
  try {
    text = readFileSync(path, 'utf8');
  } catch (error: any) {
    if (error && error.code === 'ENOENT') return undefined;
    throw error;
  }
  if (options.maxBytes !== undefined && Buffer.byteLength(text, 'utf8') > options.maxBytes) {
    throw new EventsClientError(EventsClientErrorCode.InvalidState, `InvalidState: ${path} exceeds maxBytes`);
  }
  let raw: unknown;
  try { raw = JSON.parse(text); }
  catch (error) { throw new EventsClientError(EventsClientErrorCode.InvalidState, `InvalidState: invalid JSON in ${path}`, {cause: error}); }
  checkVersion(raw, path);
  return options.parse(raw);
}

/** Atomically write JSON: temp in same dir, fsync file, rename, fsync dir (platform-dependent). */
export function writeJsonFileAtomic(path: string, value: JsonValue | object, options: AtomicWriteOptions = {}): void {
  const dir = dirname(path);
  mkdirSync(dir, {recursive: true, mode: 0o755});
  const tmp = join(dir, `.${randomUUID()}.tmp`);
  const text = JSON.stringify(value) + '\n';
  const fd = openSync(tmp, 'w', options.mode ?? 0o644);
  try {
    writeSync(fd, text, null, 'utf8');
    fsyncSync(fd);
  } catch (error) {
    try { closeSync(fd); } catch {}
    try { unlinkSync(tmp); } catch {}
    throw error;
  }
  closeSync(fd);
  renameSync(tmp, path);
  if (options.fsyncDir !== false) fsyncDirBestEffort(dir);
}

/** Ensure stateDir and locks dir exist with safe permissions. */
export function ensureStateDir(stateDir: string): void {
  mkdirSync(stateDir, {recursive: true, mode: 0o755});
  mkdirSync(join(stateDir, 'locks'), {recursive: true, mode: 0o755});
}
