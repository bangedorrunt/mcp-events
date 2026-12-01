import type { JsonValue } from "./types.js";

export interface AtomicWriteOptions {
  mode?: number;
  fsyncDir?: boolean;
}

export interface AtomicReadOptions<T> {
  maxBytes?: number;
  parse: (raw: unknown) => T;
}

/** Resolve canonical v1 file paths under stateDir. */
export function statePaths(stateDir: string): import("./types.js").StatePaths {
  throw new Error("NotImplemented: statePaths");
}

/** Read and parse a JSON file. Missing file returns undefined. Unknown v / invalid schema throws. */
export function readJsonFile<T>(_path: string, _options: AtomicReadOptions<T>): T | undefined {
  throw new Error("NotImplemented: readJsonFile");
}

/** Atomically write JSON: temp in same dir, fsync file, rename, fsync dir (platform-dependent). */
export function writeJsonFileAtomic(_path: string, _value: JsonValue | object, _options?: AtomicWriteOptions): void {
  throw new Error("NotImplemented: writeJsonFileAtomic");
}

/** Ensure stateDir and locks dir exist with safe permissions. */
export function ensureStateDir(_stateDir: string): void {
  throw new Error("NotImplemented: ensureStateDir");
}
