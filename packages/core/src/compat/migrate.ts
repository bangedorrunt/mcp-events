import type { AdapterId } from "../state/types.js";
import type { LegacyReader, LegacyStateSnapshot, MigrationResult } from "./types.js";

export interface MigrateOptions {
  stateDir: string;
  adapter: AdapterId;
  readers?: readonly LegacyReader[];
  now?: () => Date;
}

/** Detect legacy state, write v1 layout atomically under lock. Idempotent if layout.json.v==1. Never rewinds cursor. */
export function migrateLegacyState(_options: MigrateOptions): MigrationResult {
  throw new Error("NotImplemented: migrateLegacyState");
}

/** Built-in read-only legacy readers for pi/opencode/claude/agy. */
export function builtinLegacyReaders(): readonly LegacyReader[] {
  throw new Error("NotImplemented: builtinLegacyReaders");
}

export function readPiLegacy(_stateDir: string): LegacyStateSnapshot | undefined {
  throw new Error("NotImplemented: readPiLegacy");
}

export function readOpencodeLegacy(_stateDir: string): LegacyStateSnapshot | undefined {
  throw new Error("NotImplemented: readOpencodeLegacy");
}

export function readClaudeLegacy(_stateDir: string): LegacyStateSnapshot | undefined {
  throw new Error("NotImplemented: readClaudeLegacy");
}

export function readAgyLegacy(_stateDir: string): LegacyStateSnapshot | undefined {
  throw new Error("NotImplemented: readAgyLegacy");
}
