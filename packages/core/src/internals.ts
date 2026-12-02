/**
 * Internal test-only entry (core review C10). Canonical home for the file,
 * lock and legacy-reader helpers the public barrel used to expose.
 *
 * Adapter runtime code must use the core store ops instead of these; the
 * deprecated aliases in index.ts keep current callers compiling until step 3
 * removes them. Reach past the public API only from tests.
 */
export {acquireStateLock, withStateLock} from './state/lock.js';
export type {LockHandle, LockOptions} from './state/lock.js';
export {ensureStateDir, readJsonFile, statePaths, storeDirForSeat, writeJsonFileAtomic} from './state/fs.js';
export type {AtomicReadOptions, AtomicWriteOptions} from './state/fs.js';
export {createSeenSet, parseSeenFile} from './state/seen.js';
export type {SeenSet} from './state/seen.js';
export {builtinLegacyReaders, migrateLegacyState, readAgyLegacy, readClaudeLegacy, readOpencodeLegacy, readPiLegacy} from './compat/migrate.js';
export type {LegacyReader, LegacyStateSnapshot, MigrationResult} from './compat/types.js';
export type {MigrateOptions} from './compat/migrate.js';
