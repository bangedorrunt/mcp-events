import {describe, expect, it} from 'vitest';

// Core review C10: file, lock and legacy-reader helpers live in the internal
// entry; the public barrel no longer exposes the lock runner, the state-dir
// maker, or the seen parser. Adapter-shared aliases stay deprecated in index
// until step 3 moves their callers onto core ops and internals.
describe('public barrel', () => {
  it('keeps lock, fs-maker and seen-parser internals out of the public entry', async () => {
    const index = await import('../src/index.js') as Record<string, unknown>;
    for (const name of ['withStateLock', 'ensureStateDir', 'parseSeenFile', 'acquireStateLock']) {
      expect(index[name], name).toBeUndefined();
    }
    const internals = await import('../src/internals.js') as Record<string, unknown>;
    for (const name of [
      'acquireStateLock', 'withStateLock', 'ensureStateDir', 'readJsonFile',
      'writeJsonFileAtomic', 'statePaths', 'storeDirForSeat', 'createSeenSet',
      'parseSeenFile', 'migrateLegacyState', 'builtinLegacyReaders',
      'readAgyLegacy', 'readClaudeLegacy', 'readOpencodeLegacy', 'readPiLegacy',
    ]) {
      expect(internals[name], name).toBeDefined();
    }
  });
});
