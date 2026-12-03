import {describe, expect, it} from 'vitest';

// Core review C10 + Phase B step 7: file, lock and legacy-reader helpers live
// only in the internal entry; the public barrel exposes none of them. The
// step-6 facade deleted the last users of the legacy file-backed session
// classes, so the barrel exposes none of those either.
describe('public barrel', () => {
  it('keeps lock, fs and legacy-reader internals out of the public entry', async () => {
    const index = await import('../src/index.js') as Record<string, unknown>;
    for (const name of [
      'withStateLock', 'ensureStateDir', 'parseSeenFile', 'acquireStateLock',
      'readJsonFile', 'writeJsonFileAtomic', 'statePaths',
      'migrateLegacyState', 'builtinLegacyReaders',
      'readAgyLegacy', 'readClaudeLegacy', 'readOpencodeLegacy', 'readPiLegacy',
    ]) {
      expect(index[name], name).toBeUndefined();
    }
    const internals = await import('../src/internals.js') as Record<string, unknown>;
    for (const name of [
      'acquireStateLock', 'withStateLock', 'ensureStateDir', 'readJsonFile',
      'writeJsonFileAtomic', 'statePaths', 'createSeenSet',
      'parseSeenFile', 'migrateLegacyState', 'builtinLegacyReaders',
      'readAgyLegacy', 'readClaudeLegacy', 'readOpencodeLegacy', 'readPiLegacy',
    ]) {
      expect(internals[name], name).toBeDefined();
    }
  });

  it('drops the facade-dead file-backed session classes from the public entry', async () => {
    const index = await import('../src/index.js') as Record<string, unknown>;
    for (const name of ['Inbox', 'Checkpoints', 'WatchDefinitions']) {
      expect(index[name], name).toBeUndefined();
    }
  });
});
