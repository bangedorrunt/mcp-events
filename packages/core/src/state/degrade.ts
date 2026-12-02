import {mkdirSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {openStateStore, type StateStore} from './store.js';
import type {AdapterId} from './types.js';
import type {ObservationV1} from './types.js';

export type DegradedStoreItem = {
  watchKey: string;
  observation: ObservationV1;
  seenEventId?: string;
};

/**
 * Best-effort degraded-mode store, shared by every adapter so degrading
 * works the same everywhere: a fresh tmp store with the given items migrated
 * into it, so delivery keeps flowing through the fold with the same batching
 * and fencing. Items already acknowledged are gone from the mirror and never
 * migrate; items the broken store still holds redeliver after restart
 * (window-only repeat, same as a crash). Returns undefined on total failure
 * (nothing writable); delivery then stalls until restart. Never throws.
 */
export async function degradeToTmpStore(
  adapter: AdapterId,
  items: readonly DegradedStoreItem[],
): Promise<StateStore | undefined> {
  try {
    const dir = join(tmpdir(), `mcp-events-${adapter}-${process.pid}-${Date.now()}`);
    mkdirSync(dir, {recursive: true, mode: 0o700});
    const store = openStateStore({storeDir: dir, adapter});
    await store.initialize();
    for (const item of items) {
      await store.storeBeforeAck({
        watchKey: item.watchKey,
        observation: item.observation,
        ...(item.seenEventId === undefined ? {} : {seenEventId: item.seenEventId}),
      });
    }
    return store;
  } catch {
    return undefined;
  }
}
