import {describe, expect, it} from 'vitest';
import {degradeToTmpStore} from '../../src/index.js';
import {scopedEventPendingId, scopedEventSeenKey} from '../../src/index.js';

const evt = (eventId: string) => ({
  type: 'event',
  event: {eventId, name: 'test.event', timestamp: '2026-01-01T00:00:00.000Z', data: {}, cursor: eventId},
}) as any;

describe('degradeToTmpStore', () => {
  it('opens a tmp store with the mirror migrated into it', async () => {
    const store = await degradeToTmpStore('pi', [
      {watchKey: 'w1', observation: evt('e1'), seenEventId: 'e1'},
      {watchKey: 'w2', observation: evt('e2'), seenEventId: 'e2'},
    ]);
    expect(store).toBeDefined();
    const pending = store!.readPending().items;
    expect(pending.map(i => i.id).sort()).toEqual(
      [scopedEventPendingId('w1', 'e1'), scopedEventPendingId('w2', 'e2')].sort(),
    );
    // Seen marks migrate too: a replayed event is a duplicate, not a requeue.
    expect(store!.readSeen().ids).toContain(scopedEventSeenKey('w1', 'e1'));
    await store!.close();
  });

  it('migrates nothing when the mirror is empty', async () => {
    const store = await degradeToTmpStore('claude', []);
    expect(store).toBeDefined();
    expect(store!.readPending().items).toEqual([]);
    await store!.close();
  });
});
