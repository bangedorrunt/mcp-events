import {beforeEach, describe, expect, it, vi} from 'vitest';

const mocks = vi.hoisted(() => {
  const initialize = vi.fn(async () => {});
  const writeLoadMarker = vi.fn();
  const saveWatch = vi.fn(async () => {});
  const removeWatch = vi.fn(async () => {});
  const getCursor = vi.fn(() => null as string | null);
  const setCursor = vi.fn(async () => {});
  const hasDelivered = vi.fn(() => false);
  const markDelivered = vi.fn(async () => {});
  const storeBeforeAck = vi.fn(async () => ({accepted: true, duplicate: false, itemId: 'event:e1'}));
  const close = vi.fn(async () => {});
  const openStateStore = vi.fn(() => ({
    stateDir: '/tmp/state',
    adapter: 'pi',
    initialize,
    readLayout: vi.fn(),
    readLoadMarker: vi.fn(),
    readWatches: vi.fn(),
    readCursors: vi.fn(),
    readSeen: vi.fn(),
    readPending: vi.fn(),
    readWebhooks: vi.fn(),
    writeLoadMarker,
    saveWatch,
    removeWatch,
    getCursor,
    setCursor,
    retainCursors: vi.fn(async () => {}),
    hasDelivered,
    markDelivered,
    storeBeforeAck,
    acknowledgePending: vi.fn(async () => {}),
    reloadCheckpoints: vi.fn(async () => {}),
    lockCheckpoints: vi.fn(async () => () => {}),
    flushCheckpoints: vi.fn(async () => {}),
    close,
  }));
  return {initialize, writeLoadMarker, saveWatch, removeWatch, getCursor, setCursor, hasDelivered, markDelivered, storeBeforeAck, close, openStateStore};
});

vi.mock('@mcp-events/core', () => ({ openStateStore: mocks.openStateStore }));

import {openPiStateStore} from '../src/state-store.js';

describe('pi state-store (mocked @mcp-events/core)', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it('opens a v1 store for the pi adapter', async () => {
    const state = openPiStateStore({storeDir: '/tmp/state'});
    await state.initialize();
    expect(mocks.openStateStore).toHaveBeenCalledWith({storeDir: '/tmp/state', adapter: 'pi'});
    expect(mocks.initialize).toHaveBeenCalledTimes(1);
  });

  it('delegates watch/cursor/seen operations to core store', async () => {
    const state = openPiStateStore({storeDir: '/tmp/state'});
    await state.saveWatch({id: 'w1', server: 's', name: 'n', arguments: {}, mode: 'poll', phase: 'active', status: 'active'} as any);
    await state.setCursor('wk', 'cur-1');
    await state.markDelivered('evt-1', 'wk1');
    expect(mocks.saveWatch).toHaveBeenCalledTimes(1);
    expect(mocks.setCursor).toHaveBeenCalledWith('wk', 'cur-1');
    expect(mocks.markDelivered).toHaveBeenCalledWith('evt-1', 'wk1');
    expect(state.getCursor('wk')).toBeNull();
    expect(state.hasDelivered('evt-1', 'wk1')).toBe(false);
  });

  it('uses storeBeforeAck for store-before-ack delivery', async () => {
    const state = openPiStateStore({storeDir: '/tmp/state'});
    const result = await state.storeBeforeAck({
      watchKey: 'wk',
      observation: {type: 'event', event: {eventId: 'e1', name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}} as any,
      cursor: 'c1',
      seenEventId: 'e1',
    });
    expect(mocks.storeBeforeAck).toHaveBeenCalledTimes(1);
    expect(result).toEqual({accepted: true, duplicate: false, itemId: 'event:e1'});
  });
});
