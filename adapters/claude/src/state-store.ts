import {openStateStore, type AdapterId, type StateStore, type StoreBeforeAckInput, type StoreBeforeAckResult, type WatchRecordV1} from '@mcp-events/core';

export interface ClaudeStateStoreOptions {
  stateDir: string;
  adapter?: AdapterId;
  now?: () => Date;
}

export interface ClaudeStateStore {
  readonly store: StateStore;
  initialize(): Promise<void>;
  writeLoadMarker(marker: {package: string; version: string; rev?: string; pid: number; ppid: number; startedAt: string}): void;
  saveWatch(watch: WatchRecordV1): Promise<void>;
  removeWatch(watchKey: string): Promise<void>;
  getCursor(watchKey: string): string | null;
  setCursor(watchKey: string, cursor: string | null): Promise<void>;
  hasDelivered(eventId: string): boolean;
  markDelivered(eventId: string): Promise<void>;
  storeBeforeAck(input: StoreBeforeAckInput): Promise<StoreBeforeAckResult>;
  close(): Promise<void>;
}

export function openClaudeStateStore(options: ClaudeStateStoreOptions): ClaudeStateStore {
  const store = openStateStore({
    stateDir: options.stateDir,
    adapter: options.adapter ?? 'claude',
    ...(options.now ? {now: options.now} : {}),
  });

  return {
    store,
    initialize: () => store.initialize(),
    writeLoadMarker: (marker) => store.writeLoadMarker(marker),
    saveWatch: (watch) => store.saveWatch(watch),
    removeWatch: (watchKey) => store.removeWatch(watchKey),
    getCursor: (watchKey) => store.getCursor(watchKey),
    setCursor: (watchKey, cursor) => store.setCursor(watchKey, cursor),
    hasDelivered: (eventId) => store.hasDelivered(eventId),
    markDelivered: (eventId) => store.markDelivered(eventId),
    storeBeforeAck: (input) => store.storeBeforeAck(input),
    close: () => store.close(),
  };
}
