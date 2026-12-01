import type {
  AdapterId,
  CursorsFileV1,
  LayoutV1,
  LoadMarkerV1,
  PendingFileV1,
  SeenFileV1,
  StateLimits,
  StoreBeforeAckInput,
  StoreBeforeAckResult,
  WatchRecordV1,
  WatchesFileV1,
  WebhooksFileV1,
} from "./types.js";
import type { LockOptions } from "./lock.js";

export interface OpenStateStoreOptions {
  stateDir: string;
  adapter: AdapterId;
  limits?: Partial<StateLimits>;
  lock?: LockOptions;
  deliveryLogPath?: string;
  now?: () => Date;
}

export interface StateStore {
  readonly stateDir: string;
  readonly adapter: AdapterId;

  /** Load/create layout and run compat migration if needed. Idempotent. */
  initialize(): Promise<void>;

  /** Read layout.json; undefined if missing. */
  readLayout(): LayoutV1 | undefined;
  readLoadMarker(): LoadMarkerV1 | undefined;
  readWatches(): WatchesFileV1;
  readCursors(): CursorsFileV1;
  readSeen(): SeenFileV1;
  readPending(): PendingFileV1;
  readWebhooks(): WebhooksFileV1 | undefined;

  /** Write load marker atomically (best-effort caller semantics). */
  writeLoadMarker(marker: Omit<LoadMarkerV1, "v" | "adapter" | "stateDir">): void;

  /** Upsert/remove watch records. */
  saveWatch(watch: WatchRecordV1): void;
  removeWatch(watchKey: string): void;

  getCursor(watchKey: string): string | null;
  setCursor(watchKey: string, cursor: string | null): void;
  retainCursors(watchKeys: Iterable<string>): void;

  hasDelivered(eventId: string): boolean;
  markDelivered(eventId: string): void;

  /** Store observation/seen/pending durably before ack/cursor advance. */
  storeBeforeAck(input: StoreBeforeAckInput): Promise<StoreBeforeAckResult>;

  /** Acknowledge pending items by prefix count or item ids. */
  acknowledgePending(itemIds: readonly string[]): void;

  /** Lock, reload cursors+seen from disk for seat-shared multi-process mode. */
  reloadCheckpoints(): void;
  lockCheckpoints(): () => void;
  flushCheckpoints(): void;

  close(): Promise<void>;
}

/** Open a v1 state store rooted at stateDir. */
export function openStateStore(_options: OpenStateStoreOptions): StateStore {
  throw new Error("NotImplemented: openStateStore");
}
