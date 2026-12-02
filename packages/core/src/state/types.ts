export type JsonValue = null | boolean | number | string | JsonValue[] | { [key: string]: JsonValue };

export type AdapterId = "pi" | "opencode" | "claude" | "agy";
export type WatchMode = "poll" | "push" | "webhook";
export type SessionDelivery = "queue" | "steer";
export type PayloadMode = "hint" | "full";
export type WatchPhase = "active" | "catching-up" | "stopped" | "expired" | "failed";
export type WatchStatus = "starting" | "active" | "retrying" | "stopped" | "failed";

export interface LayoutV1 {
  v: 1;
  adapter: AdapterId;
  stateDir: string;
  createdAt: string;
  migratedFrom?: {
    adapter: AdapterId;
    detectedFiles: string[];
    migratedAt: string;
  };
}

export interface LoadMarkerV1 {
  v: 1;
  package: string;
  version: string;
  rev?: string;
  adapter: AdapterId;
  pid: number;
  ppid: number;
  startedAt: string;
  stateDir: string;
}

export interface WatchRecordV1 {
  id: string;
  server: string;
  name: string;
  arguments: Record<string, JsonValue>;
  mode: WatchMode;
  autoMode?: boolean;
  configured?: boolean;
  modeConfigured?: boolean;
  sessionID?: string;
  sessionDelivery?: SessionDelivery;
  payload?: PayloadMode;
  ttlMs?: number | null;
  maxAgeMs?: number;
  maxEvents?: number;
  replaces?: string;
  configuredId?: string;
  phase: WatchPhase;
  status: WatchStatus;
  lastError?: string;
  warning?: string;
  createdAt?: string;
  updatedAt?: string;
}

export interface WatchesFileV1 {
  v: 1;
  watches: WatchRecordV1[];
  overrides?: Record<string, string>;
}

export interface CursorEntryV1 {
  cursor: string | null;
  seq: number;
}

export interface CursorsFileV1 {
  v: 1;
  cursors: Record<string, CursorEntryV1>;
}

export interface SeenFileV1 {
  v: 1;
  max: number;
  ids: string[];
}

export interface EventOccurrenceV1 {
  eventId: string;
  name: string;
  timestamp: string;
  data: Record<string, JsonValue>;
  cursor?: string | null;
  _meta?: Record<string, JsonValue>;
}

export interface ProtocolErrorV1 {
  code: string | number;
  message: string;
  data?: Record<string, JsonValue>;
}

export type ObservationV1 =
  | { type: "event"; event: EventOccurrenceV1 }
  | { type: "gap"; cursor: string | null }
  | { type: "status"; status: "retrying" | "stopped" }
  | { type: "status"; status: "source-error"; error: ProtocolErrorV1 }
  | { type: "status"; status: "webhook-delivery"; deliveryStatus: JsonValue };

export interface PendingItemV1 {
  id: string;
  watchKey: string;
  observation: ObservationV1;
  enqueuedAt: string;
  /** Monotonic store sequence; roll-forward uses seq, never opaque cursor comparison. */
  seq?: number;
  /** Watch cursor after this item was stored. */
  cursor?: string | null;
  /** Legacy: cursor before store; ignored by seq roll-forward. */
  prevCursor?: string | null;
}

export interface InflightBatchV1 {
  id: string;
  itemIds: string[];
  owner: string;
  pid: number;
  claimedAt: string;
  /** Staleness ceiling for this claim in ms (default 10 min). Stored per claim
   * so renew/ack judge liveness by the same ceiling the claim was taken with. */
  ceilingMs?: number;
  watchKey?: string;
  cursor?: string | null;
  sessionID?: string;
  leasedAt?: string;
}

export interface PendingFileV1 {
  v: 1;
  items: PendingItemV1[];
  nextSeq?: number;
  inflight?: InflightBatchV1[];
}

export interface WebhookIdentityV1 {
  key: string;
  secret: string;
  createdAt?: string;
  rotatedAt?: string;
}

export interface WebhooksFileV1 {
  v: 1;
  identities: WebhookIdentityV1[];
}

export interface MigrationFileV1 {
  v: 1;
  adapter: AdapterId;
  migratedAt: string;
  from: string[];
  seenIncomplete: boolean;
  notes?: string[];
}

export interface StateLockV1 {
  pid: number;
  ts: number;
  host?: string;
  purpose?: "state-mutation";
}

export interface StatePaths {
  root: string;
  layout: string;
  loadMarker: string;
  watches: string;
  cursors: string;
  seen: string;
  pending: string;
  webhooks: string;
  migration: string;
  locksDir: string;
  lock: string;
  deliveryLog?: string;
}

export interface StateLimits {
  maxSeenIds: number;
  maxPendingItems: number;
  maxPendingBytes: number;
}

export const DEFAULT_STATE_LIMITS: StateLimits = {
  maxSeenIds: 8192,
  maxPendingItems: 1000,
  maxPendingBytes: 4 * 1024 * 1024,
};

export interface StoreBeforeAckInput {
  watchKey: string;
  observation: ObservationV1;
  cursor?: string | null;
  seenEventId?: string;
  /**
   * Test-only crash hook, called synchronously after the item is durably
   * stored and before the result returns (mirrors the lock's
   * _beforeTakeoverRename). Lets restart tests kill mid-batch deterministically
   * instead of sleeping and hoping the window was in flight.
   */
  _afterStoreBeforeAck?: (item: {id: string; watchKey: string}) => void;
}

export interface StoreBeforeAckResult {
  accepted: boolean;
  duplicate: boolean;
  itemId?: string;
}
