// State v1 (L1)
export type {
  AdapterId,
  CursorsFileV1,
  EventOccurrenceV1,
  InflightBatchV1,
  JsonValue,
  LayoutV1,
  LoadMarkerV1,
  MigrationFileV1,
  ObservationV1,
  PayloadMode,
  PendingFileV1,
  PendingItemV1,
  ProtocolErrorV1,
  SeenFileV1,
  SessionDelivery,
  StateLimits,
  StateLockV1,
  StatePaths,
  StoreBeforeAckInput,
  StoreBeforeAckResult,
  WatchMode,
  WatchPhase,
  WatchRecordV1,
  WatchStatus,
  WatchesFileV1,
  WebhookIdentityV1,
  WebhooksFileV1,
} from "./state/types.js";
export { DEFAULT_STATE_LIMITS } from "./state/types.js";
export type { AtomicReadOptions, AtomicWriteOptions } from "./state/fs.js";
export { ensureStateDir, readJsonFile, statePaths, writeJsonFileAtomic } from "./state/fs.js";
export type { LockHandle, LockOptions } from "./state/lock.js";
export { acquireStateLock, withStateLock } from "./state/lock.js";
export type { SeenSet } from "./state/seen.js";
export { createSeenSet, parseSeenFile } from "./state/seen.js";
export type { OpenStateStoreOptions, StateStore } from "./state/store.js";
export { openStateStore } from "./state/store.js";
export type { LegacyReader, LegacyStateSnapshot, MigrationResult } from "./compat/types.js";
export type { MigrateOptions } from "./compat/migrate.js";
export {
  builtinLegacyReaders,
  migrateLegacyState,
  readAgyLegacy,
  readClaudeLegacy,
  readOpencodeLegacy,
  readPiLegacy,
} from "./compat/migrate.js";

// Non-state core (ported from pi-mcp-events fork, stronger pieces from agy/opencode where noted)
export { EventsClient, type ClientOptions, type CatchUpOptions, type WatchOptions, type Watch, type WatchStatus as ClientWatchStatus, type Observation } from "./client.js";
export { EventsClientError, EventsClientErrorCode, limitExceeded } from "./errors.js";
export { createHttpTransport, EventsWire } from "./wire.js";
export {
  EVENTS_EXTENSION,
  PROTOCOL_VERSION,
  EventMethod,
  EventNotification,
  EventProtocolError,
  EventProtocolErrorCode,
  type DeliveryMode,
  type EventDescriptor,
  type EventOccurrence,
  type WebhookDeliveryStatus,
} from "./protocol.js";
export { WebhookReceiver, type WebhookOptions, type WebhookRegistration, type WebhookDelivery } from "./webhook.js";
export { parseConfig, readConfig, createTransport, createReceiver, type EventsConfig, type ServerConfig } from "./config.js";
export { normalizeRequestError } from "./request-error.js";
export { retryable, retryOperation } from "./retry.js";
export { boundedResponse, defaultResponseLimits, type ResponseLimits } from "./http-limits.js";
export { streamEvents } from "./stream.js";
export { EventContract } from "./validation.js";
export {
  argumentHeaderDeclarations,
  argumentHeaders,
  encodeHeaderValue,
  decodeHeaderValue,
  InvalidHeaderAnnotation,
  type ArgumentHeader,
} from "./argument-headers.js";
export { listenCatalog } from "./catalog.js";
export { watchOptionsSchema, clientSettingsSchema } from "./options.js";
export {
  webhookIdentitySchema,
  createWebhookIdentity,
  createWebhookSecret,
  rotateWebhookSecret,
  type WebhookIdentity,
} from "./webhook-identities.js";
export { subscribeWebhook } from "./webhook-subscription.js";
export { recordDelivery, type DeliveryLogRow } from "./delivery-log.js";
export { writeLoadMarker, readLoadMarker, pluginLoadMarker, type LoadMarker } from "./load-marker.js";
