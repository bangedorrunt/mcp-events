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
  PayloadMode as StatePayloadMode,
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
// Internal file/lock/legacy helpers (core review C10). Canonical home is
// ./internals.js; these aliases keep current adapter and test callers
// compiling until step 3 removes them. New code must import internals.js.
/** @deprecated Import from "@mcp-events/core/internals" instead. */
export { readJsonFile, statePaths, writeJsonFileAtomic } from "./internals.js";
export type { LockHandle, LockOptions } from "./state/lock.js";
export { createSeenSet } from "./internals.js";
export type { OpenStateStoreOptions, StateStore } from "./state/store.js";
export { openStateStore, scopedEventSeenKey, scopedEventPendingId, scopedGapPendingId } from "./state/store.js";
export { degradeToTmpStore, type DegradedStoreItem } from "./state/degrade.js";
export type { LegacyReader, LegacyStateSnapshot, MigrationResult } from "./internals.js";
export type { MigrateOptions } from "./internals.js";
/** @deprecated Import from "@mcp-events/core/internals" instead. */
export {
  builtinLegacyReaders,
  migrateLegacyState,
  readAgyLegacy,
  readClaudeLegacy,
  readOpencodeLegacy,
  readPiLegacy,
} from "./internals.js";

// Non-state core (ported from pi-mcp-events fork, stronger pieces from agy/opencode where noted)
export { EventsClient, type ClientOptions, type CatchUpOptions, type WatchOptions, type Watch, type WatchStatus as ClientWatchStatus, type Observation, ConsumerError } from "./client.js";
export { selectDeliveryMode, type ModeCapabilities } from "./mode.js";
export { EventsClientError, EventsClientErrorCode, limitExceeded } from "./errors.js";
export { createHttpTransport, EventsWire, nameHeader } from "./wire.js";
export {
  EVENTS_EXTENSION,
  PROTOCOL_VERSION,
  SUBSCRIPTION_ID,
  clientInfo,
  clientCapabilities,
  EventMethod,
  EventNotification,
  EventProtocolError,
  EventProtocolErrorCode,
  canonical,
  normalizeTimestampOffset,
  deliveryMode,
  descriptor,
  occurrence,
  completeResult,
  catalogResult,
  pollResult,
  deliveryStatusSchema,
  subscribeResult,
  remoteError,
  activeNotification,
  heartbeatNotification,
  errorNotification,
  type DeliveryMode,
  type EventDescriptor,
  type EventOccurrence,
  type WebhookDeliveryStatus,
} from "./protocol.js";
export {
  WebhookReceiver,
  webhookOptionsSchema,
  validateWebhookAddress,
  type WebhookOptions,
  type WebhookRegistration,
  type WebhookDelivery,
  type WebhookReceiverPort,
} from "./webhook.js";
export {
  parseConfig,
  readConfig,
  createTransport,
  createReceiver,
  payloadModeSchema,
  readTokenFile,
  type EventsConfig,
  type ServerConfig,
  type WatchConfig,
  type WebhookConfig,
  type ClientConfig,
  type PayloadMode,
} from "./config.js";
export { normalizeRequestError } from "./request-error.js";
export { retryable, retryOperation, reconnectDelayMs } from "./retry.js";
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
  webhookSecretSchema,
  createWebhookIdentity,
  createWebhookSecret,
  rotateWebhookSecret,
  WebhookIdentities,
  type WebhookIdentity,
} from "./webhook-identities.js";
export { subscribeWebhook } from "./webhook-subscription.js";
export { recordDelivery, type DeliveryLogRow } from "./delivery-log.js";
export { writeLoadMarker, writeLoadMarkerV1, readLoadMarker, pluginLoadMarker, coreVersion, type LoadMarker } from "./load-marker.js";
export { failureDiagnostic, webhookDiagnostic } from "./diagnostics.js";

// Pi/agy state helpers (ported for adapter compat; v1 store is in state/*)
export { Inbox, Checkpoints, type InboxItem, type InboxOptions, type CheckpointOptions } from "./inbox.js";
export { SessionState, type SessionIdentity, type SessionStateOptions, type PersistenceWarning } from "./session-state.js";
export { WatchDefinitions, watchDefinition, type WatchDefinition } from "./watch-definitions.js";
export { encodeState, decodeState, readState, writeState } from "./state-file.js";

// Phase B folds + store interpreter (pure; the interpreter drives them with HostArms).
export {
  createDeliveryFold,
  initialDelivery,
  OFFER_MAX_ITEMS,
  OFFER_MAX_BYTES,
  DELIVERY_RENEW_MS,
  DELIVERY_STORE_RETRY_MS,
  DELIVERY_CLAIM_CEILING_MS,
  type ClaimId,
  type ItemDescriptor,
  type ItemId,
  type HeldItem,
  type BatchView,
  type DeliveryModel,
  type DeliveryMsg,
  type DeliveryCmd,
  type DeliveryFold,
  type CoalesceTag,
  type Persistence,
  type StoreOp,
  type PendingServe,
} from "./fold/delivery.js";
export {
  createNotices,
  initialNotices,
  NOTICE_DEFAULT_CAPACITY,
  noticeFold,
  type NoticeModel,
  type NoticeMsg,
  type NoticeCmd,
} from "./fold/notice.js";
export {
  watchLifecycleFold,
  initialWatch,
  WATCH_RETRY_BASE_MS,
  WATCH_RETRY_CAP_MS,
  type WatchRuntimeState,
  type WatchLifecycleMsg,
  type WatchLifecycleCmd,
} from "./fold/watch-lifecycle.js";
export {
  protocolFold,
  initialClient,
  boundedAdd,
  boundedHas,
  CLIENT_RETRY_BASE_MS,
  CLIENT_RETRY_CAP_MS,
  CLIENT_SEEN_MAX,
  type ClientModel,
  type ClientMsg,
  type ClientCmd,
  type ClientStatus,
  type BoundedSet,
  type ObservationDescriptor,
  type EventDescriptor as ClientEventDescriptor,
  type TransportEndpoint,
} from "./fold/client-protocol.js";
export {
  TransportRunner,
  type RunnerSpec,
  type RunnerPreset,
  type RunnerDeps,
  type RunnerReport,
} from "./fold/transport.js";
// NOTE: the fold's EventDescriptor is intentionally not re-exported here;
// protocol.js already owns that name (SEP-3415 wire type). Import it from
// the fold module directly if needed.
export {
  EventsInterpreter,
  systemTimers,
  systemClock,
  DEFAULT_OP_TIMEOUT_MS,
  type InterpreterOptions,
  type HostArms,
  type TimerControl,
  type Clock,
} from "./fold/interpreter.js";
