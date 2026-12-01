// bd-events-plugins-uniform-05zl7: bridge to @mcp-events/core.
// Non-state symbols re-exported from core; state wiring kept local until core store lands.
export {
  EventsClient,
  type ClientOptions,
  type CatchUpOptions,
  type WatchOptions,
  type Watch,
  type ClientWatchStatus as WatchStatus,
  type Observation,
  EventsClientError,
  EventsClientErrorCode,
  createHttpTransport,
  EventsWire,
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
  WebhookReceiver,
  type WebhookOptions,
  type WebhookRegistration,
  type WebhookDelivery,
  parseConfig,
  readConfig,
  createTransport,
  createReceiver,
  type EventsConfig,
  type ServerConfig,
} from '@mcp-events/core';

// State wiring: kept local until @mcp-events/core store lands (see CORE-BRIDGE-TODO.md)
export { Inbox, Checkpoints, type InboxItem, type InboxOptions, type CheckpointOptions } from './inbox.js';
export { SessionState, type SessionStateOptions, type PersistenceWarning } from './session-state.js';
export type { WebhookIdentity } from './webhook-identities.js';

// Missing from core exports (TODO: remove when @mcp-events/core exports these)
export { canonical, normalizeTimestampOffset, occurrence, remoteError, subscribeResult, deliveryMode } from './protocol.js';
export { failureDiagnostic, webhookDiagnostic } from './diagnostics.js';
