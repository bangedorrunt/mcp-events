/*
 * Ported from pi-mcp-events (https://github.com/sanity-io/pi-mcp-events)
 * Copyright (c) 2026 Sanity AS
 * SPDX-License-Identifier: MIT
 */
export const EventsClientErrorCode = {
  InvalidConfiguration: 'INVALID_CONFIGURATION',
  ConfigurationReadFailed: 'CONFIGURATION_READ_FAILED',
  MissingEnvironmentVariable: 'MISSING_ENVIRONMENT_VARIABLE',
  InvalidState: 'INVALID_STATE',
  StateReadFailed: 'STATE_READ_FAILED',
  StateWriteFailed: 'STATE_WRITE_FAILED',
  InvalidOptions: 'INVALID_OPTIONS',
  InvalidCatalog: 'INVALID_CATALOG',
  UnsupportedEventSchema: 'UNSUPPORTED_EVENT_SCHEMA',
  InvalidArguments: 'INVALID_ARGUMENTS',
  InvalidEvent: 'INVALID_EVENT',
  EventNotFound: 'EVENT_NOT_FOUND',
  UnsupportedDeliveryMode: 'UNSUPPORTED_DELIVERY_MODE',
  AlreadyWatching: 'ALREADY_WATCHING',
  Closed: 'CLOSED',
  Stopped: 'STOPPED',
  LimitExceeded: 'LIMIT_EXCEEDED',
  StateLockTimeout: 'STATE_LOCK_TIMEOUT',
  ConnectionFailed: 'CONNECTION_FAILED',
  RequestFailed: 'REQUEST_FAILED',
  InvalidResponse: 'INVALID_RESPONSE',
  ConsumerFailed: 'CONSUMER_FAILED',
  ConsumerRejected: 'CONSUMER_REJECTED',
  CheckpointFailed: 'CHECKPOINT_FAILED',
  RetryExhausted: 'RETRY_EXHAUSTED',
  SubscriptionTerminated: 'SUBSCRIPTION_TERMINATED',
} as const;
export type EventsClientErrorCode = typeof EventsClientErrorCode[keyof typeof EventsClientErrorCode];

export class EventsClientError extends Error {
  readonly code: EventsClientErrorCode;
  readonly details?: Readonly<Record<string, unknown>>;
  readonly retryable?: boolean;
  constructor(code: EventsClientErrorCode, message: string, options: ErrorOptions & {details?: Record<string, unknown>; retryable?: boolean} = {}) {
    super(message, options);
    this.name = 'EventsClientError';
    this.code = code;
    if (options.details !== undefined) this.details = options.details;
    if (options.retryable !== undefined) this.retryable = options.retryable;
  }
}

export class ConsumerError extends Error {
  readonly retryable: boolean;
  constructor(message: string, options: ErrorOptions & {retryable: boolean}) {
    super(message, options);
    this.name = 'ConsumerError';
    this.retryable = options.retryable;
  }
}

export function limitExceeded(limit: string, max: number, options?: {retryable?: boolean}) {
  return new EventsClientError(EventsClientErrorCode.LimitExceeded, `MCP Events client limit exceeded: ${limit} (${max})`, {details: {limit, max}, ...(options?.retryable === undefined ? {} : {retryable: options.retryable})});
}
