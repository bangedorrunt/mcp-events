/*
 * Ported/adapted from agy-mcp-events core (stronger retry classification).
 * Copyright (c) 2026 agy-mcp-events contributors
 * SPDX-License-Identifier: MIT
 */
import pRetry from 'p-retry';
import delay from 'delay';
import {EventsClientError, EventsClientErrorCode} from './errors.js';
import {EventProtocolError, EventProtocolErrorCode} from './protocol.js';

type RetryOptions = {
  maxRetries: number;
  retryMs: number;
  signal: AbortSignal;
  onRetry(): Promise<void>;
  shouldRetry?(error: unknown): boolean;
  randomize?: boolean;
  retryFloorMs?: number;
};

export function retryable(error: unknown): boolean {
  if (error instanceof EventsClientError) {
    if (error.retryable !== undefined) return error.retryable;
    return error.code === EventsClientErrorCode.RequestFailed
      || error.code === EventsClientErrorCode.ConsumerRejected
      || error.code === EventsClientErrorCode.CheckpointFailed;
  }
  if (!(error instanceof EventProtocolError)) return false;
  return !([
    EventProtocolErrorCode.MethodNotFound,
    EventProtocolErrorCode.InvalidParams,
    EventProtocolErrorCode.MissingRequiredClientCapability,
    EventProtocolErrorCode.UnsupportedProtocolVersion,
    EventProtocolErrorCode.NotFound,
    EventProtocolErrorCode.Forbidden,
    EventProtocolErrorCode.Unsupported,
  ] as number[]).includes(error.code);
}

export async function retryOperation<T>(operation: () => Promise<T>, options: RetryOptions): Promise<T> {
  const shouldRetry = options.shouldRetry ?? retryable;
  const minimumDelay = Math.max(options.retryMs, options.retryFloorMs ?? 0);
  try {
    return await pRetry(operation, {
      retries: options.maxRetries,
      minTimeout: Math.min(minimumDelay, 30_000),
      maxTimeout: 30_000,
      factor: 2,
      ...(options.randomize === undefined ? {} : {randomize: options.randomize}),
      signal: options.signal,
      shouldRetry: ({error}) => shouldRetry(error),
      onFailedAttempt: async ({error, retriesLeft, retryDelay}) => {
        if (retriesLeft <= 0 || !shouldRetry(error)) return;
        await options.onRetry();
        // delay supports intervals beyond Node's 32-bit setTimeout ceiling.
        if (minimumDelay > retryDelay) await delay(minimumDelay - retryDelay, {signal: options.signal});
      },
    });
  } catch (error) {
    options.signal.throwIfAborted();
    if (!shouldRetry(error)) throw error;
    throw new EventsClientError(EventsClientErrorCode.RetryExhausted, 'Event delivery retry limit reached', {
      cause: error,
      details: {maxRetries: options.maxRetries},
    });
  }
}

/**
 * Inter-reconnect pause for the push loop (core review C12): floor +
 * exponential backoff with ±50% jitter. failures counts consecutive streams
 * without progress (reset it when a stream delivers); baseMs is the floor and
 * the backoff unit; randomness is injectable so tests are deterministic.
 */
export function reconnectDelayMs(failures: number, baseMs: number, random: () => number = Math.random, capMs = 30_000): number {
  const base = Math.max(1, baseMs);
  const backoff = Math.min(base * 2 ** Math.max(0, Math.min(failures, 10)), capMs);
  return Math.max(base, backoff * (0.5 + random() * 0.5));
}
