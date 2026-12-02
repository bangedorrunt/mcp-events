/*
 * Ported from pi-mcp-events (https://github.com/sanity-io/pi-mcp-events)
 * Copyright (c) 2026 Sanity AS
 * SPDX-License-Identifier: MIT
 */
import delay from 'delay';
import {EventsClientError, EventsClientErrorCode as ErrorCode} from './errors.js';
import {
  completeResult, EventMethod, EventProtocolError, normalizeTimestampOffset, subscribeResult,
  type EventOccurrence, type WebhookDeliveryStatus,
} from './protocol.js';
import {normalizeRequestError} from './request-error.js';
import {retryOperation} from './retry.js';
import type {WebhookIdentity} from './webhook-identities.js';
import type {WebhookReceiverPort} from './webhook.js';
import type {EventsWire} from './wire.js';

function withAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (signal === undefined) return promise;
  if (signal.aborted) return Promise.reject(signal.reason ?? new DOMException('The operation was aborted', 'AbortError'));
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(signal.reason ?? new DOMException('The operation was aborted', 'AbortError'));
    signal.addEventListener('abort', abort, {once: true});
    promise.then(
      value => { signal.removeEventListener('abort', abort); resolve(value); },
      (error: unknown) => { signal.removeEventListener('abort', abort); reject(error); },
    );
  });
}

type SubscriptionOptions = {
  webhookIdentity?: WebhookIdentity | undefined;
  rotateSecretOnRefresh?: boolean | undefined;
  onWebhookSecretRotated?: ((identity: WebhookIdentity) => Promise<void> | void) | undefined;
  name: string;
  arguments: Record<string, unknown>;
  maxAgeMs?: number | undefined;
  ttlMs?: number | null | undefined;
  webhookRefreshMs: number;
  webhookUnsubscribeTimeoutMs: number;
  retryMs: number;
  maxRetries: number;
  /** Clock for grant-expiry math (ms). Defaults to Date.now; inject a fake in
   * tests so renewal timing is deterministic. */
  now?: (() => number) | undefined;
};

type Callbacks = {
  validate(): void;
  cursor(): string | null;
  active(cursor: string | null, truncated: boolean, deliveryStatus?: WebhookDeliveryStatus): Promise<void>;
  event(event: EventOccurrence): Promise<void>;
  gap(cursor: string | null): Promise<void>;
  deliveryStatus(status: WebhookDeliveryStatus): Promise<void>;
  refreshCatalog(): Promise<void>;
  retrying(): Promise<void>;
  cleanupFailed?(error: EventsClientError): Promise<void> | void;
};

export async function subscribeWebhook(
  wire: EventsWire,
  receiver: WebhookReceiverPort,
  options: SubscriptionOptions,
  watchSignal: AbortSignal,
  callbacks: Callbacks,
) {
  const intake = new AbortController();
  const stopped = new AbortController();
  const signal = AbortSignal.any([watchSignal, intake.signal, stopped.signal]);
  let tail = Promise.resolve();
  let deliveryVersion = 0;

  const enqueue = (operation: () => Promise<void>) => {
    const pending = tail.then(async () => { stopped.signal.throwIfAborted(); await operation(); });
    tail = pending.catch(error => { stopped.abort(error); });
    return pending;
  };

  type Grant = {cursor: string | null; truncated: boolean; deliveryStatus?: WebhookDeliveryStatus | undefined; checkpoint?: boolean | undefined};
  let pendingUpdate: {result?: Grant | undefined; gapCursor?: string | undefined; retrying: boolean} | undefined;

  const queueUpdate = (result?: Grant) => {
    const gapCursor = result?.truncated && result.cursor !== null ? result.cursor : undefined;
    if (pendingUpdate) {
      if (result) pendingUpdate.result = result;
      pendingUpdate.gapCursor = gapCursor ?? pendingUpdate.gapCursor;
      pendingUpdate.retrying = result === undefined;
      return;
    }
    const update = {result, gapCursor, retrying: result === undefined};
    pendingUpdate = update;
    void enqueue(async () => {
      if (pendingUpdate === update) pendingUpdate = undefined;
      const grant = update.result;
      if (grant) {
        const truncated = update.gapCursor !== undefined && update.gapCursor === grant.cursor;
        if (update.gapCursor !== undefined && (!truncated || grant.checkpoint === false)) await callbacks.gap(update.gapCursor);
        if (grant.checkpoint !== false) await callbacks.active(grant.cursor, truncated, grant.deliveryStatus);
        if (grant.deliveryStatus) await callbacks.deliveryStatus(grant.deliveryStatus);
      }
      if (update.retrying) await callbacks.retrying();
    }).catch(() => {});
  };

  signal.throwIfAborted();
  await receiver.start();
  signal.throwIfAborted();

  const registration = receiver.register(body => {
    if ('type' in body && body.type === 'terminated') {
      return enqueue(async () => {
        stopped.abort(new EventsClientError(ErrorCode.SubscriptionTerminated, 'Webhook subscription terminated', {cause: new EventProtocolError(body.error)}));
      });
    }
    pendingUpdate = undefined;
    deliveryVersion++;
    return enqueue(async () => {
      if ('type' in body) await callbacks.gap(body.cursor);
      else await callbacks.event(body);
    });
  }, options.webhookIdentity);

  const retry = <T>(operation: () => Promise<T>) => retryOperation(operation, {
    ...options, signal, onRetry: async () => { queueUpdate(); },
  });

  let attempted = false;
  let granted = false;
  let noExpiry = false;
  let cleanupError: EventsClientError | undefined;
  const clock = options.now ?? Date.now;

  const cleanup = async () => {
    intake.abort(new EventsClientError(ErrorCode.Stopped, 'Webhook subscription stopped'));
    const controller = new AbortController();
    const deadline = setTimeout(() => controller.abort(new EventsClientError(
      ErrorCode.ConnectionFailed, 'Webhook subscription cleanup timed out',
    )), options.webhookUnsubscribeTimeoutMs);
    try {
      try { await withAbort(registration.drain({tombstone: attempted}), controller.signal); }
      catch (error) {
        cleanupError = error instanceof EventsClientError && error.code === ErrorCode.ConnectionFailed
          ? error : new EventsClientError(ErrorCode.ConnectionFailed, 'Webhook registration could not drain', {cause: error});
        void registration.close({tombstone: attempted}).catch(() => {});
      }
      if (attempted) {
        try {
          controller.signal.throwIfAborted();
          await withAbort(wire.request(EventMethod.Unsubscribe, {
            name: options.name, arguments: options.arguments, delivery: {url: registration.url},
          }, completeResult, {signal: controller.signal}), controller.signal);
        } catch (error) {
          if (noExpiry) cleanupError ??= new EventsClientError(
            ErrorCode.ConnectionFailed, 'Webhook subscription could not be unsubscribed', {cause: error},
          );
        }
      }
    } finally { clearTimeout(deadline); }
    if (!cleanupError) await tail;
  };

  let failure: unknown;
  let failed = false;
  try {
    while (!signal.aborted) {
      if (noExpiry) {
        try { await retry(callbacks.refreshCatalog); }
        catch { signal.throwIfAborted(); }
      }
      const rotated = granted && options.rotateSecretOnRefresh === true;
      if (rotated) registration.rotateSecret();

      const renewal = await retry(async () => {
        signal.throwIfAborted();
        callbacks.validate();
        attempted = true;
        const version = deliveryVersion;
        try {
          const result = await wire.request(EventMethod.Subscribe, {
            name: options.name, arguments: options.arguments, cursor: callbacks.cursor(),
            delivery: {mode: 'webhook', url: registration.url, secret: registration.secret},
            ...(options.maxAgeMs === undefined ? {} : {maxAgeMs: options.maxAgeMs}),
            ...(options.ttlMs === undefined ? {} : {ttlMs: options.ttlMs}),
          }, subscribeResult, {signal});
          return {result, version};
        } catch (error) { signal.throwIfAborted(); throw normalizeRequestError(error); }
      });
      const {result, version} = renewal;
      signal.throwIfAborted();
      noExpiry = result.refreshBefore === null;
      if (noExpiry && options.ttlMs !== null) throw new EventsClientError(ErrorCode.InvalidResponse, 'Server granted no expiry without an explicit request');
      const nowMs = clock();
      const remaining = result.refreshBefore === null ? Infinity : Date.parse(normalizeTimestampOffset(result.refreshBefore)) - nowMs;
      // A grant already past its refresh point is drift or a skewed server
      // clock, not a protocol violation: renew soon (with a floor so a
      // persistently stale grant cannot busy-loop) instead of stopping the
      // watch with InvalidResponse outside retry.
      const effectiveRemaining = remaining <= 0 ? Math.min(1000, options.webhookRefreshMs) : remaining;
      try { registration.bind(result.id); }
      catch (error) { throw new EventsClientError(ErrorCode.InvalidResponse, 'Server changed the webhook subscription ID', {cause: error}); }

      granted = true;
      if (rotated && options.onWebhookSecretRotated) {
        await options.onWebhookSecretRotated({routeId: registration.routeId, secret: registration.secret});
      }
      const renewAt = nowMs + Math.min(effectiveRemaining * 0.75, options.webhookRefreshMs);
      queueUpdate(version === deliveryVersion ? result : {...result, checkpoint: false});
      await delay(Math.max(0, renewAt - clock()), {signal});
    }
    signal.throwIfAborted();
  } catch (error) {
    failure = signal.aborted ? signal.reason ?? error : error;
    failed = true;
  }
  await cleanup();
  if (cleanupError) {
    try { await callbacks.cleanupFailed?.(cleanupError); }
    catch { /* cleanupFailed is advisory; the cleanup error wins */ }
    throw cleanupError;
  }
  if (failed) throw failure;
}
