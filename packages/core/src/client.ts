/*
 * Ported from pi-mcp-events (https://github.com/sanity-io/pi-mcp-events)
 * Copyright (c) 2026 Sanity AS
 * SPDX-License-Identifier: MIT
 */
import {InvalidHeaderAnnotation} from './argument-headers.js';
import {addAbortListener} from 'node:events';
import {ProtocolError, type StandardSchemaV1} from '@modelcontextprotocol/client';
import delay from 'delay';
import {z} from 'zod';
import {
  canonical, catalogResult, completeResult, normalizeTimestampOffset, EventMethod, EventProtocolError, EventProtocolErrorCode, pollResult,
  type EventDescriptor, type EventOccurrence, type WebhookDeliveryStatus,
} from './protocol.js';
import {ConsumerError, EventsClientError, EventsClientErrorCode as ErrorCode, limitExceeded} from './errors.js';
export {ConsumerError};

function withAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (signal === undefined) return promise;
  if (signal.aborted) return Promise.reject(signal.reason ?? new DOMException('The operation was aborted', 'AbortError'));
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(signal.reason ?? new DOMException('The operation was aborted', 'AbortError'));
    signal.addEventListener('abort', abort, {once: true});
    promise.then(
      (value) => {
        signal.removeEventListener('abort', abort);
        resolve(value);
      },
      (error: unknown) => {
        signal.removeEventListener('abort', abort);
        reject(error);
      },
    );
  });
}
import {retryable, retryOperation, reconnectDelayMs} from './retry.js';
import {clientSettingsSchema, watchOptionsSchema} from './options.js';
import type {WebhookIdentity} from './webhook-identities.js';
import type {WebhookReceiverPort} from './webhook.js';
import {subscribeWebhook} from './webhook-subscription.js';
import {streamEvents} from './stream.js';
import {listenCatalog} from './catalog.js';
import {normalizeRequestError} from './request-error.js';
import {EventContract} from './validation.js';
import {EventsWire} from './wire.js';
import {TransportRunner, type RunnerPreset, type RunnerReport} from './fold/transport.js';

export type WatchOptions = {
  name: string;
  arguments: Record<string, unknown>;
  mode: 'poll' | 'push' | 'webhook';
  webhookIdentity?: WebhookIdentity | undefined;
  rotateSecretOnRefresh?: boolean | undefined;
  onWebhookSecretRotated?: ((identity: WebhookIdentity) => Promise<void> | void) | undefined;
  ttlMs?: number | null | undefined;
  cursor?: string | null | undefined;
  maxAgeMs?: number | undefined;
  maxEvents?: number | undefined;
};
export type Observation =
  | {type: 'event'; event: EventOccurrence}
  | {type: 'gap'; cursor: string | null}
  | {type: 'status'; status: 'retrying' | 'stopped'}
  | {type: 'status'; status: 'webhook-delivery'; deliveryStatus: WebhookDeliveryStatus}
  | {type: 'status'; status: 'source-error'; error: EventProtocolError};
export type WatchStatus = 'starting' | 'active' | 'retrying' | 'suspended' | 'stopped';
export type CatchUpOptions = {until: number; maxPages?: number; maxMs?: number};
export type Watch = {
  readonly replayComplete: boolean;
  readonly status: WatchStatus;
  readonly ready: Promise<void>;
  readonly closed: Promise<void>;
  readonly cursor: string | null;
  readonly options: WatchOptions;
  stop(): Promise<void>;
};
export type ClientOptions = {
  webhookReceiver?: WebhookReceiverPort;
  webhookRefreshMs?: number;
  webhookUnsubscribeTimeoutMs?: number;
  pollFloorMs?: number;
  heartbeatMs?: number;
  catalogAckTimeoutMs?: number;
  retryMs?: number;
  maxRetries?: number;
  maxSubscriptions?: number;
  maxCatalogEntries?: number;
  maxCatalogPages?: number;
  maxPollBytes?: number;
  maxResponseBytes?: number;
  maxTrackedEventIds?: number;
  resumeMaxAgeMs?: number;
  randomSource?: () => number;
};
const clientSchema = clientSettingsSchema.extend({webhookReceiver: z.custom<WebhookReceiverPort>(value => typeof value === 'object' && value !== null && typeof (value as any).start === 'function' && typeof (value as any).register === 'function' && typeof (value as any).close === 'function').optional()});
type CatalogEntry = EventContract | {descriptor: EventDescriptor; error: EventsClientError; excluded?: boolean};
class StalledPollError extends Error {}

function needsRediscovery(error: unknown): boolean {
  if (!(error instanceof EventProtocolError)) return false;
  if (error.code === EventProtocolErrorCode.NotFound) return true;
  const data = error.data;
  return error.code === EventProtocolErrorCode.Unsupported
    && typeof data === 'object' && data !== null && 'reason' in data && data.reason === 'schema_changed';
}

export class EventsClient {
  private readonly wire: EventsWire;
  private readonly settings: z.output<typeof clientSchema>;
  private readonly lifetime = new AbortController();
  private readonly watches = new Map<string, Watch>();
  private readonly catalogListeners = new Set<() => void>();
  private catalogEntries = new Map<string, CatalogEntry>();
  private refreshing: Promise<EventDescriptor[]> | undefined = undefined;
  private catalog?: Readonly<Pick<Watch, 'ready' | 'closed'>>;
  private catalogRunning = false;

  get catalogUpdates() { return this.catalog; }
  get catalogIssues() {
    return [...this.catalogEntries.values()].flatMap(entry => 'error' in entry
      ? [{name: entry.descriptor.name, error: entry.error}] : []);
  }

  constructor(wire: EventsWire, settings: ClientOptions = {}) {
    this.wire = wire;
    const parsed = clientSchema.safeParse(settings);
    if (!parsed.success) throw new EventsClientError(ErrorCode.InvalidOptions, 'Invalid MCP Events client options', {cause: parsed.error});
    this.settings = parsed.data;
    this.wire.setResponseLimits(this.settings);
    this.wire.setEventHeaders((name, args) => {
      const contract = this.catalogEntries.get(name);
      if (!contract || 'error' in contract) return {};
      try { return contract.argumentHeaders(args); }
      catch (error) { throw new EventsClientError(ErrorCode.InvalidArguments, 'Invalid annotated event arguments', {cause: error}); }
    }, signal => this.refreshAfterCurrent(signal ?? this.lifetime.signal));
  }
  async connect() {
    this.assertOpen();
    let extension: Record<string, unknown>;
    try { extension = await this.wire.connect(this.lifetime.signal); }
    catch (error) {
      this.lifetime.signal.throwIfAborted();
      if (error instanceof ProtocolError || error instanceof EventProtocolError) throw normalizeRequestError(error);
      throw new EventsClientError(ErrorCode.ConnectionFailed, 'MCP Events connection failed', {cause: error});
    }
    await this.refresh();
    this.assertOpen();
    if (extension.listChanged === true && !this.catalogRunning) {
      this.catalogRunning = true;
      this.catalog = listenCatalog(this.wire, {
        ...this.settings, signal: this.lifetime.signal,
        refresh: async () => {
          // A notification must trigger a read that starts after that notification.
          await this.refreshing?.catch(() => {});
          await this.refresh();
          for (const listener of [...this.catalogListeners]) {
            try {
              listener();
            } catch {
              /* Listener delivery must not break the catalog loop. */
            }
          }
        },
      });
      void this.catalog.closed.finally(() => { this.catalogRunning = false; }).catch(() => {});
    }
  }
  list() { return [...this.catalogEntries.values()].filter(entry => !('excluded' in entry && entry.excluded)).map(entry => entry.descriptor); }
  refresh(): Promise<EventDescriptor[]> {
    if (this.refreshing) return this.refreshing;
    this.refreshing = this.readCatalog().finally(() => { this.refreshing = undefined; });
    return this.refreshing;
  }
  private async refreshAfterCurrent(signal: AbortSignal) {
    signal.throwIfAborted();
    const aborted = Promise.withResolvers<never>();
    const listener = addAbortListener(signal, () => aborted.reject(signal.reason));
    const refresh = async () => {
      await this.refreshing?.catch(() => {});
      signal.throwIfAborted();
      return this.refresh();
    };
    try { return await Promise.race([refresh(), aborted.promise]); }
    finally { listener[Symbol.dispose](); }
  }
  private async request<S extends StandardSchemaV1>(method: string, params: Record<string, unknown>, schema: S, signal: AbortSignal) {
    this.assertOpen();
    try { return await this.wire.request(method, params, schema, {signal}); }
    catch (error) { signal.throwIfAborted(); throw normalizeRequestError(error); }
  }
  private async readCatalog() {
    const entries = new Map<string, CatalogEntry>();
    const cursors = new Set<string>();
    let cursor: string | undefined;
    let pages = 0;
    do {
      if (pages++ >= this.settings.maxCatalogPages) throw limitExceeded('maxCatalogPages', this.settings.maxCatalogPages);
      const result = await this.request(EventMethod.List, cursor === undefined ? {} : {cursor}, catalogResult, this.lifetime.signal);
      for (const descriptor of result.events) {
        if (entries.has(descriptor.name)) throw new EventsClientError(ErrorCode.InvalidCatalog, 'Duplicate event name in catalog', {details: {name: descriptor.name}});
        if (entries.size >= this.settings.maxCatalogEntries) throw limitExceeded('maxCatalogEntries', this.settings.maxCatalogEntries);
        try { entries.set(descriptor.name, new EventContract(descriptor, this.wire.usesHttpHeaders)); }
        catch (error) {
          entries.set(descriptor.name, {descriptor, excluded: error instanceof InvalidHeaderAnnotation, error: new EventsClientError(
            ErrorCode.UnsupportedEventSchema, 'Event schemas are unsupported or invalid', {cause: error, details: {name: descriptor.name}},
          )});
        }
      }
      cursor = result.nextCursor;
      if (cursor !== undefined && cursors.has(cursor)) throw new EventsClientError(ErrorCode.InvalidCatalog, 'Event catalog pagination repeated a cursor');
      if (cursor !== undefined) cursors.add(cursor);
    } while (cursor !== undefined);
    this.catalogEntries = entries;
    return this.list();
  }
  private assertOpen() {
    if (this.lifetime.signal.aborted) throw new EventsClientError(ErrorCode.Closed, 'MCP Events client is closed');
  }
  private contract(options: WatchOptions) {
    const contract = this.catalogEntries.get(options.name);
    if (!contract) throw new EventsClientError(ErrorCode.EventNotFound, 'Event is not in the current catalog', {details: {name: options.name}});
    if ('error' in contract) throw contract.error;
    if (!contract.descriptor.delivery.includes(options.mode)) throw new EventsClientError(ErrorCode.UnsupportedDeliveryMode, 'Event does not offer this delivery mode', {details: {name: options.name, mode: options.mode}});
    try { contract.arguments(options.arguments); }
    catch (error) { throw new EventsClientError(ErrorCode.InvalidArguments, 'Subscription arguments do not match inputSchema', {cause: error}); }
    return contract;
  }
  /** Notify when the server catalog changes (the runner re-lists through the fold). */
  onCatalogChanged(cb: () => void): () => void {
    this.catalogListeners.add(cb);
    return () => {
      this.catalogListeners.delete(cb);
    };
  }
  /**
   * Build the per-watch transport runner. Adapters attach it to the
   * interpreter, drive it through client-slot messages, and never touch
   * the wire themselves.
   */
  createRunner(preset: RunnerPreset, report: RunnerReport): TransportRunner {
    const options = {name: preset.name, arguments: preset.args, mode: preset.mode};
    // Constructor-time validation, mirroring what EventsClient.watch used to
    // enforce: unknown events, bad arguments and unsupported modes fail here,
    // not mid-stream.
    this.contract(options);
    return new TransportRunner({
      ...preset,
      heartbeatMs: this.settings.heartbeatMs,
      pollFloorMs: this.settings.pollFloorMs,
      maxPollBytes: this.settings.maxPollBytes,
      resumeMaxAgeMs: this.settings.resumeMaxAgeMs,
    }, {
      wire: this.wire,
      receiver: this.settings.webhookReceiver,
      refreshMs: this.settings.webhookRefreshMs,
      unsubscribeTimeoutMs: this.settings.webhookUnsubscribeTimeoutMs,
      refreshCatalog: async () => {
        await this.refresh();
        this.contract(options);
      },
      validateEvent: event => {
        this.contract(options).event(event);
      },
      onListChanged: cb => this.onCatalogChanged(cb),
      ...(this.settings.randomSource === undefined ? {} : {random: this.settings.randomSource}),
    }, report);
  }
  watch(input: WatchOptions, accept: (observation: Observation) => Promise<void> | void, checkpoint?: (cursor: string | null) => Promise<void> | void, catchUp?: CatchUpOptions): Watch {
    this.assertOpen();
    const parsed = watchOptionsSchema.safeParse(input);
    if (!parsed.success) throw new EventsClientError(ErrorCode.InvalidOptions, 'Invalid event watch options', {cause: parsed.error});
    // Bounded resume: a saved cursor replays at most resumeMaxAgeMs back unless
    // the watch sets its own maxAgeMs. Fresh watches (no cursor) stay unbounded.
    const maxAgeMs = parsed.data.maxAgeMs ?? (parsed.data.cursor == null ? undefined : this.settings.resumeMaxAgeMs);
    const options = {...parsed.data, maxAgeMs};
    if (catchUp) {
      const bounded = z.strictObject({until: z.number().int().min(0).max(8.64e15), maxPages: z.number().int().positive().max(100).optional(), maxMs: z.number().int().positive().max(5000).optional()}).safeParse(catchUp);
      if (!bounded.success || options.cursor === undefined || options.cursor === null) throw new EventsClientError(ErrorCode.InvalidOptions, 'Catch-up requires a saved cursor and bounded replay options');
    }
    this.contract(options);
    if (options.mode === 'webhook' && !this.settings.webhookReceiver) {
      throw new EventsClientError(ErrorCode.InvalidOptions, 'Webhook watches require a webhookReceiver');
    }
    let key: string;
    try { key = canonical([options.name, options.arguments, options.mode]); }
    catch (error) { throw new EventsClientError(ErrorCode.InvalidArguments, 'Event arguments must be JSON values', {cause: error}); }
    if (this.watches.has(key)) throw new EventsClientError(ErrorCode.AlreadyWatching, 'This subscription is already running');
    if (this.watches.size >= this.settings.maxSubscriptions) throw limitExceeded('maxSubscriptions', this.settings.maxSubscriptions);
    const local = new AbortController();
    const signal = AbortSignal.any([local.signal, this.lifetime.signal]);
    let replayComplete = false;
    let replayGap = false;
    let pages = 0;
    const catchUpTimer = catchUp ? setTimeout(() => local.abort(new EventsClientError(ErrorCode.Stopped, 'Catch-up time limit reached')), catchUp.maxMs ?? 5000) : undefined;
    const ready = Promise.withResolvers<void>();
    void ready.promise.catch(() => {});
    let cursor = options.cursor ?? null;
    let currentStatus: WatchStatus = 'starting';
    const seen = new Set<string>();
    const deliveredGaps = new Set<string | null>();
    const waitForCallback = <T>(callback: (value: T, signal: AbortSignal) => Promise<void> | void, value: T, callbackSignal = signal) => {
      callbackSignal.throwIfAborted();
      const pending = Promise.resolve().then(() => callback(value, callbackSignal));
      void pending.catch(() => {});
      return withAbort(pending, callbackSignal);
    };
    const status = async (value: 'retrying' | 'stopped', callbackSignal = signal) => {
      currentStatus = value;
      try { await waitForCallback(accept, {type: 'status', status: value}, callbackSignal); }
      catch { /* A full consumer inbox must not prevent delivery retries. */ }
    };
    const retry = <T>(operation: () => Promise<T>, retrySignal = signal) => retryOperation(operation, {
      ...this.settings, signal: retrySignal, onRetry: () => status('retrying', retrySignal),
    });
    const deliver = (observation: Observation, callbackSignal = signal) => {
      if (observation.type === 'gap') {
        replayGap = true;
        if (deliveredGaps.has(observation.cursor)) return Promise.resolve();
      }
      return retry(async () => {
        try { await waitForCallback(accept, observation, callbackSignal); }
        catch (error) {
          callbackSignal.throwIfAborted();
          if (error instanceof ConsumerError && error.retryable) {
            throw new EventsClientError(ErrorCode.ConsumerRejected, 'Event consumer rejected delivery', {cause: error});
          }
          throw new EventsClientError(ErrorCode.ConsumerFailed, 'Event consumer failed', {cause: error});
        }
        if (observation.type === 'gap') {
          deliveredGaps.add(observation.cursor);
          if (deliveredGaps.size > this.settings.maxTrackedEventIds) deliveredGaps.delete(deliveredGaps.values().next().value!);
        }
      }, callbackSignal);
    };
    const advance = async (next: string | null, callbackSignal = signal) => {
      await retry(async () => {
        try { if (checkpoint) await waitForCallback(checkpoint, next, callbackSignal); }
        catch (error) {
          callbackSignal.throwIfAborted();
          throw new EventsClientError(ErrorCode.CheckpointFailed, 'Event checkpoint failed', {
            cause: error,
            retryable: error instanceof ConsumerError && error.retryable,
          });
        }
      }, callbackSignal);
      cursor = next;
    };
    const validateEvent = (event: EventOccurrence) => {
      try { this.contract(options).event(event); }
      catch (error) {
        if (error instanceof EventsClientError) throw error;
        throw new EventsClientError(ErrorCode.InvalidEvent, 'Event does not match its advertised name or payloadSchema', {cause: error});
      }
    };
    const emit = async (event: EventOccurrence) => {
      try { validateEvent(event); }
      catch (error) {
        if (event.name !== options.name || !(error instanceof EventsClientError) || error.code !== ErrorCode.InvalidEvent) throw error;
        await retry(() => this.refreshAfterCurrent(signal));
        signal.throwIfAborted();
        validateEvent(event);
      }
      if (seen.has(event.eventId)) return false;
      if (!catchUp || Date.parse(normalizeTimestampOffset(event.timestamp)) <= catchUp.until) await deliver({type: 'event', event});
      seen.add(event.eventId);
      if (seen.size > this.settings.maxTrackedEventIds) seen.delete(seen.values().next().value!);
      return true;
    };
    const rediscover = async () => {
      await retry(() => this.refresh());
      this.contract(options);
      await deliver({type: 'gap', cursor: null});
      await advance(null);
    };
    const fetchPoll = () => this.request(EventMethod.Poll, {
      name: options.name, arguments: options.arguments, cursor, maxEvents: options.maxEvents,
      ...(options.maxAgeMs === undefined ? {} : {maxAgeMs: options.maxAgeMs}),
    }, pollResult, signal);
    const readPoll = async () => {
      try { return await fetchPoll(); }
      catch (error) {
        if (!needsRediscovery(error)) throw error;
        await rediscover();
        return fetchPoll();
      }
    };
    const poll = async () => {
      while (!signal.aborted) {
        const result = await retryOperation(async () => {
          this.contract(options);
          const result = await readPoll();
          if (result.events.length > options.maxEvents) throw new EventsClientError(ErrorCode.InvalidResponse, 'Poll response exceeds the requested batch size', {details: {maxEvents: options.maxEvents}});
          if (Buffer.byteLength(JSON.stringify(result)) > this.settings.maxPollBytes) throw limitExceeded('maxPollBytes', this.settings.maxPollBytes);
          let progressed = result.cursor !== cursor;
          if ((result.cursor !== null || catchUp) && result.truncated) await deliver({type: 'gap', cursor: result.cursor});
          for (const event of result.events) {
            signal.throwIfAborted();
            if (await emit(event)) progressed = true;
          }
          await advance(result.cursor);
          currentStatus = 'active';
          ready.resolve();
          if (result.hasMore && !progressed) throw new StalledPollError('Poll backlog did not advance its cursor or deliver a new event');
          return result;
        }, {
          ...this.settings, signal, onRetry: () => status('retrying'),
          randomize: true, retryFloorMs: this.settings.pollFloorMs,
          shouldRetry: error => error instanceof StalledPollError || retryable(error)
            || (error instanceof EventProtocolError && error.code === EventProtocolErrorCode.ResourceExhausted),
        });
        if (catchUp) {
          pages++;
          if (!result.hasMore) { replayComplete = result.cursor !== null && !replayGap; return; }
          if (pages >= (catchUp.maxPages ?? 100)) return;
        }
        if (!result.hasMore) await delay(Math.max(this.settings.pollFloorMs, result.nextPollMs), {signal});
      }
    };
    const push = async () => {
      const terminationReason = (error: unknown) => error instanceof EventsClientError && error.code === ErrorCode.SubscriptionTerminated
        ? error.cause : error;
      let rediscovered = false;
      let rediscoveryPending = false;
      // Consecutive streams without progress: the reconnect pause escalates
      // instead of restarting a fresh budget every lap (core review C12).
      let failures = 0;
      const random = this.settings.randomSource ?? Math.random;
      while (!signal.aborted) {
        let progressed = false;
        await retryOperation(async () => {
          if (rediscoveryPending) {
            await rediscover();
            rediscoveryPending = false;
          }
          this.contract(options);
          let firstProgressAt: number | undefined;
          let healthy = false;
          const progress = () => {
            const now = performance.now();
            firstProgressAt ??= now;
            healthy = now - firstProgressAt >= this.settings.heartbeatMs * 2;
            if (healthy) rediscovered = false;
            currentStatus = 'active';
            progressed = true;
          };
          try {
            await streamEvents(this.wire, {
              name: options.name, arguments: options.arguments, cursor, heartbeatMs: this.settings.heartbeatMs,
              ...(options.maxAgeMs === undefined ? {} : {maxAgeMs: options.maxAgeMs}),
            }, signal, this.settings.heartbeatMs, {
              active: async (next, truncated) => {
                if ((next !== null || catchUp) && truncated) await deliver({type: 'gap', cursor: next});
                await advance(next);
                currentStatus = 'active';
                ready.resolve();
              },
              event: async event => { await emit(event); await advance(event.cursor); progress(); },
              heartbeat: async next => { await advance(next); progress(); },
              sourceError: async error => {
                try { await waitForCallback(accept, {type: 'status', status: 'source-error', error}); }
                catch { /* Status delivery must not stop the source. */ }
              },
            });
          } catch (error) {
            signal.throwIfAborted();
            if (needsRediscovery(terminationReason(error))) {
              if (!rediscovered) {
                rediscovered = true;
                await rediscover();
                return;
              }
              rediscoveryPending = true;
              throw error;
            }
            const normalized = normalizeRequestError(error);
            if (healthy && retryable(normalized) && this.settings.maxRetries > 0) return;
            throw normalized;
          }
        }, {
          ...this.settings, signal, randomize: true, onRetry: () => status('retrying'),
          shouldRetry: error => retryable(error) || needsRediscovery(terminationReason(error)),
        });
        await status('retrying');
        // Floor + escalating backoff with injected jitter: a flapping stream
        // waits longer each lap instead of hammering reconnects, and a stream
        // that delivered resets the budget. The floor is the smaller pacing
        // setting so fast-test configs stay fast.
        if (progressed) failures = 0; else failures += 1;
        await delay(reconnectDelayMs(failures, Math.min(this.settings.pollFloorMs, this.settings.retryMs), random), {signal});
      }
    };
    const webhook = async () => {
      let rediscovered = false;
      while (!signal.aborted) {
        try {
          await subscribeWebhook(this.wire, this.settings.webhookReceiver!, {...this.settings, ...options}, signal, {
            validate: () => { this.contract(options); },
            cursor: () => cursor,
            active: async (next, truncated) => {
              if ((next !== null || catchUp) && truncated) await deliver({type: 'gap', cursor: next});
              await advance(next);
              // A successful refresh resumes delivery; its diagnostic status can describe prior suspension.
              currentStatus = 'active';
              ready.resolve();
            },
            event: async event => {
              await emit(event); await advance(event.cursor); rediscovered = false;
              currentStatus = 'active';
            },
            gap: async next => {
              await deliver({type: 'gap', cursor: next}); await advance(next);
              currentStatus = 'active';
            },
            deliveryStatus: async deliveryStatus => {
              try { await waitForCallback(accept, {type: 'status', status: 'webhook-delivery', deliveryStatus}); }
              catch { /* Status delivery must not stop the source. */ }
            },
            refreshCatalog: async () => { await this.refresh(); this.contract(options); },
            retrying: () => status('retrying'),
          });
        } catch (error) {
          signal.throwIfAborted();
          const reason = error instanceof EventsClientError && error.code === ErrorCode.SubscriptionTerminated
            ? error.cause : error;
          if (!needsRediscovery(reason) || rediscovered) throw error;
          rediscovered = true;
          await rediscover();
        }
      }
    };
    const run = async () => {
      try {
        if (options.mode === 'poll') await poll();
        else if (options.mode === 'push') await push();
        else await webhook();
      }
      catch (error) {
        if (!signal.aborted) {
          ready.reject(error);
          await status('stopped');
          throw error;
        }
      } finally {
        clearTimeout(catchUpTimer);
        currentStatus = 'stopped';
        ready.reject(new EventsClientError(ErrorCode.Stopped, 'Subscription stopped before becoming active'));
        this.watches.delete(key);
      }
    };
    const closed = Promise.resolve().then(run);
    void closed.catch(() => {});
    const watch: Watch = {
      options, ready: ready.promise, closed, get replayComplete() { return replayComplete; }, get cursor() { return cursor; }, get status() { return currentStatus; },
      stop: async () => {
        local.abort(new EventsClientError(ErrorCode.Stopped, 'Event subscription stopped'));
        await closed.catch(() => {});
      },
    };
    this.watches.set(key, watch);
    return watch;
  }
  async cleanupWebhook(options: Pick<WatchOptions, 'name' | 'arguments'>, identity: WebhookIdentity) {
    this.assertOpen();
    const receiver = this.settings.webhookReceiver;
    if (!receiver) throw new EventsClientError(ErrorCode.InvalidOptions, 'Webhook cleanup requires a webhookReceiver');
    const registration = receiver.register(() => {}, identity);
    try {
      const signal = AbortSignal.any([this.lifetime.signal, AbortSignal.timeout(this.settings.webhookUnsubscribeTimeoutMs)]);
      await this.request(EventMethod.Unsubscribe, {name: options.name, arguments: options.arguments, delivery: {url: registration.url}}, completeResult, signal);
    } finally { await registration.close(); }
  }
  async close() {
    this.lifetime.abort(new EventsClientError(ErrorCode.Closed, 'MCP Events client is closed'));
    await Promise.allSettled([...this.watches.values()].map(watch => watch.stop()));
    await this.catalog?.closed.catch(() => {});
    try { await this.wire.close(); }
    catch (error) { throw new EventsClientError(ErrorCode.ConnectionFailed, 'MCP Events connection could not close', {cause: error}); }
  }
}
