/*
 * Ported from pi-mcp-events (https://github.com/sanity-io/pi-mcp-events)
 * Copyright (c) 2026 Sanity AS
 * SPDX-License-Identifier: MIT
 */
import {InvalidHeaderAnnotation} from './argument-headers.js';
import {addAbortListener} from 'node:events';
import {ProtocolError, type StandardSchemaV1} from '@modelcontextprotocol/client';
import {z} from 'zod';
import {
  catalogResult, completeResult, EventMethod, EventProtocolError,
  type EventDescriptor, type EventOccurrence, type WebhookDeliveryStatus,
} from './protocol.js';
import {ConsumerError, EventsClientError, EventsClientErrorCode as ErrorCode, limitExceeded} from './errors.js';
export {ConsumerError};

import {clientSettingsSchema} from './options.js';
import type {WebhookIdentity} from './webhook-identities.js';
import type {WebhookReceiverPort} from './webhook.js';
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
  push?: boolean;
  randomSource?: () => number;
};
const clientSchema = clientSettingsSchema.extend({webhookReceiver: z.custom<WebhookReceiverPort>(value => typeof value === 'object' && value !== null && typeof (value as any).start === 'function' && typeof (value as any).register === 'function' && typeof (value as any).close === 'function').optional()});
type CatalogEntry = EventContract | {descriptor: EventDescriptor; error: EventsClientError; excluded?: boolean};

export class EventsClient {
  private readonly wire: EventsWire;
  private readonly settings: z.output<typeof clientSchema>;
  private readonly lifetime = new AbortController();
  private readonly catalogListeners = new Set<() => void>();
  private catalogEntries = new Map<string, CatalogEntry>();
  private refreshing: Promise<EventDescriptor[]> | undefined = undefined;
  private catalog?: Readonly<{ready: Promise<void>; closed: Promise<void>}>;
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
      const normalized = normalizeRequestError(error);
      if (normalized instanceof EventsClientError && normalized.code === ErrorCode.ConnectionFailed) throw normalized;
      throw new EventsClientError(ErrorCode.ConnectionFailed, 'MCP Events connection failed', {cause: error, retryable: true});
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
    catch (error) { signal.throwIfAborted(); throw normalizeRequestError(error, method); }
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
    // Fail fast on unknown events, bad arguments and unsupported modes,
    // before the first page or stream opens.
    this.contract(options);
    return new TransportRunner({
      ...preset,
      heartbeatMs: this.settings.heartbeatMs,
      pollFloorMs: this.settings.pollFloorMs,
      maxPollBytes: this.settings.maxPollBytes,
      resumeMaxAgeMs: this.settings.resumeMaxAgeMs,
      push: this.settings.push,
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
    await this.catalog?.closed.catch(() => {});
    try { await this.wire.close(); }
    catch (error) { throw new EventsClientError(ErrorCode.ConnectionFailed, 'MCP Events connection could not close', {cause: error}); }
  }
}
