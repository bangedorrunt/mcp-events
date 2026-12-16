/**
 * TransportRunner: the client loop as an executor of fold commands.
 *
 * The ClientProtocolFold decides (dedupe, ordering, retry/backoff timing,
 * catch-up bounds, re-list, completion); the runner only reports what the
 * wire returned (pages, frames, errors with retryable, grants) and runs the
 * transport commands the interpreter routes to it (fetchPage, openStream,
 * relist, stop). Adapters never see the wire: they create the runner through
 * the client, attach it to the interpreter, and keep only the
 * deliverObservation / checkpointWrite / notifyStatus arms.
 *
 * Pacing delays (poll interval, catch-up backstop) live here because they
 * are loop mechanics, not fold decisions. Retry backoff lives in the fold.
 * The latest command wins: a new command aborts whatever is in flight.
 */

import delay from 'delay';
import {
  EventMethod,
  EventProtocolError,
  EventProtocolErrorCode,
  normalizeTimestampOffset,
  pollResult,
  subscribeResult,
  completeResult,
  type EventOccurrence,
} from '../protocol.js';
import {normalizeRequestError} from '../request-error.js';
import {EventsClientError, EventsClientErrorCode as ErrorCode} from '../errors.js';
import {retryable} from '../retry.js';
import {streamEvents} from '../stream.js';
import type {ClientMsg} from './client-protocol.js';
import type {EventsWire} from '../wire.js';
import type {WebhookReceiverPort, WebhookRegistration} from '../webhook.js';
import type {WebhookIdentity} from '../webhook-identities.js';

export type RunnerReport = (msg: ClientMsg) => void | Promise<void>;

export type RunnerSpec = {
  watchId: string;
  mode: 'poll' | 'push' | 'webhook';
  name: string;
  args: Record<string, unknown>;
  cursor: string | null;
  maxEvents: number;
  maxAgeMs?: number | undefined;
  ttlMs?: number | null | undefined;
  heartbeatMs: number;
  pollFloorMs: number;
  maxPollBytes: number;
  resumeMaxAgeMs: number;
  push: boolean;
  webhook?: {
    identity: WebhookIdentity;
    rotateSecretOnRefresh?: boolean | undefined;
    onSecretRotated?: ((identity: WebhookIdentity) => Promise<void> | void) | undefined;
  } | undefined;
  catchUp?: {
    untilMs: number;
    maxPages: number;
    maxMs?: number | undefined;
  } | undefined;
};

/** What adapters pass: tuning comes from the client's settings. */
export type RunnerPreset = Omit<RunnerSpec, 'heartbeatMs' | 'pollFloorMs' | 'maxPollBytes' | 'resumeMaxAgeMs' | 'push'>;

export type RunnerDeps = {
  /** Assembled by the client; adapters pass it through without touching it. */
  wire: EventsWire;
  receiver?: WebhookReceiverPort | undefined;
  refreshMs: number;
  unsubscribeTimeoutMs: number;
  refreshCatalog: () => Promise<void>;
  /** Re-resolved per call so post-refresh contracts apply. */
  validateEvent: (event: EventOccurrence) => void;
  onListChanged: (cb: () => void) => () => void;
  random?: (() => number) | undefined;
  now?: (() => number) | undefined;
};

type Closed = {replayComplete: boolean};

const isAbort = (error: unknown, signal: AbortSignal): boolean => {
  if (signal.aborted) return true;
  return error instanceof DOMException && error.name === 'AbortError';
};

/** Schema drift or a removed event: the catalog must be re-read. */
function needsRefetch(error: unknown): boolean {
  if (!(error instanceof EventProtocolError)) return false;
  if (error.code === EventProtocolErrorCode.NotFound) return true;
  const data = error.data;
  return error.code === EventProtocolErrorCode.Unsupported
    && typeof data === 'object' && data !== null && 'reason' in data && data.reason === 'schema_changed';
}

function normalize(error: unknown): unknown {
  return error instanceof EventProtocolError || error instanceof EventsClientError
    ? normalizeRequestError(error)
    : error;
}

function terminationCause(error: unknown): unknown {
  return error instanceof EventsClientError && error.code === ErrorCode.SubscriptionTerminated ? error.cause : error;
}

export class TransportRunner {
  private cursor: string | null;
  private replayComplete = false;
  private epoch = 0;
  private ended = false;
  private relisting = false;
  private readonly lifetime = new AbortController();
  private current: AbortController | null = null;
  private relistWaiters: Array<() => void> = [];
  private intake: {
    registration: WebhookRegistration;
    version: number;
    tail: Promise<void>;
    stopped: boolean;
  } | null = null;
  private granted = false;
  private readonly closedPromise: Promise<Closed>;
  private settleClosed!: (outcome: Closed) => void;
  private failClosed!: (error: unknown) => void;
  private maxMsTimer: ReturnType<typeof setTimeout> | undefined;
  private listChangedOff: (() => void) | undefined;

  constructor(
    private readonly spec: RunnerSpec,
    private readonly deps: RunnerDeps,
    private readonly report: RunnerReport,
  ) {
    this.cursor = spec.cursor;
    this.closedPromise = new Promise<Closed>((resolve, reject) => {
      this.settleClosed = resolve;
      this.failClosed = reject;
    });
    // A stuck close must not hang the adapter teardown.
    this.closedPromise.catch(() => {});
  }

  get closed(): Promise<Closed> {
    return this.closedPromise;
  }

  /** Latest transport cursor (mirrors what the fold checkpointed). */
  get position(): string | null {
    return this.cursor;
  }

  /** Display status mirroring the old Watch status. */
  get status(): 'starting' | 'active' | 'retrying' | 'stopped' {
    if (this.ended) return 'stopped';
    return this.phase;
  }

  private phase: 'starting' | 'active' | 'retrying' = 'starting';

  /**
   * Kick off the loop: poll requests its first page, push/webhook open their
   * stream. Awaits the kickoff dispatch so the fold model exists when this
   * returns (callers outside a dispatch can then wait for it to settle).
   */
  async start(): Promise<void> {
    this.listChangedOff = this.deps.onListChanged(() => {
      void this.emit({type: 'catalog.stale', reason: 'list-changed', nowMs: this.now()});
    });
    if (this.spec.mode === 'poll') await this.emit({type: 'poll.page-requested', cursor: this.cursor, nowMs: this.now()});
    else await this.emit({type: 'stream.requested', cursor: this.cursor, nowMs: this.now()});
    if (this.spec.catchUp?.maxMs !== undefined) {
      const maxMs = this.spec.catchUp.maxMs;
      this.maxMsTimer = setTimeout(() => {
        this.finish(this.replayComplete);
        this.abortInFlight(new EventsClientError(ErrorCode.Stopped, 'Catch-up time limit reached'));
      }, maxMs);
    }
  }

  /** Latest command wins: abort whatever is in flight and run this one. */
  async fetchPage(cursor: string | null): Promise<void> {
    if (this.ended) return;
    const signal = this.takeover();
    try {
      await this.pollOnce(cursor, signal);
    } catch (error) {
      if (isAbort(error, signal) || this.lifetime.signal.aborted || this.ended) return;
      const normalized = normalize(error);
      const retryableFailure = retryable(normalized);
      await this.emit({type: 'failed', error: this.message(error), retryable: retryableFailure, nowMs: this.now(), jitter01: this.jitter()});
      if (retryableFailure) this.phase = 'retrying';
      else this.finishFailed(error);
    }
  }

  async openStream(cursor: string | null): Promise<void> {
    if (this.ended) return;
    const epoch = ++this.epoch;
    const signal = this.takeover();
    try {
      if (this.spec.mode === 'webhook') await this.webhookLoop(cursor, signal, epoch);
      else await this.pushLoop(cursor, signal, epoch);
    } catch (error) {
      if (isAbort(error, signal) || this.lifetime.signal.aborted || this.ended) return;
      const normalized = normalize(error);
      const retryableFailure = retryable(normalized);
      await this.emit({type: 'failed', error: this.message(error), retryable: retryableFailure, nowMs: this.now(), jitter01: this.jitter()});
      if (retryableFailure) this.phase = 'retrying';
      else this.finishFailed(error);
    }
  }

  async relist(): Promise<void> {
    if (this.ended) return;
    try {
      await this.deps.refreshCatalog();
      await this.emit({type: 'catalog.fresh', nowMs: this.now()});
    } catch (error) {
      if (this.lifetime.signal.aborted || this.ended) return;
      await this.emit({type: 'failed', error: this.message(error), retryable: true, nowMs: this.now(), jitter01: this.jitter()});
    } finally {
      this.relisting = false;
      const waiters = this.relistWaiters;
      this.relistWaiters = [];
      for (const resolve of waiters) resolve();
    }
  }

  /** Fold-declared end of a bounded catch-up. */
  async stop(_reason: 'catchup-complete', replayComplete: boolean): Promise<void> {
    this.finish(replayComplete);
  }

  /** Adapter teardown: stop everything, resolve closed, best-effort cleanup. */
  private closing = false;
  async close(): Promise<void> {
    if (this.closing) return;
    this.closing = true;
    this.finish(this.replayComplete);
    await this.cleanupWebhook().catch(() => {});
  }

  // -- internals -----------------------------------------------------------

  private now(): number {
    return this.deps.now?.() ?? Date.now();
  }

  private jitter(): number {
    return this.deps.random?.() ?? Math.random();
  }

  private async emit(msg: ClientMsg): Promise<void> {
    await this.report(msg);
  }

  private message(error: unknown): string {
    return error instanceof Error ? error.message : String(error);
  }

  /** Abort the in-flight op; the next command takes over. */
  private takeover(): AbortSignal {
    this.current?.abort(new EventsClientError(ErrorCode.Stopped, 'Transport superseded'));
    const current = new AbortController();
    this.current = current;
    if (this.lifetime.signal.aborted) return this.lifetime.signal;
    return AbortSignal.any([this.lifetime.signal, current.signal]);
  }

  private abortInFlight(reason: unknown): void {
    this.current?.abort(reason);
  }

  private finish(replayComplete: boolean): void {
    if (this.ended) return;
    this.ended = true;
    this.replayComplete = replayComplete;
    if (this.maxMsTimer !== undefined) clearTimeout(this.maxMsTimer);
    this.listChangedOff?.();
    this.lifetime.abort(new EventsClientError(ErrorCode.Stopped, 'Transport runner stopped'));
    this.current?.abort(new EventsClientError(ErrorCode.Stopped, 'Transport runner stopped'));
    const waiters = this.relistWaiters;
    this.relistWaiters = [];
    for (const resolve of waiters) resolve();
    this.settleClosed({replayComplete});
  }

  private finishFailed(error: unknown): void {
    if (this.ended) return;
    this.ended = true;
    if (this.maxMsTimer !== undefined) clearTimeout(this.maxMsTimer);
    this.listChangedOff?.();
    this.lifetime.abort(error instanceof Error ? error : new Error(String(error)));
    this.failClosed(error);
  }

  /** Wait for an in-flight re-list, or return when none is running. */
  private awaitRelist(signal: AbortSignal): Promise<void> {
    if (!this.relisting) return Promise.resolve();
    return new Promise<void>((resolve, reject) => {
      const onAbort = (): void => {
        this.relisting = false;
        reject(signal.reason);
      };
      if (signal.aborted) {
        onAbort();
        return;
      }
      const done = (): void => {
        signal.removeEventListener('abort', onAbort);
        resolve();
      };
      signal.addEventListener('abort', onAbort, {once: true});
      this.relistWaiters.push(done);
    });
  }

  private effectiveMaxAgeMs(cursor: string | null): number | undefined {
    if (this.spec.maxAgeMs !== undefined) return this.spec.maxAgeMs;
    // Bounded resume: a saved cursor replays at most resumeMaxAgeMs back.
    if (cursor != null) return this.spec.resumeMaxAgeMs;
    return undefined;
  }

  private async pollOnce(cursor: string | null, signal: AbortSignal): Promise<void> {
    const maxAgeMs = this.effectiveMaxAgeMs(cursor);
    let result;
    for (let attempt = 0; ; attempt += 1) {
      try {
        result = await this.deps.wire.request(EventMethod.Poll, {
          name: this.spec.name,
          arguments: this.spec.args,
          cursor,
          maxEvents: this.spec.maxEvents,
          ...(maxAgeMs === undefined ? {} : {maxAgeMs}),
        }, pollResult, {signal});
        break;
      } catch (error) {
        signal.throwIfAborted();
        // One re-list then one retry; a second failure goes to the fold.
        if (attempt === 0 && needsRefetch(normalize(error))) {
          await this.staleAndRetry(signal);
          continue;
        }
        throw normalize(error);
      }
    }
    if (result.events.length > this.spec.maxEvents) {
      throw new EventsClientError(ErrorCode.InvalidResponse, 'Poll response exceeds the requested batch size');
    }
    if (Buffer.byteLength(JSON.stringify(result)) > this.spec.maxPollBytes) {
      throw new EventsClientError(ErrorCode.InvalidResponse, 'Poll response exceeds the byte budget');
    }
    const complete = !result.hasMore;
    let progressed = result.cursor !== cursor;
    // Anchor the stream position before reporting: cursorless events inherit
    // it below instead of fabricating an empty checkpoint that regresses.
    this.cursor = result.cursor ?? this.cursor;
    // Deliver-then-advance, like the old client loop: a truncated page opens
    // with its gap, events stream next, and one closing active advances the
    // cursor only after everything before it was delivered.
    if (result.truncated) {
      await this.emit({
        type: 'stream.active',
        next: result.cursor,
        truncated: true,
        nowMs: this.now(),
      });
      this.phase = 'active';
    }
    for (const event of result.events) {
      signal.throwIfAborted();
      if (await this.emitEvent(event, signal)) progressed = true;
    }
    await this.emit({
      type: 'stream.active',
      next: result.cursor,
      truncated: false,
      complete: this.spec.catchUp !== undefined ? complete : undefined,
      nowMs: this.now(),
    });
    this.phase = 'active';
    if (result.hasMore && !progressed && !signal.aborted && !this.ended) {
      await this.emit({type: 'failed', error: 'Poll backlog did not advance its cursor or deliver a new event', retryable: true, nowMs: this.now(), jitter01: this.jitter()});
      return;
    }
    if (this.spec.catchUp !== undefined || signal.aborted || this.ended) {
      // Bounded catch-up ends via transport.stop; live pacing below.
      return;
    }
    if (!result.hasMore) {
      const waitMs = Math.max(this.spec.pollFloorMs, result.nextPollMs);
      await delay(waitMs, {signal}).catch(() => {});
      if (signal.aborted || this.ended) return;
    }
    await this.emit({type: 'poll.page-requested', nowMs: this.now()});
  }

  /** Validate + report one occurrence; true when it delivered something new. */
  private async emitEvent(event: EventOccurrence, signal: AbortSignal): Promise<boolean> {
    signal.throwIfAborted();
    await this.validate(event, signal);
    // Cursorless events inherit the stream position so the fold's
    // deliver-then-checkpoint does not regress past the last page.
    const cursor = event.cursor ?? this.cursor ?? '';
    this.cursor = event.cursor ?? this.cursor;
    signal.throwIfAborted();
    await this.emit({
      type: 'stream.event',
      event: {
        eventId: event.eventId,
        cursor,
        watch: this.spec.watchId,
        kind: 'event',
        name: event.name,
        timestampMs: Date.parse(normalizeTimestampOffset(event.timestamp)),
        data: event.data,
      },
    });
    return true;
  }

  /**
   * Validate against the catalog, refreshing once on failure like the old
   * loop: a schema the server just rolled forward validates after the
   * re-list; a still-unknown event throws and fails the page or stream.
   */
  private async validate(event: EventOccurrence, signal: AbortSignal): Promise<void> {
    for (let attempt = 0; ; attempt += 1) {
      try {
        this.deps.validateEvent(event);
        return;
      } catch (error) {
        signal.throwIfAborted();
        if (!(error instanceof EventsClientError) || attempt > 0) throw error;
        await this.staleAndRetry(signal);
      }
    }
  }

  /** Report stale, wait for the re-list the fold commands, then continue. */
  private async staleAndRetry(signal: AbortSignal): Promise<void> {
    if (this.ended) return;
    this.relisting = true;
    await this.emit({type: 'catalog.stale', reason: 'not-found', nowMs: this.now()});
    await this.awaitRelist(signal);
  }

  private async pushLoop(cursor: string | null, signal: AbortSignal, epoch: number): Promise<void> {
    let rediscovered = false;
    let firstProgressAt: number | undefined;
    const progressedSince = (nowMs: number): boolean => {
      if (firstProgressAt === undefined) return false;
      return nowMs - firstProgressAt >= this.spec.heartbeatMs * 2;
    };
    const markProgress = (): void => {
      const nowMs = this.now();
      firstProgressAt ??= nowMs;
      if (progressedSince(nowMs)) rediscovered = false;
    };
    while (!signal.aborted && !this.ended && epoch === this.epoch) {
      let progressed = false;
      try {
        await streamEvents(this.deps.wire, {
          name: this.spec.name,
          arguments: this.spec.args,
          cursor: this.cursor ?? cursor,
          heartbeatMs: this.spec.heartbeatMs,
          ...(this.spec.maxAgeMs === undefined ? {} : {maxAgeMs: this.spec.maxAgeMs}),
          ...(this.spec.push ? {} : {push: false}),
        }, signal, this.spec.heartbeatMs, {
          active: async (next, truncated) => {
            this.cursor = next ?? this.cursor;
            await this.emit({type: 'stream.active', next, truncated, nowMs: this.now()});
            this.phase = 'active';
          },
          event: async event => {
            if (await this.emitEvent(event, signal)) {
              progressed = true;
              markProgress();
            }
          },
          heartbeat: async next => {
            this.cursor = next ?? this.cursor;
            progressed = true;
            markProgress();
            await this.emit({type: 'heartbeat', next, nowMs: this.now()});
          },
          sourceError: async error => {
            await this.emit({type: 'source.status', detail: {status: 'source-error', error}, nowMs: this.now()});
          },
        });
        throw new EventsClientError(ErrorCode.RequestFailed, 'Event stream ended');
      } catch (error) {
        signal.throwIfAborted();
        if (this.ended || epoch !== this.epoch) return;
        const normalized = normalize(error);
        if (needsRefetch(terminationCause(normalized))) {
          if (rediscovered) throw normalized;
          rediscovered = true;
          await this.staleAndRetry(signal);
          continue;
        }
        // A healthy stream that ends cleanly reopens without fold backoff.
        // A backlog overflow is different: the consumer is behind, so it takes
        // the fold's backoff before the next, smaller stream starts.
        const overflow = normalized instanceof EventsClientError && normalized.code === ErrorCode.LimitExceeded;
        if (progressed && retryable(normalized) && !overflow) continue;
        throw normalized;
      }
    }
  }

  private ensureIntake(signal: AbortSignal): WebhookRegistration {
    const existing = this.intake;
    if (existing && !existing.stopped) return existing.registration;
    const webhook = this.spec.webhook;
    if (!webhook) throw new EventsClientError(ErrorCode.InvalidOptions, 'Webhook watches require a webhook receiver');
    const version = (this.intake?.version ?? 0) + 1;
    const state = {
      registration: null as unknown as WebhookRegistration,
      version,
      tail: Promise.resolve(),
      stopped: false,
    };
    const accept = (body: {type?: string; cursor?: string | null} & Record<string, unknown>): Promise<void> => {
      if (state.version !== this.intake?.version || state.stopped) return Promise.resolve();
      const operation = async (): Promise<void> => {
        signal.throwIfAborted();
        if ('type' in body && body.type !== undefined) {
          const gapCursor = typeof body.cursor === 'string' ? body.cursor : null;
          this.cursor = gapCursor ?? this.cursor;
          await this.emit({
            type: 'stream.event',
            event: {eventId: `gap-${gapCursor ?? 'null'}`, cursor: gapCursor ?? '', watch: this.spec.watchId, kind: 'gap'},
          });
          return;
        }
        const event = body as unknown as EventOccurrence;
        await this.validate(event, signal);
        this.cursor = event.cursor ?? this.cursor;
        const cursor = event.cursor ?? this.cursor ?? '';
        await this.emit({
          type: 'stream.event',
          event: {
            eventId: event.eventId,
            cursor,
            watch: this.spec.watchId,
            kind: 'event',
            name: event.name,
            timestampMs: Date.parse(normalizeTimestampOffset(event.timestamp)),
            data: event.data,
          },
        });
      };
      state.tail = state.tail.then(operation, operation);
      return state.tail.catch(() => {});
    };
    const receiver = this.deps.receiver;
    if (!receiver) throw new EventsClientError(ErrorCode.InvalidOptions, 'Webhook watches require a webhook receiver');
    state.registration = receiver.register(accept as never, webhook.identity);
    this.intake = state;
    return state.registration;
  }

  private async webhookLoop(_cursor: string | null, signal: AbortSignal, epoch: number): Promise<void> {
    const webhook = this.spec.webhook;
    if (!webhook) throw new EventsClientError(ErrorCode.InvalidOptions, 'Webhook watches require a webhook receiver');
    const receiver = this.deps.receiver;
    if (!receiver) throw new EventsClientError(ErrorCode.InvalidOptions, 'Webhook watches require a webhook receiver');
    await receiver.start();
    signal.throwIfAborted();
    while (!signal.aborted && !this.ended && epoch === this.epoch) {
      const registration = this.ensureIntake(signal);
      if (this.granted && webhook.rotateSecretOnRefresh === true) registration.rotateSecret();
      let result;
      try {
        result = await this.deps.wire.request(EventMethod.Subscribe, {
          name: this.spec.name,
          arguments: this.spec.args,
          cursor: this.cursor,
          delivery: {mode: 'webhook', url: registration.url, secret: registration.secret},
          ...(this.spec.maxAgeMs === undefined ? {} : {maxAgeMs: this.spec.maxAgeMs}),
          ...(this.spec.ttlMs === undefined ? {} : {ttlMs: this.spec.ttlMs}),
        }, subscribeResult, {signal});
      } catch (error) {
        signal.throwIfAborted();
        if (this.ended || epoch !== this.epoch) return;
        const normalized = normalize(error);
        if (needsRefetch(terminationCause(normalized))) {
          await this.staleAndRetry(signal);
          continue;
        }
        throw normalized;
      }
      signal.throwIfAborted();
      if (result.refreshBefore === null && this.spec.ttlMs !== null && this.spec.ttlMs !== undefined) {
        throw new EventsClientError(ErrorCode.InvalidResponse, 'Server granted no expiry without an explicit request');
      }
      const nowMs = this.now();
      const remaining = result.refreshBefore === null
        ? Number.POSITIVE_INFINITY
        : Date.parse(normalizeTimestampOffset(result.refreshBefore)) - nowMs;
      const effective = remaining <= 0 ? Math.min(1000, this.deps.refreshMs) : remaining;
      try {
        registration.bind(result.id);
      } catch (error) {
        throw new EventsClientError(ErrorCode.InvalidResponse, 'Server changed the webhook subscription ID', {cause: error});
      }
      this.granted = true;
      if (webhook.onSecretRotated) await webhook.onSecretRotated({routeId: registration.routeId, secret: registration.secret});
      const refreshInMs = result.refreshBefore === null ? null : Math.min(effective * 0.75, this.deps.refreshMs);
      this.cursor = result.cursor ?? this.cursor;
      await this.emit({type: 'stream.active', next: result.cursor, truncated: result.truncated, nowMs: this.now()});
      await this.emit({type: 'grant.received', refreshInMs, nowMs: this.now()});
      // The grant lives until the fold's refresh timer reopens us; intake
      // deliveries keep flowing meanwhile. Wait for the next command.
      return;
    }
  }

  private async cleanupWebhook(): Promise<void> {
    const intake = this.intake;
    const webhook = this.spec.webhook;
    this.intake = null;
    if (!intake || !webhook) return;
    intake.stopped = true;
    try {
      await intake.registration.drain({tombstone: true});
    } catch {
      /* Best effort on teardown. */
    }
    try {
      const controller = new AbortController();
      const timeout = setTimeout(() => controller.abort(), this.deps.unsubscribeTimeoutMs);
      try {
        await this.deps.wire.request(EventMethod.Unsubscribe, {
          name: this.spec.name,
          arguments: this.spec.args,
          delivery: {url: intake.registration.url},
        }, completeResult, {signal: controller.signal});
      } finally {
        clearTimeout(timeout);
      }
    } catch {
      /* Best effort on teardown. */
    }
    try {
      await intake.registration.close({tombstone: true});
    } catch {
      /* Best effort on teardown. */
    }
  }
}
