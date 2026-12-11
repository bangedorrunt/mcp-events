/**
 * ClientProtocolFold: the client poll/push/webhook loop as a pure fold
 * (Phase B step 1).
 *
 * Purifies the deliver-then-advance loop written three times in core
 * `client.ts` (poll, catch-up/push, gap path) into one deterministic
 * transition function. Cursor, status (a sum), seen (bounded), gaps,
 * pages, and rediscovered become model data; deliver-then-advance is
 * stated once. `performance.now`-style clocks and `Math.random` never
 * enter: time arrives as `nowMs`, randomness as injected `jitter01`.
 *
 * Reconnect delay (floor + backoff + injected randomness) is fold math
 * over the `retrying` variant's count and the message's `jitter01`:
 * `retryAtMs = nowMs + min(cap, base * 2^failures) * jitter01`.
 *
 * The retry/refresh tick re-establishes live flow with the transport the
 * client was last using: polled pages (`pages > 0`) re-fetch, otherwise
 * the stream re-opens. The interpreter never decides; it only executes
 * the emitted arm and feeds timer fires back as `tick`.
 */

export type ClientStatus =
  | {state: 'starting'}
  | {state: 'active'; sinceMs: number; healthy: boolean}
  | {state: 'retrying'; retries: number; retryAtMs: number}
  | {state: 'stopped'}
  | {state: 'failed'; reason: string};

export type BoundedSet<T> = {
  ids: T[];
  max: number;
};

export type EventDescriptor = {
  eventId: string;
  cursor: string;
  watch: string;
  kind: 'event' | 'gap' | 'status';
  /** ms since epoch of the occurrence; catch-up until-bounds compare it. */
  timestampMs?: number | undefined;
  /** Event name and payload ride along for the deliver arm. */
  name?: string | undefined;
  data?: unknown;
};

export type ObservationDescriptor = {
  watch: string;
  kind: 'event' | 'gap' | 'status';
  eventId?: string;
  cursor?: string;
  /** Opaque status payload for kind 'status' (source errors, webhook delivery). */
  detail?: unknown;
  /** Event name, timestamp and payload for kind 'event'. */
  name?: string | undefined;
  timestampMs?: number | undefined;
  data?: unknown;
};

export type ClientModel = {
  cursor: string | null;
  status: ClientStatus;
  seenIds: BoundedSet<string>;
  pendingGaps: string[];
  pages: number;
  rediscovered: boolean;
  /** Webhook-only: grant refresh timing. Absent for poll/push transports. */
  webhook: {grantRefreshAtMs: number} | undefined;
  /** Catch-up bounds: while set, late events filter and completion stops the loop. */
  catchUp: {untilMs: number; maxPages: number} | undefined;
  /** Whether the bounded catch-up drained cleanly (no gaps, cursor set). */
  replayComplete: boolean;
  /** A catalog re-list is already running; further stale reports wait. */
  relisting: boolean;
};

export type ClientMsg =
  | {type: 'poll.page-requested'; nowMs: number; cursor?: string | null | undefined}
  | {type: 'stream.requested'; nowMs: number; cursor?: string | null | undefined}
  | {type: 'stream.active'; next: string | null; truncated: boolean; complete?: boolean | undefined; nowMs: number}
  | {type: 'stream.event'; event: EventDescriptor}
  | {type: 'heartbeat'; next: string | null; nowMs: number}
  | {type: 'grant.received'; refreshInMs: number | null; nowMs: number}
  | {type: 'failed'; error: string; retryable: boolean; nowMs: number; jitter01: number}
  | {type: 'catalog.stale'; reason: 'list-changed' | 'not-found'; nowMs: number}
  | {type: 'catalog.fresh'; nowMs: number}
  | {type: 'source.status'; detail: unknown; nowMs: number}
  | {type: 'catchup.started'; untilMs: number; maxPages: number; nowMs: number}
  | {type: 'tick'; nowMs: number};

export type ClientCmd =
  | {type: 'transport.fetchPage'; cursor: string | null}
  | {type: 'transport.openStream'; cursor: string | null}
  | {type: 'transport.relist'}
  | {type: 'transport.stop'; reason: 'catchup-complete'; replayComplete: boolean}
  | {type: 'deliver.observation'; observation: ObservationDescriptor}
  | {type: 'checkpoint.write'; cursor: string | null}
  | {type: 'timer.schedule'; tag: 'retry' | 'refresh'; ms: number}
  | {type: 'notify.status'; status: ClientModel['status']};

/**
 * The interpreter routes a watch's transport commands here when a runner is
 * attached (adapters attach the runner their client.start arm creates).
 * Without an attached runner the interpreter falls back to the HostArms
 * transport callbacks.
 */
export type TransportEndpoint = {
  fetchPage(cursor: string | null): void | Promise<void>;
  openStream(cursor: string | null): void | Promise<void>;
  relist(): void | Promise<void>;
  stop(reason: 'catchup-complete', replayComplete: boolean): void | Promise<void>;
};

/** Reconnect backoff unit (grounded on the 1s poll floor). */
export const CLIENT_RETRY_BASE_MS = 1000;
/** Reconnect backoff ceiling for the exponential term (mirrors the 30s cap). */
export const CLIENT_RETRY_CAP_MS = 30_000;
/** Bounded seen-set size (mirrors the core 4096 max-seen default). */
export const CLIENT_SEEN_MAX = 4096;

export function initialClient(options?: {maxSeen?: number}): ClientModel {
  const max = options?.maxSeen ?? CLIENT_SEEN_MAX;
  return {
    cursor: null,
    status: {state: 'starting'},
    seenIds: {ids: [], max: Math.max(1, Math.floor(max))},
    pendingGaps: [],
    pages: 0,
    rediscovered: false,
    webhook: undefined,
    catchUp: undefined,
    replayComplete: false,
    relisting: false,
  };
}

export function boundedHas(set: BoundedSet<string>, id: string): boolean {
  return set.ids.includes(id);
}

export function boundedAdd(set: BoundedSet<string>, id: string): BoundedSet<string> {
  if (set.ids.includes(id)) return set;
  const ids = [...set.ids, id];
  while (ids.length > set.max) ids.shift();
  return {ids, max: set.max};
}

function sameStatus(a: ClientStatus, b: ClientStatus): boolean {
  return JSON.stringify(a) === JSON.stringify(b);
}

function withStatus(model: ClientModel, status: ClientStatus, cmds: ClientCmd[]): {model: ClientModel; cmds: ClientCmd[]} {
  if (sameStatus(model.status, status)) return {model, cmds};
  return {
    model: {...model, status},
    cmds: [...cmds, {type: 'notify.status', status}],
  };
}

function retryAtMs(nowMs: number, failures: number, jitter01: number): number {
  const backoff = Math.min(CLIENT_RETRY_CAP_MS, CLIENT_RETRY_BASE_MS * 2 ** Math.max(0, failures));
  return nowMs + backoff * Math.max(0, Math.min(1, jitter01));
}

/** A live client loop state: the fold still drives reconnects and refreshes. */
function isLiveClient(model: ClientModel): boolean {
  return model.status.state === 'starting'
    || model.status.state === 'active'
    || model.status.state === 'retrying';
}

/**
 * End a bounded catch-up: the loop stops, the runner reports closed, and the
 * replay verdict (clean drain or gappy) rides along for the watch fold.
 */
function completeCatchUp(
  model: ClientModel,
  next: ClientModel,
  cmds: ClientCmd[],
): {model: ClientModel; cmds: ClientCmd[]} {
  const replayComplete = next.cursor !== null && next.pendingGaps.length === 0;
  const done: ClientModel = {...next, catchUp: undefined, replayComplete};
  return {
    model: done,
    cmds: [...cmds, {type: 'transport.stop', reason: 'catchup-complete', replayComplete}],
  };
}

export function protocolFold(
  model: ClientModel,
  msg: ClientMsg,
): {model: ClientModel; cmds: ClientCmd[]} {
  switch (msg.type) {
    case 'poll.page-requested': {
      if (model.catchUp !== undefined && model.pages >= model.catchUp.maxPages) {
        return completeCatchUp(model, model, []);
      }
      // The kickoff carries the persisted cursor; the runner reports from it
      // while the fold has not advanced past it yet.
      const synced = msg.cursor !== undefined && msg.cursor !== model.cursor
        ? {...model, cursor: msg.cursor}
        : model;
      const next: ClientModel = {...synced, pages: synced.pages + 1};
      return {model: next, cmds: [{type: 'transport.fetchPage', cursor: next.cursor}]};
    }
    case 'stream.requested': {
      if (!isLiveClient(model)) return {model, cmds: []};
      const synced = msg.cursor !== undefined && msg.cursor !== model.cursor
        ? {...model, cursor: msg.cursor}
        : model;
      return {model: synced, cmds: [{type: 'transport.openStream', cursor: synced.cursor}]};
    }
    case 'stream.active': {
      const before = model.cursor;
      const cursor = msg.next ?? before;
      const advanced = msg.next !== null && msg.next !== before;
      let next: ClientModel = {...model, cursor, rediscovered: msg.next === null};
      let cmds: ClientCmd[] = [];
      if (msg.truncated && msg.next !== null && before !== null) {
        next = {...next, pendingGaps: [...next.pendingGaps, `${before}..${msg.next}`]};
        cmds.push({type: 'deliver.observation', observation: {watch: '', kind: 'gap', cursor: msg.next}});
      }
      if (!msg.truncated && msg.next !== null && model.catchUp === undefined) next = {...next, pendingGaps: []};
      if (advanced) cmds.push({type: 'checkpoint.write', cursor: msg.next});
      if (model.catchUp !== undefined && msg.complete === true) {
        return completeCatchUp(model, next, cmds);
      }
      if (model.status.state !== 'active') {
        return withStatus(next, {state: 'active', sinceMs: msg.nowMs, healthy: true}, cmds);
      }
      if (!model.status.healthy) {
        return withStatus(next, {...model.status, healthy: true}, cmds);
      }
      return {model: next, cmds};
    }
    case 'stream.event': {
      const {event} = msg;
      const cmds: ClientCmd[] = [];
      let next = model;
      const late = event.kind === 'event'
        && model.catchUp !== undefined
        && event.timestampMs !== undefined
        && event.timestampMs > model.catchUp.untilMs;
      if (late) {
        next = {...next, seenIds: boundedAdd(next.seenIds, event.eventId)};
      } else if (event.kind === 'event' && !boundedHas(model.seenIds, event.eventId)) {
        cmds.push({
          type: 'deliver.observation',
          observation: {watch: event.watch, kind: 'event', eventId: event.eventId, cursor: event.cursor, name: event.name, timestampMs: event.timestampMs, data: event.data},
        });
        next = {...next, seenIds: boundedAdd(next.seenIds, event.eventId)};
      } else if (event.kind === 'gap') {
        cmds.push({type: 'deliver.observation', observation: {watch: event.watch, kind: 'gap', cursor: event.cursor}});
        next = {...next, pendingGaps: [...next.pendingGaps, event.cursor]};
      }
      if (event.cursor !== next.cursor) {
        next = {...next, cursor: event.cursor};
        cmds.push({type: 'checkpoint.write', cursor: event.cursor});
      }
      if (event.kind === 'event' || event.kind === 'gap') next = {...next, rediscovered: false};
      if (next.status.state === 'active' && !next.status.healthy) {
        return withStatus(next, {...next.status, healthy: true}, cmds);
      }
      return {model: next, cmds};
    }
    case 'heartbeat': {
      if (model.status.state !== 'starting' && model.status.state !== 'active') {
        return {model, cmds: []};
      }
      let next = model;
      const cmds: ClientCmd[] = [];
      if (msg.next !== next.cursor) {
        next = {...next, cursor: msg.next};
        cmds.push({type: 'checkpoint.write', cursor: msg.next});
      }
      if (next.status.state === 'starting') {
        return withStatus(next, {state: 'active', sinceMs: msg.nowMs, healthy: true}, cmds);
      }
      return {model: next, cmds};
    }
    case 'grant.received': {
      if (msg.refreshInMs === null) {
        if (model.webhook === undefined) return {model, cmds: []};
        return {model: {...model, webhook: undefined}, cmds: []};
      }
      const next: ClientModel = {...model, webhook: {grantRefreshAtMs: msg.nowMs + msg.refreshInMs}};
      return {model: next, cmds: [{type: 'timer.schedule', tag: 'refresh', ms: msg.refreshInMs}]};
    }
    case 'failed': {
      if (model.status.state === 'stopped' || model.status.state === 'failed') {
        return {model, cmds: []};
      }
      const failures = model.status.state === 'retrying' ? model.status.retries + 1 : 1;
      if (!msg.retryable) {
        return withStatus(model, {state: 'failed', reason: msg.error}, []);
      }
      const retryAt = retryAtMs(msg.nowMs, failures, msg.jitter01);
      const next: ClientModel = {...model, status: {state: 'retrying', retries: failures, retryAtMs: retryAt}};
      return withStatus(model, next.status, [{type: 'timer.schedule', tag: 'retry', ms: retryAt - msg.nowMs}]);
    }
    case 'catchup.started': {
      if (!isLiveClient(model)) return {model, cmds: []};
      const next: ClientModel = {
        ...model,
        catchUp: {untilMs: msg.untilMs, maxPages: msg.maxPages},
        pages: 0,
        replayComplete: false,
      };
      return {model: next, cmds: []};
    }
    case 'catalog.stale': {
      if (!isLiveClient(model) || model.relisting) return {model, cmds: []};
      return {model: {...model, relisting: true}, cmds: [{type: 'transport.relist'}]};
    }
    case 'catalog.fresh': {
      if (!model.relisting) return {model, cmds: []};
      return {model: {...model, relisting: false}, cmds: []};
    }
    case 'source.status': {
      if (!isLiveClient(model)) return {model, cmds: []};
      return {
        model,
        cmds: [{type: 'deliver.observation', observation: {watch: '', kind: 'status', detail: msg.detail}}],
      };
    }
    case 'tick': {
      if (model.status.state === 'stopped' || model.status.state === 'failed') {
        return {model, cmds: []};
      }
      const grantDue = model.webhook !== undefined && msg.nowMs >= model.webhook.grantRefreshAtMs;
      const retryDue = model.status.state === 'retrying' && msg.nowMs >= model.status.retryAtMs;
      if (!grantDue && !retryDue) {
        const rearms: ClientCmd[] = [];
        if (model.status.state === 'retrying') {
          rearms.push({type: 'timer.schedule', tag: 'retry', ms: model.status.retryAtMs - msg.nowMs});
        }
        if (model.webhook !== undefined && msg.nowMs < model.webhook.grantRefreshAtMs) {
          rearms.push({type: 'timer.schedule', tag: 'refresh', ms: model.webhook.grantRefreshAtMs - msg.nowMs});
        }
        return {model, cmds: rearms};
      }
      const reopen: ClientCmd = model.pages > 0
        ? {type: 'transport.fetchPage', cursor: model.cursor}
        : {type: 'transport.openStream', cursor: model.cursor};
      if (retryDue) {
        return withStatus(model, {state: 'starting'}, [reopen]);
      }
      if (model.status.state === 'active' && model.status.healthy) {
        return withStatus(model, {...model.status, healthy: false}, [reopen]);
      }
      return {model, cmds: [reopen]};
    }
  }
}
