/**
 * DeliveryFold: the delivery lifecycle as a pure fold (Phase B step 1).
 *
 * Purifies the four adapter delivery paths (agy `host/delivery.ts`,
 * pi `conversation.ts`, claude `delivery.ts`, opencode `state.ts`) into
 * model + messages + commands. The interpreter executes the store/timer
 * arms and feeds outcomes back as messages; the fold never touches I/O,
 * clocks, or randomness — time and randomness arrive only in messages.
 *
 * Conventions mirrored from the adapters:
 * - Status items drop immediately (acknowledged straight away, never served).
 * - Byte trim keeps leftovers held; at least one item is always served.
 * - Held/offered items serve only while their backing claim is presumed
 *   live. The fold probes with fenced `store.renew` before responding; an
 *   interpreter-reported `claim.probeFailed` drops the claim's items
 *   everywhere and never re-serves them.
 * - Ack fans out per claim subset; release returns items to held and
 *   releases the claim for immediate re-claim.
 * - A batch whose claim died is dropped; the host is told by `notify.text`
 *   because its ack will never arrive.
 * - Renewal timer arms while anything is outstanding (held counts as
 *   outstanding: its claims need the serve-time probe window to stay valid)
 *   and disarms when quiet. The interpreter owns the cadence policy
 *   (min(ceiling/3, 30s)); the fold's ms is the standard 60s-ceiling
 *   cadence (see DELIVERY_RENEW_MS).
 * - Batch ids are deterministic in (serving claim, item keys) via FNV-1a:
 *   same message log, same ids. The claim id carries the interpreter's
 *   delivery scope, so scope determinism flows from stable claim ids.
 */

import type {PendingItemV1} from '../state/types.js';

/** Claim identity, scoped by the interpreter that mints it. */
export type ClaimId = string & {readonly brand: unique symbol};
export type ItemId = string & {readonly brand: unique symbol};

export type ItemDescriptor = {
  id: ItemId;
  watch: string;
  kind: 'event' | 'gap' | 'status';
  byteLength: number;
};

export type HeldItem = {item: ItemDescriptor; claimId: ClaimId};
export type BatchView = {
  batchId: string;
  itemIds: ItemId[];
  claims: ReadonlyArray<{claimId: ClaimId; itemIds: ReadonlyArray<ItemId>}>;
};

/** Persistence is a fold decision, not interpreter policy: `store.failed`
 * moves `durable` → `degraded` and the interpreter executes (fresh seat
 * store, reseed, retry) but never decides — no swaps, no silent retries
 * on its own. Success reports `store.ready` and the fold returns to
 * `durable`. */
export type Persistence =
  | {kind: 'durable'}
  | {kind: 'degraded'; warning: {code: string; operation: string; message: string}};

export type StoreOp = 'claim' | 'renew' | 'ack' | 'dropStatus' | 'reseed';

/** A serve awaiting probe confirmations. The fold emits renews on demand,
 * then responds only after every backing claim confirms live — a respond is
 * never emitted in the same command list as a store arm it depends on. */
export type PendingServe = {
  kind: 'offer' | 'drain';
  maxEvents: number;
  maxBytes: number;
  awaiting: ClaimId[];
  confirmed: ClaimId[];
  /** Re-serve of a memoized offer: respond as-is on completion, no rebuild. */
  memo: BatchView | null;
};

/** One record whose parts are each exact: at most one offered batch (the
/** One record whose parts are each exact: at most one offered batch (the
 * relay protocol offers one at a time), any number handed off, both parts
 * coexisting as they do today. No boolean soup, no impossible states. */
export type DeliveryModel =
  | {
      kind: 'open';
      held: HeldItem[];
      parkedWaiters: number;
      offer: {kind: 'none'} | {kind: 'offered'; batch: BatchView};
      handedOff: BatchView[];
      persistence: Persistence;
      /** Most recent unanswered store.claim; re-emitted on the store-retry
       * tick while degraded. Cleared by any items.stored. */
      pending: {owner: string; max: number; ceilingMs: number; watchKey?: string} | null;
      /** Serve awaiting probe confirmations; superseded by the next demand. */
      pendingServe: PendingServe | null;
      /** Demand waiting on a fresh claim round trip. Set when a drain or
       * offer finds nothing held; answered exactly once when the claim
       * resolves (batch, or empty if it returns nothing or fails), then
       * cleared. Superseded by the next demand. */
      pendingDemand: {kind: 'offer' | 'drain'; maxEvents: number; maxBytes: number} | null;
      /** Fold-owned wait deadlines per loop kind, as absolute ms: set by
       * deadline.request (nowMs + waitMs), cleared when the timer elapses.
       * The host never computes remaining; it only stamps the request. */
      deadlines: Partial<Record<CoalesceTag, number>>;
    }
  | {kind: 'closed'};

export type DeliveryMsg =
  | {type: 'items.stored'; items: ItemDescriptor[]; claimId: ClaimId | null}
  | {type: 'drain.requested'; maxEvents: number; maxBytes: number; watchKey?: string}
  | {type: 'offer.requested'}
  | {type: 'batch.acked'; batchId: string}
  | {type: 'batch.released'; batchId: string}
  | {type: 'claim.probeFailed'; claimId: ClaimId}
  | {type: 'claim.renewed'; claimId: ClaimId}
  | {type: 'store.failed'; error: string; readableQueue: PendingItemV1[]; op: StoreOp}
  | {type: 'store.ready'}
  | {type: 'timer.elapsed'; tag: 'renew' | 'store-retry' | CoalesceTag}
  | {type: 'waiter.parked'} | {type: 'waiter.unparked'}
  | {type: 'coalesce.request'; tag: CoalesceTag; ms: number}
  | {type: 'deadline.request'; tag: CoalesceTag; nowMs: number; waitMs: number}
  | {type: 'closed'};

/**
 * Coalesce-wait ownership. The relay long-poll and parked wait_events
 * waiters share one delivery fold but arm independent timers: a shared tag
 * would let one loop's re-arm shift the other's deadline (and a cancel
 * would break it outright). Per-kind tags keep every deadline exact while
 * the fold stays stateless about the waits themselves.
 */
export type CoalesceTag = 'wait' | 'relay';

export type DeliveryCmd =
  | {type: 'store.claim'; owner: string; max: number; ceilingMs: number; watchKey?: string}
  | {type: 'store.ack'; claimId: ClaimId; itemIds: ItemId[]}
  | {type: 'store.release'; claimId: ClaimId}
  | {type: 'store.renew'; claimId: ClaimId}
  | {type: 'store.dropStatus'; claimId: ClaimId; itemIds: ItemId[]}
  | {type: 'store.reseed'; items: PendingItemV1[] }
  | {type: 'timer.schedule'; tag: 'renew' | 'store-retry' | CoalesceTag; ms: number}
  | {type: 'timer.cancel'; tag: 'renew' | 'store-retry' | CoalesceTag}
  | {type: 'notify.text'; text: string}
  | {type: 'notify.coalesced'; tag: CoalesceTag}
  | {type: 'notify.deadlineElapsed'; tag: CoalesceTag}
  | {type: 'respond.batch'; batch: BatchView}
  | {type: 'respond.empty'; reason: string};

export function initialDelivery(): DeliveryModel {
  return {kind: 'open', held: [], parkedWaiters: 0, offer: {kind: 'none'}, handedOff: [], persistence: {kind: 'durable'}, pending: null, pendingServe: null, pendingDemand: null, deadlines: {}};
}

/** Serve cap for offer.requested (mirrors agy MAX_BATCH_ITEMS). */
export const OFFER_MAX_ITEMS = 100;
/** Byte budget for one served batch (mirrors agy MAX_BATCH_BYTES). */
export const OFFER_MAX_BYTES = 256 * 1024;
/** Renewal cadence hint: min(60s ceiling / 3, 30s cap). The interpreter owns
 * the live policy (min(ceiling/3, 30s)); this is the standard-case value. */
export const DELIVERY_RENEW_MS = 20_000;
/** Store-retry cadence while degraded: re-emit the pending claim until the
 * interpreter reports store.ready. */
export const DELIVERY_STORE_RETRY_MS = 5_000;
/** Claim ceiling requested on demand claims (mirrors the agy default). */
export const DELIVERY_CLAIM_CEILING_MS = 60_000;

/** FNV-1a 32-bit: deterministic, dependency-free batch ids. */
function fnv1a(text: string): string {
  let hash = 0x811c9dc5;
  for (let i = 0; i < text.length; i++) {
    hash ^= text.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0).toString(16).padStart(8, '0');
}

function batchIdFor(owner: string, items: HeldItem[]): string {
  const keyText = [owner, ...items.map(item => item.item.id as string).sort()].join('\0');
  return `b:${fnv1a(keyText)}`;
}

function groupByClaim(items: HeldItem[]): Array<{claimId: ClaimId; itemIds: ItemId[]}> {
  const order: ClaimId[] = [];
  const lists = new Map<string, ItemId[]>();
  for (const item of items) {
    const key = item.claimId as string;
    const list = lists.get(key);
    if (list) list.push(item.item.id);
    else {
      lists.set(key, [item.item.id]);
      order.push(item.claimId);
    }
  }
  return order.map(claimId => ({claimId, itemIds: lists.get(claimId as string)!}));
}

function distinctClaims(items: ReadonlyArray<{claimId: ClaimId}>): ClaimId[] {
  const seen = new Set<string>();
  const out: ClaimId[] = [];
  for (const item of items) {
    const key = item.claimId as string;
    if (!seen.has(key)) {
      seen.add(key);
      out.push(item.claimId);
    }
  }
  return out;
}

function outstanding(model: Extract<DeliveryModel, {kind: 'open'}>): boolean {
  return model.held.length > 0 || model.offer.kind !== 'none' || model.handedOff.length > 0;
}

export type DeliveryFold = (model: DeliveryModel, msg: DeliveryMsg) => {
  model: DeliveryModel;
  cmds: DeliveryCmd[];
};

/**
 * Create the delivery fold bound to an owner scope. The owner travels in
 * `store.claim` but appears in no message, so it is fold construction
 * config (like interpreter services) rather than message data. The returned
 * function has exactly the declared DeliveryFold signature.
 */
export function createDeliveryFold(options: {owner: string; claimCeilingMs?: number}): DeliveryFold {
  const {owner} = options;
  const ceilingMs = Math.max(1, Math.floor(options.claimCeilingMs ?? DELIVERY_CLAIM_CEILING_MS));
  // Renewal cadence tracks the claim ceiling: min(ceiling/3, 30s), at least
  // one scheduling tick. Mirrors the agy renewal interval formula.
  const renewEveryMs = Math.max(10, Math.min(Math.floor(ceilingMs / 3), 30_000));

  function renewalFlip(before: boolean, after: boolean): DeliveryCmd[] {
    if (!before && after) return [{type: 'timer.schedule', tag: 'renew', ms: renewEveryMs}];
    if (before && !after) return [{type: 'timer.cancel', tag: 'renew'}];
    return [];
  }

  function takeFrom(items: HeldItem[], maxEvents: number, maxBytes: number): {
    taken: HeldItem[];
    leftovers: HeldItem[];
  } {
    const take = Math.max(0, Math.floor(maxEvents));
    const taken: HeldItem[] = [];
    let bytes = 0;
    for (const held of items) {
      if (taken.length >= take) break;
      bytes += held.item.byteLength;
      if (taken.length > 0 && bytes > Math.max(0, maxBytes)) break;
      taken.push(held);
    }
    return {taken, leftovers: items.slice(taken.length)};
  }

  function serve(model: Extract<DeliveryModel, {kind: 'open'}>, maxEvents: number, maxBytes: number): {
    taken: HeldItem[];
    leftovers: HeldItem[];
  } {
    return takeFrom(model.held, maxEvents, maxBytes);
  }

  /**
   * Finish a pending serve whose probes all confirmed. Rebuilds the batch
   * from currently-held items with confirmed claims, or re-responds the
   * memoized batch for an offer re-serve.
   */
  function completeServe(
    model: Extract<DeliveryModel, {kind: 'open'}>,
    serveState: NonNullable<Extract<DeliveryModel, {kind: 'open'}>['pendingServe']>,
    wasOutstanding: boolean,
  ): {model: Extract<DeliveryModel, {kind: 'open'}>; cmds: DeliveryCmd[]} {
    if (serveState.memo !== null) {
      const next: DeliveryModel = {...model, pendingServe: null};
      return {
        model: next,
        cmds: [{type: 'respond.batch', batch: serveState.memo}, ...renewalFlip(wasOutstanding, outstanding(next))],
      };
    }
    const confirmed = new Set(serveState.confirmed.map(String));
    const servable = model.held.filter(item => confirmed.has(item.claimId as string));
    const {taken, leftovers} = takeFrom(servable, serveState.maxEvents, serveState.maxBytes);
    const takenIds = new Set(taken.map(item => item.item.id as string));
    const held = model.held.filter(item => !takenIds.has(item.item.id as string));
    if (taken.length === 0) {
      const next: DeliveryModel = {...model, held, pendingServe: null};
      return {
        model: next,
        cmds: [{type: 'respond.empty', reason: 'empty'}, ...renewalFlip(wasOutstanding, outstanding(next))],
      };
    }
    const batch = batchOf(taken);
    if (serveState.kind === 'offer') {
      const next: DeliveryModel = {...model, held, offer: {kind: 'offered', batch}, pendingServe: null};
      return {
        model: next,
        cmds: [{type: 'respond.batch', batch}, ...renewalFlip(wasOutstanding, outstanding(next))],
      };
    }
    const next: DeliveryModel = {...model, held, handedOff: [...model.handedOff, batch], pendingServe: null};
    return {
      model: next,
      cmds: [{type: 'respond.batch', batch}, ...renewalFlip(wasOutstanding, outstanding(next))],
    };
  }

  function batchOf(taken: HeldItem[]): BatchView {
    return {
      batchId: batchIdFor(owner, taken),
      itemIds: taken.map(item => item.item.id),
      claims: groupByClaim(taken),
    };
  }

  return (model, msg) => {
    if (model.kind === 'closed') return {model, cmds: []};
    const wasOutstanding = outstanding(model);

    switch (msg.type) {
      case 'closed': {
        const cmds: DeliveryCmd[] = [];
        if (wasOutstanding) cmds.push({type: 'timer.cancel', tag: 'renew'});
        if (model.persistence.kind === 'degraded') cmds.push({type: 'timer.cancel', tag: 'store-retry'});
        const closed: DeliveryModel = {kind: 'closed'};
        return {model: closed, cmds};
      }
      case 'items.stored': {
        // A null claim id means the claim round trip found nothing claimable.
        // Answer an open demand with empty; otherwise just clear the pending
        // claim. (The interpreter only sends null with an empty item list.)
        if (msg.claimId === null) {
          const clearedNc: DeliveryModel = {...model, pending: null};
          const demandNc = model.pendingDemand;
          if (demandNc === null) {
            return {model: clearedNc, cmds: [...renewalFlip(wasOutstanding, outstanding(clearedNc))]};
          }
          const answeredNc: DeliveryModel = {...clearedNc, pendingDemand: null};
          return {
            model: answeredNc,
            cmds: [{type: 'respond.empty', reason: 'empty'}, ...renewalFlip(wasOutstanding, outstanding(answeredNc))],
          };
        }
        const statusIds = msg.items.filter(item => item.kind === 'status').map(item => item.id);
        const rest = msg.items.filter(item => item.kind !== 'status');
        const claimId: ClaimId = msg.claimId;
        const fresh: HeldItem[] = rest.map(item => ({item, claimId}));
        const held = [...model.held, ...fresh];
        const next: DeliveryModel = {...model, held, pending: null};
        const cmds: DeliveryCmd[] = [];
        if (statusIds.length > 0) cmds.push({type: 'store.dropStatus', claimId, itemIds: statusIds});
        const demand = model.pendingDemand;
        if (demand === null) {
          return {model: next, cmds: [...cmds, ...renewalFlip(wasOutstanding, outstanding(next))]};
        }
        // The demand that triggered this claim is still open: serve the fresh
        // arrivals straight away (a fresh claim is proof of liveness, no
        // re-probe). Leftovers join the previously held items.
        const {taken, leftovers} = takeFrom(fresh, demand.maxEvents, demand.maxBytes);
        const settled: DeliveryModel = {...next, held: [...leftovers, ...model.held], pendingDemand: null};
        if (taken.length === 0) {
          return {
            model: settled,
            cmds: [...cmds, {type: 'respond.empty', reason: 'empty'}, ...renewalFlip(wasOutstanding, outstanding(settled))],
          };
        }
        const batch = batchOf(taken);
        if (demand.kind === 'offer') {
          const offered: DeliveryModel = {...settled, offer: {kind: 'offered', batch}};
          return {
            model: offered,
            cmds: [...cmds, {type: 'respond.batch', batch}, ...renewalFlip(wasOutstanding, outstanding(offered))],
          };
        }
        const handed: DeliveryModel = {...settled, handedOff: [...settled.handedOff, batch]};
        return {
          model: handed,
          cmds: [...cmds, {type: 'respond.batch', batch}, ...renewalFlip(wasOutstanding, outstanding(handed))],
        };
      }
      case 'drain.requested':
      case 'offer.requested': {
        const maxEvents = msg.type === 'drain.requested' ? msg.maxEvents : OFFER_MAX_ITEMS;
        const maxBytes = msg.type === 'drain.requested' ? msg.maxBytes : OFFER_MAX_BYTES;
        if (msg.type === 'offer.requested' && model.offer.kind === 'offered') {
          if (model.persistence.kind === 'degraded') {
            // No probe: the store cannot confirm claims, so re-serve the
            // memo from memory. Redelivery after restart covers loss.
            return {
              model,
              cmds: [
                {type: 'respond.batch', batch: model.offer.batch},
                ...renewalFlip(wasOutstanding, outstanding(model)),
              ],
            };
          }
          // Re-serve the memoized offer: probe its claims fenced, then
          // re-respond the same batch once every claim confirms live.
          const awaiting = distinctClaims(model.offer.batch.claims.map(cl => ({claimId: cl.claimId})));
          const pendingServe: PendingServe = {
            kind: 'offer',
            maxEvents: OFFER_MAX_ITEMS,
            maxBytes: OFFER_MAX_BYTES,
            awaiting,
            confirmed: [],
            memo: model.offer.batch,
          };
          const renewals = awaiting.map(
            (claimId): DeliveryCmd => ({type: 'store.renew', claimId}),
          );
          return {model: {...model, pendingServe}, cmds: renewals};
        }
        const {taken, leftovers} = serve(model, maxEvents, maxBytes);
        if (taken.length > 0 && model.persistence.kind === 'degraded') {
          // Held-only serve: claims cannot be probed or renewed through a
          // broken store. Deliver from memory; no store arm is emitted, so
          // responding in the same list breaks no split-phase rule.
          // Redelivery after restart covers loss.
          const batch = batchOf(taken);
          if (msg.type === 'offer.requested') {
            const offered: DeliveryModel = {...model, held: leftovers, offer: {kind: 'offered', batch}, pendingServe: null, pendingDemand: null};
            return {
              model: offered,
              cmds: [
                {type: 'respond.batch', batch},
                ...renewalFlip(wasOutstanding, outstanding(offered)),
              ],
            };
          }
          const handed: DeliveryModel = {...model, held: leftovers, handedOff: [...model.handedOff, batch], pendingServe: null, pendingDemand: null};
          return {
            model: handed,
            cmds: [
              {type: 'respond.batch', batch},
              ...renewalFlip(wasOutstanding, outstanding(handed)),
            ],
          };
        }
        if (taken.length === 0) {
          // Nothing held: claim first, answer when the claim resolves. The
          // demand stays open (pendingDemand); items.stored serves or empties
          // it, so one demand always gets exactly one answer.
          const pendingDemand = {
            kind: (msg.type === 'offer.requested' ? 'offer' : 'drain') as 'offer' | 'drain',
            maxEvents: Math.max(0, Math.floor(maxEvents)),
            maxBytes: Math.max(0, maxBytes),
          };
          const next: DeliveryModel = {...model, pendingServe: null, pendingDemand};
          // A degraded store takes no new claims; answer empty now and let
          // the host re-demand after recovery. The pending claim (if any)
          // is retried by the store-retry tick, not by piling on here.
          if (next.persistence.kind === 'degraded') {
            return {model: {...next, pendingDemand: null}, cmds: [{type: 'respond.empty', reason: 'empty'}]};
          }
          const pending = {
            owner,
            max: Math.max(0, Math.floor(maxEvents)),
            ceilingMs,
            // Watch-scoped drains claim only their watch's items, so one
            // watch can never take another's pending items.
            ...(msg.type === 'drain.requested' && msg.watchKey !== undefined ? {watchKey: msg.watchKey} : {}),
          };
          const withPending: DeliveryModel = {...next, pending};
          const cmds: DeliveryCmd[] = [{type: 'store.claim', ...pending}];
          return {model: withPending, cmds: [...cmds, ...renewalFlip(wasOutstanding, outstanding(withPending))]};
        }
        // Probe the backing claims fenced first; the respond follows only
        // after every claim confirms live via claim.renewed. A respond is
        // never emitted in the same command list as a store arm it depends on.
        const awaiting = distinctClaims(model.held);
        const pendingServe: PendingServe = {
          kind: msg.type === 'offer.requested' ? 'offer' : 'drain',
          maxEvents: Math.max(0, Math.floor(maxEvents)),
          maxBytes: Math.max(0, maxBytes),
          awaiting,
          confirmed: [],
          memo: null,
        };
        const renewals = awaiting.map(
          (claimId): DeliveryCmd => ({type: 'store.renew', claimId}),
        );
        return {model: {...model, pendingServe, pendingDemand: null}, cmds: renewals};
      }
      case 'batch.acked': {
        const fromOffer = model.offer.kind === 'offered' && model.offer.batch.batchId === msg.batchId
          ? model.offer.batch
          : undefined;
        // Redelivery re-serves the same items under the same deterministic
        // id, so several generations can share it. Ack the newest (its
        // claims are the live ones) and drop every same-id entry: one ack
        // resolves the items, and stale generations converge with it.
        const handedIndex = model.handedOff.findLastIndex(batch => batch.batchId === msg.batchId);
        const done = fromOffer ?? (handedIndex >= 0 ? model.handedOff[handedIndex]! : undefined);
        if (!done) return {model, cmds: []};
        // Fan out per claim subset: each backing claim is acked for exactly
        // the items this batch took from it.
        const acks: DeliveryCmd[] = done.claims.map(cl => ({
          type: 'store.ack',
          claimId: cl.claimId,
          itemIds: [...cl.itemIds],
        }));
        const handedOff = handedIndex >= 0 ? model.handedOff.filter(batch => batch.batchId !== msg.batchId) : model.handedOff;
        const next: DeliveryModel = {
          ...model,
          offer: fromOffer ? {kind: 'none'} : model.offer,
          handedOff,
        };
        return {model: next, cmds: [...acks, ...renewalFlip(wasOutstanding, outstanding(next))]};
      }
      case 'batch.released': {
        const fromOffer = model.offer.kind === 'offered' && model.offer.batch.batchId === msg.batchId
          ? model.offer.batch
          : undefined;
        // Same newest-generation rule as batch.acked: release the live
        // claims, drop every same-id entry.
        const handedIndex = model.handedOff.findLastIndex(batch => batch.batchId === msg.batchId);
        const forgotten = fromOffer ?? (handedIndex >= 0 ? model.handedOff[handedIndex]! : undefined);
        if (!forgotten) return {model, cmds: []};
        // Drop the batch record and release its claims so the store can
        // re-claim them. Unlike agy's in-memory forget-to-held, released
        // items re-enter only through a fresh store.claim → items.stored:
        // BatchView carries ids, not descriptors, so the fold cannot rebuild
        // held items — and the store stays the single source of truth.
        const releases: DeliveryCmd[] = distinctClaims(
          forgotten.claims.map(cl => ({claimId: cl.claimId})),
        ).map(
          (claimId): DeliveryCmd => ({type: 'store.release', claimId}),
        );
        const handedOff = handedIndex >= 0 ? model.handedOff.filter(batch => batch.batchId !== msg.batchId) : model.handedOff;
        const next: DeliveryModel = {
          ...model,
          offer: fromOffer ? {kind: 'none'} : model.offer,
          handedOff,
        };
        return {model: next, cmds: [...releases, ...renewalFlip(wasOutstanding, outstanding(next))]};
      }
      case 'claim.probeFailed': {
        const dead = msg.claimId as string;
        const held = model.held.filter(item => (item.claimId as string) !== dead);
        const offer = model.offer.kind === 'offered' &&
          model.offer.batch.claims.some(cl => (cl.claimId as string) === dead)
          ? {kind: 'none'} as const
          : model.offer;
        const dropped = model.handedOff.filter(batch =>
          batch.claims.some(cl => (cl.claimId as string) === dead),
        );
        const handedOff = model.handedOff.filter(batch =>
          !batch.claims.some(cl => (cl.claimId as string) === dead),
        );
        // A dead claim aborts the outstanding serve, if it was involved:
        // the host re-demands and the survivors serve then.
        const serve = model.pendingServe;
        const involved = serve !== null && [...serve.awaiting, ...serve.confirmed].some(
          id => (id as string) === dead,
        );
        const next: DeliveryModel = {...model, held, offer, handedOff, pendingServe: involved ? null : model.pendingServe};
        // The host may still hold the dropped batches; their acks will never
        // arrive, so say so once. Offered-only drops re-serve silently on the
        // next offer.requested.
        const cmds: DeliveryCmd[] = dropped.map(batch => ({
          type: 'notify.text',
          text: `delivery batch ${batch.batchId} dropped: backing claim ${dead} is no longer live`,
        } as DeliveryCmd));
        if (involved) {
          // Answer the aborted serve so the host re-demands instead of hanging.
          cmds.push({type: 'respond.empty', reason: 'empty'});
        }
        return {model: next, cmds: [...cmds, ...renewalFlip(wasOutstanding, outstanding(next))]};
      }
      case 'claim.renewed': {
        // A probe confirmation only matters to an outstanding serve that is
        // still waiting on this claim. Anything else (timer renewals, stale
        // probes) is a no-op.
        const serve = model.pendingServe;
        if (serve === null || !serve.awaiting.some(id => (id as string) === (msg.claimId as string))) {
          return {model, cmds: []};
        }
        const awaiting = serve.awaiting.filter(id => (id as string) !== (msg.claimId as string));
        if (awaiting.length > 0) {
          return {model: {...model, pendingServe: {...serve, awaiting, confirmed: [...serve.confirmed, msg.claimId]}}, cmds: []};
        }
        return completeServe(model, {...serve, awaiting, confirmed: [...serve.confirmed, msg.claimId]}, wasOutstanding);
      }
      case 'store.failed': {
        // Degrade is a fold decision: stop trusting the store for new
        // claims, order a reseed from the salvaged queue, notify loudly,
        // and arm the retry tick. Held/offered/handedOff memory is left
        // alone — the next serve or renewal probes fenced, and dead claims
        // converge out through claim.probeFailed.
        const already = model.persistence.kind === 'degraded';
        const next: DeliveryModel = {
          ...model,
          persistence: model.persistence.kind === 'degraded'
            ? model.persistence
            : {
                kind: 'degraded',
                warning: {code: 'PERSISTENCE_UNAVAILABLE', operation: 'write', message: msg.error},
              },
        };
        // A failed reseed only re-arms the timer: the host was already told,
        // and re-ordering reseed here would self-loop failed → reseed →
        // failed. The tick and the next failure keep recovery moving.
        // Likewise, repeat failures while already degraded re-arm without
        // another notify or reseed order.
        // Every path below answers an open demand first (empty — nothing is
        // servable through a broken store), so no waiter ever hangs on a
        // failure regardless of which branch runs. An in-flight probe serve
        // is aborted the same way: its confirmations will never arrive.
        const out: DeliveryCmd[] = [];
        if (!(msg.op === 'reseed' || already)) {
          out.push(
            {type: 'notify.text', text: `event store unavailable, delivery degraded: ${msg.error}`},
            {type: 'store.reseed', items: [...msg.readableQueue]},
          );
        }
        out.push({type: 'timer.schedule', tag: 'store-retry', ms: DELIVERY_STORE_RETRY_MS});
        let failed: DeliveryModel = next;
        if (model.pendingDemand !== null) {
          failed = {...failed, pendingDemand: null};
          out.push({type: 'respond.empty', reason: 'empty'});
        }
        if (model.pendingServe !== null) {
          failed = {...failed, pendingServe: null};
          out.push({type: 'respond.empty', reason: 'empty'});
        }
        return {model: failed, cmds: out};
      }
      case 'store.ready': {
        if (model.persistence.kind === 'durable') return {model, cmds: []};
        const next: DeliveryModel = {...model, persistence: {kind: 'durable'}};
        return {model: next, cmds: [{type: 'timer.cancel', tag: 'store-retry'}]};
      }
      case 'timer.elapsed': {
        if (msg.tag === 'wait' || msg.tag === 'relay') {
          // A fold-owned deadline ends the host wait with elapsed; a bare
          // coalesce tick only wakes it to re-demand. Firing consumes the
          // deadline, so a later stray tick takes the coalesce path.
          if (model.deadlines[msg.tag] !== undefined) {
            const deadlines = {...model.deadlines};
            delete deadlines[msg.tag];
            return {model: {...model, deadlines}, cmds: [{type: 'notify.deadlineElapsed', tag: msg.tag}]};
          }
          return {model, cmds: [{type: 'notify.coalesced', tag: msg.tag}]};
        }
        if (msg.tag === 'store-retry') {
          if (model.persistence.kind !== 'degraded') return {model, cmds: []};
          // Re-emit the pending claim so recovery is automatic. With no
          // pending claim, probe with a fresh minimal claim instead of going
          // quiet: a degraded store with nothing outstanding would otherwise
          // never be re-probed, and gated demands would never re-arm it.
          const probe = model.pending ?? {owner, max: 1, ceilingMs};
          const next: DeliveryModel = {...model, pending: probe};
          return {
            model: next,
            cmds: [
              {type: 'store.claim', ...probe},
              {type: 'timer.schedule', tag: 'store-retry', ms: DELIVERY_STORE_RETRY_MS},
            ],
          };
        }
        // Renew every still-tracked claim (offered + handed off). Held-only
        // claims are probed on serve instead, mirroring the adapters.
        const live = new Set<string>();
        const collect = (claims: ReadonlyArray<{claimId: ClaimId}>): void => {
          for (const cl of claims) live.add(cl.claimId as string);
        };
        if (model.offer.kind === 'offered') collect(model.offer.batch.claims);
        for (const batch of model.handedOff) collect(batch.claims);
        const renewals: DeliveryCmd[] = [...live].map(claimId => ({
          type: 'store.renew',
          claimId: claimId as ClaimId,
        }));
        // One-shot timers: re-arm while anything is still tracked, or the
        // first tick would be the last renewal and live holds would expire.
        if (!outstanding(model)) return {model, cmds: renewals};
        return {model, cmds: [...renewals, {type: 'timer.schedule', tag: 'renew', ms: renewEveryMs}]};
      }
      case 'waiter.parked': {
        const next: DeliveryModel = {...model, parkedWaiters: model.parkedWaiters + 1};
        return {model: next, cmds: []};
      }
      case 'waiter.unparked': {
        const next: DeliveryModel = {...model, parkedWaiters: Math.max(0, model.parkedWaiters - 1)};
        return {model: next, cmds: []};
      }
      case 'coalesce.request': {
        // Arm (or re-arm: latest wins) the loop's coalesce timer. The host
        // registered its waiter before dispatching, so the elapsed wake
        // cannot land before the waiter exists.
        return {model, cmds: [{type: 'timer.schedule', tag: msg.tag, ms: Math.max(0, msg.ms)}]};
      }
      case 'deadline.request': {
        // Arm (or re-arm: latest wins) the loop's deadline timer. nowMs +
        // waitMs ride the message so replay pins the exact deadline; the
        // host never computes remaining itself.
        const wait = Math.max(0, Math.floor(msg.waitMs));
        return {
          model: {...model, deadlines: {...model.deadlines, [msg.tag]: msg.nowMs + wait}},
          cmds: [{type: 'timer.schedule', tag: msg.tag, ms: wait}],
        };
      }
      default:
        return {model, cmds: []};
    }
  };
}
