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
      pending: {owner: string; max: number; ceilingMs: number} | null;
    }
  | {kind: 'closed'};

export type DeliveryMsg =
  | {type: 'items.stored'; items: ItemDescriptor[]; claimId: ClaimId}
  | {type: 'drain.requested'; maxEvents: number; maxBytes: number}
  | {type: 'offer.requested'}
  | {type: 'batch.acked'; batchId: string}
  | {type: 'batch.released'; batchId: string}
  | {type: 'claim.probeFailed'; claimId: ClaimId}
  | {type: 'claim.renewed'; claimId: ClaimId}
  | {type: 'store.failed'; error: string; readableQueue: PendingItemV1[] }
  | {type: 'store.ready'}
  | {type: 'timer.elapsed'; tag: 'renew' | 'store-retry'}
  | {type: 'waiter.parked'} | {type: 'waiter.unparked'}
  | {type: 'closed'};

export type DeliveryCmd =
  | {type: 'store.claim'; owner: string; max: number; ceilingMs: number}
  | {type: 'store.ack'; claimId: ClaimId; itemIds: ItemId[]}
  | {type: 'store.release'; claimId: ClaimId}
  | {type: 'store.renew'; claimId: ClaimId}
  | {type: 'store.dropStatus'; claimId: ClaimId; itemIds: ItemId[]}
  | {type: 'store.reseed'; items: PendingItemV1[] }
  | {type: 'timer.schedule'; tag: 'renew' | 'store-retry'; ms: number}
  | {type: 'timer.cancel'; tag: 'renew' | 'store-retry'}
  | {type: 'notify.text'; text: string}
  | {type: 'respond.batch'; batch: BatchView}
  | {type: 'respond.empty'; reason: string};

export function initialDelivery(): DeliveryModel {
  return {kind: 'open', held: [], parkedWaiters: 0, offer: {kind: 'none'}, handedOff: [], persistence: {kind: 'durable'}, pending: null};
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

function batchIdFor(items: HeldItem[]): string {
  const keyText = items.map(item => `${item.claimId as string}:${item.item.id as string}`).sort().join('\0');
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
export function createDeliveryFold(options: {owner: string}): DeliveryFold {
  const {owner} = options;

  function renewalFlip(before: boolean, after: boolean): DeliveryCmd[] {
    if (!before && after) return [{type: 'timer.schedule', tag: 'renew', ms: DELIVERY_RENEW_MS}];
    if (before && !after) return [{type: 'timer.cancel', tag: 'renew'}];
    return [];
  }

  function serve(model: Extract<DeliveryModel, {kind: 'open'}>, maxEvents: number, maxBytes: number): {
    taken: HeldItem[];
    leftovers: HeldItem[];
  } {
    const take = Math.max(0, Math.floor(maxEvents));
    const taken: HeldItem[] = [];
    let bytes = 0;
    for (const held of model.held) {
      if (taken.length >= take) break;
      bytes += held.item.byteLength;
      if (taken.length > 0 && bytes > Math.max(0, maxBytes)) break;
      taken.push(held);
    }
    return {taken, leftovers: model.held.slice(taken.length)};
  }

  function batchOf(taken: HeldItem[]): BatchView {
    return {
      batchId: batchIdFor(taken),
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
        const statusIds = msg.items.filter(item => item.kind === 'status').map(item => item.id);
        const rest = msg.items.filter(item => item.kind !== 'status');
        const held = [...model.held, ...rest.map(item => ({item, claimId: msg.claimId}))];
        const next: DeliveryModel = {...model, held, pending: null};
        const cmds: DeliveryCmd[] = [];
        if (statusIds.length > 0) cmds.push({type: 'store.dropStatus', claimId: msg.claimId, itemIds: statusIds});
        return {model: next, cmds: [...cmds, ...renewalFlip(wasOutstanding, outstanding(next))]};
      }
      case 'drain.requested':
      case 'offer.requested': {
        const maxEvents = msg.type === 'drain.requested' ? msg.maxEvents : OFFER_MAX_ITEMS;
        const maxBytes = msg.type === 'drain.requested' ? msg.maxBytes : OFFER_MAX_BYTES;
        if (msg.type === 'offer.requested' && model.offer.kind === 'offered') {
          // Re-serve the memoized offer: probe its claims fenced, then respond.
          const renewals = distinctClaims(model.offer.batch.claims.map(cl => ({claimId: cl.claimId}))).map(
            (claimId): DeliveryCmd => ({type: 'store.renew', claimId}),
          );
          return {model, cmds: [...renewals, {type: 'respond.batch', batch: model.offer.batch}]};
        }
        const {taken, leftovers} = serve(model, maxEvents, maxBytes);
        if (taken.length === 0) {
          const next: DeliveryModel = {...model, held: leftovers};
          // A degraded store takes no new claims; the host re-demands after
          // recovery. The pending claim (if any) is retried by the
          // store-retry tick, not by piling on here.
          if (next.persistence.kind === 'degraded') {
            return {model: next, cmds: [{type: 'respond.empty', reason: 'empty'}]};
          }
          const pending = {owner, max: Math.max(0, Math.floor(maxEvents)), ceilingMs: DELIVERY_CLAIM_CEILING_MS};
          const withPending: DeliveryModel = {...next, pending};
          const cmds: DeliveryCmd[] = [
            {type: 'store.claim', ...pending},
            {type: 'respond.empty', reason: 'empty'},
          ];
          return {model: withPending, cmds: [...cmds, ...renewalFlip(wasOutstanding, outstanding(withPending))]};
        }
        const batch = batchOf(taken);
        const renewals = distinctClaims(taken).map(
          (claimId): DeliveryCmd => ({type: 'store.renew', claimId}),
        );
        if (msg.type === 'offer.requested') {
          const next: DeliveryModel = {...model, held: leftovers, offer: {kind: 'offered', batch}};
          return {
            model: next,
            cmds: [...renewals, {type: 'respond.batch', batch}, ...renewalFlip(wasOutstanding, outstanding(next))],
          };
        }
        const next: DeliveryModel = {...model, held: leftovers, handedOff: [...model.handedOff, batch]};
        return {
          model: next,
          cmds: [...renewals, {type: 'respond.batch', batch}, ...renewalFlip(wasOutstanding, outstanding(next))],
        };
      }
      case 'batch.acked': {
        const fromOffer = model.offer.kind === 'offered' && model.offer.batch.batchId === msg.batchId
          ? model.offer.batch
          : undefined;
        const handedIndex = model.handedOff.findIndex(batch => batch.batchId === msg.batchId);
        const done = fromOffer ?? (handedIndex >= 0 ? model.handedOff[handedIndex]! : undefined);
        if (!done) return {model, cmds: []};
        // Fan out per claim subset: each backing claim is acked for exactly
        // the items this batch took from it.
        const acks: DeliveryCmd[] = done.claims.map(cl => ({
          type: 'store.ack',
          claimId: cl.claimId,
          itemIds: [...cl.itemIds],
        }));
        const handedOff = handedIndex >= 0 ? model.handedOff.filter((_, index) => index !== handedIndex) : model.handedOff;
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
        const handedIndex = model.handedOff.findIndex(batch => batch.batchId === msg.batchId);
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
        const handedOff = handedIndex >= 0 ? model.handedOff.filter((_, index) => index !== handedIndex) : model.handedOff;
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
        const next: DeliveryModel = {...model, held, offer, handedOff};
        // The host may still hold the dropped batches; their acks will never
        // arrive, so say so once. Offered-only drops re-serve silently on the
        // next offer.requested.
        const cmds: DeliveryCmd[] = dropped.map(batch => ({
          type: 'notify.text',
          text: `delivery batch ${batch.batchId} dropped: backing claim ${dead} is no longer live`,
        } as DeliveryCmd));
        return {model: next, cmds: [...cmds, ...renewalFlip(wasOutstanding, outstanding(next))]};
      }
      case 'claim.renewed': {
        // Liveness confirmation; nothing is tracked pending a renew, so no-op.
        return {model, cmds: []};
      }
      case 'store.failed': {
        // Degrade is a fold decision: stop trusting the store for new
        // claims, order a reseed from the salvaged queue, notify loudly,
        // and arm the retry tick. Held/offered/handedOff memory is left
        // alone — the next serve or renewal probes fenced, and dead claims
        // converge out through claim.probeFailed.
        const next: DeliveryModel = {
          ...model,
          persistence: {
            kind: 'degraded',
            warning: {code: 'PERSISTENCE_UNAVAILABLE', operation: 'write', message: msg.error},
          },
        };
        const cmds: DeliveryCmd[] = [
          {type: 'notify.text', text: `event store unavailable, delivery degraded: ${msg.error}`},
          {type: 'store.reseed', items: [...msg.readableQueue]},
          {type: 'timer.schedule', tag: 'store-retry', ms: DELIVERY_STORE_RETRY_MS},
        ];
        return {model: next, cmds};
      }
      case 'store.ready': {
        if (model.persistence.kind === 'durable') return {model, cmds: []};
        const next: DeliveryModel = {...model, persistence: {kind: 'durable'}};
        return {model: next, cmds: [{type: 'timer.cancel', tag: 'store-retry'}]};
      }
      case 'timer.elapsed': {
        if (msg.tag === 'store-retry') {
          if (model.persistence.kind !== 'degraded') return {model, cmds: []};
          // Re-emit the pending claim so recovery is automatic. With no
          // pending claim, probe with a fresh minimal claim instead of going
          // quiet: a degraded store with nothing outstanding would otherwise
          // never be re-probed, and gated demands would never re-arm it.
          const probe = model.pending ?? {owner, max: 1, ceilingMs: DELIVERY_CLAIM_CEILING_MS};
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
        return {model, cmds: renewals};
      }
      case 'waiter.parked': {
        const next: DeliveryModel = {...model, parkedWaiters: model.parkedWaiters + 1};
        return {model: next, cmds: []};
      }
      case 'waiter.unparked': {
        const next: DeliveryModel = {...model, parkedWaiters: Math.max(0, model.parkedWaiters - 1)};
        return {model: next, cmds: []};
      }
      default:
        return {model, cmds: []};
    }
  };
}
