import type {InboxItem} from './core/index.js';
import {renderBatch} from './render.js';

export type BatchId = string & {readonly __brand: 'BatchId'};

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function isBatchId(value: string): value is BatchId {
  return UUID.test(value);
}

export type Batch = {
  readonly batchId: BatchId;
  /** Inbox items the batch covers, status observations included. */
  readonly count: number;
  readonly events: readonly InboxItem[];
  readonly text: string;
};

export type Limits = {readonly maxItems: number; readonly maxBytes: number};

export const INBOX_LIMITS: Limits = {maxItems: 1000, maxBytes: 4 * 1024 * 1024};
export const MAX_BATCH_ITEMS = 100;
const MAX_BATCH_BYTES = 256 * 1024;
const MAX_NOTICES = 50;

/**
 * The delivery protocol, as a pure fold. verification/delivery/Delivery.tla models
 * it: 'offer' is ModNext or PushStart, 'ack' is ModAck or PushOk, 'release' is
 * ModHoldBusy, ModRelease or PushFail, and 'drain' is ReadEvents. The inbox itself
 * lives in SessionState; messages carry the snapshot they act on.
 */
export type DeliveryModel = {
  readonly offered: Batch | undefined;
  readonly notices: readonly string[];
  readonly limits: Limits;
};

export type DeliveryMsg =
  | {readonly kind: 'offer'; readonly batchId: BatchId; readonly queued: readonly InboxItem[]}
  | {readonly kind: 'ack'; readonly batchId: BatchId}
  | {readonly kind: 'release'; readonly batchId: BatchId}
  | {readonly kind: 'drain'; readonly batchId: BatchId; readonly queued: readonly InboxItem[]}
  | {readonly kind: 'notice'; readonly text: string}
  | {readonly kind: 'take-notices'};

export type DeliveryCommand =
  | {readonly kind: 'acknowledge'; readonly count: number}
  | {readonly kind: 'rewrite'; readonly keep: readonly InboxItem[]; readonly drop: number}
  | {readonly kind: 'wake'};

export type DeliveryReply =
  | {readonly kind: 'batch'; readonly batch: Batch}
  | {readonly kind: 'empty'}
  | {readonly kind: 'full'}
  | {readonly kind: 'settled'}
  | {readonly kind: 'stale'}
  | {readonly kind: 'notices'; readonly notices: readonly string[]}
  | {readonly kind: 'noted'};

export type DeliveryStep = {
  readonly model: DeliveryModel;
  readonly commands: readonly DeliveryCommand[];
  readonly reply: DeliveryReply;
};

export function initialDelivery(limits: Limits = INBOX_LIMITS): DeliveryModel {
  return {offered: undefined, notices: [], limits};
}

export function batchPrefix(queued: readonly InboxItem[]): readonly InboxItem[] {
  let bytes = 0;
  let count = 0;
  while (count < queued.length && count < MAX_BATCH_ITEMS) {
    bytes += JSON.stringify(queued[count]).length;
    if (count > 0 && bytes > MAX_BATCH_BYTES) break;
    count++;
  }
  return queued.slice(0, count);
}

function encodedSize(items: readonly InboxItem[]): number {
  return items.reduce((total, item) => total + JSON.stringify(item).length + 1, 64);
}

const isEvent = ({observation}: InboxItem) => observation.type !== 'status';

function batchOf(batchId: BatchId, taken: readonly InboxItem[]): Batch {
  const events = taken.filter(isEvent);
  return {batchId, count: taken.length, events, text: renderBatch(events, batchId)};
}

export function firstBatch(batchId: BatchId, queued: readonly InboxItem[]): {batch?: Batch; skipped: number} {
  let skipped = 0;
  let rest = queued;
  while (rest.length) {
    const taken = batchPrefix(rest);
    if (taken.some(isEvent)) return {batch: batchOf(batchId, taken), skipped};
    skipped += taken.length;
    rest = rest.slice(taken.length);
  }
  return {skipped};
}

export function step(model: DeliveryModel, msg: DeliveryMsg): DeliveryStep {
  switch (msg.kind) {
    case 'offer': {
      if (model.offered) return {model, commands: [], reply: {kind: 'batch', batch: model.offered}};
      const {batch, skipped} = firstBatch(msg.batchId, msg.queued);
      const commands: DeliveryCommand[] = skipped ? [{kind: 'acknowledge', count: skipped}] : [];
      if (!batch) return {model, commands, reply: {kind: 'empty'}};
      return {model: {...model, offered: batch}, commands, reply: {kind: 'batch', batch}};
    }
    case 'ack': {
      const offered = model.offered;
      if (offered?.batchId !== msg.batchId) return {model, commands: [], reply: {kind: 'stale'}};
      return {model: {...model, offered: undefined}, commands: [{kind: 'acknowledge', count: offered.count}, {kind: 'wake'}], reply: {kind: 'settled'}};
    }
    case 'release': {
      if (model.offered?.batchId !== msg.batchId) return {model, commands: [], reply: {kind: 'stale'}};
      return {model: {...model, offered: undefined}, commands: [{kind: 'wake'}], reply: {kind: 'settled'}};
    }
    case 'drain': {
      const kept = model.offered?.count ?? 0;
      const taken = batchPrefix(msg.queued.slice(kept));
      if (!taken.length) return {model, commands: [], reply: {kind: 'empty'}};
      if (!kept) return {model, commands: [{kind: 'acknowledge', count: taken.length}], reply: {kind: 'batch', batch: batchOf(msg.batchId, taken)}};
      const keep = [...msg.queued.slice(0, kept), ...msg.queued.slice(kept + taken.length)];
      const rewritten = [...msg.queued, ...keep];
      if (rewritten.length > model.limits.maxItems || encodedSize(rewritten) > model.limits.maxBytes) return {model, commands: [], reply: {kind: 'full'}};
      return {model, commands: [{kind: 'rewrite', keep, drop: msg.queued.length}], reply: {kind: 'batch', batch: batchOf(msg.batchId, taken)}};
    }
    case 'notice':
      return {model: {...model, notices: [...model.notices, msg.text].slice(-MAX_NOTICES)}, commands: [{kind: 'wake'}], reply: {kind: 'noted'}};
    case 'take-notices':
      return {model: {...model, notices: []}, commands: [], reply: {kind: 'notices', notices: model.notices}};
    default: {
      const unhandled: never = msg;
      return unhandled;
    }
  }
}
