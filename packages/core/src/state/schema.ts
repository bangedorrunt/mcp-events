import {z} from 'zod';
import {randomUUID} from 'node:crypto';
import {EventsClientError, EventsClientErrorCode} from '../errors.js';
import type {CursorsFileV1, LayoutV1, LoadMarkerV1, PendingFileV1, SeenFileV1, StateLimits, WatchesFileV1, WebhooksFileV1} from './types.js';

/**
 * zod schemas for the v1 state files (core review C8). They enforce the same
 * accept/reject boundary the hand parsers had — v markers, arrays, required
 * scalars, entry coercions — but validate nested shapes instead of casting
 * the file content into V1 types. Malformed files fail loudly with
 * InvalidState at read time instead of exploding downstream.
 *
 * Leniency is deliberate where other writers share the files today: watch
 * entries only need a string id (pi/claude persist adapter-shaped defs), and
 * observations only need to be objects (pi persists a server/watch wrapper
 * until P2 lands). Tighten those when the writers move onto core ops.
 */

function invalid(file: string): EventsClientError {
  return new EventsClientError(EventsClientErrorCode.InvalidState, `InvalidState: ${file}`);
}

function parseFile<T>(file: string, schema: z.ZodType<T>, raw: unknown): T {
  const parsed = schema.safeParse(raw);
  if (!parsed.success) throw invalid(file);
  return parsed.data;
}

const layoutSchema = z.object({v: z.literal(1), adapter: z.string(), stateDir: z.string()}).passthrough();
const loadMarkerSchema = z.object({v: z.literal(1), adapter: z.string()}).passthrough();

const watchEntrySchema = z.object({id: z.string()}).passthrough();
const watchesSchema = z.object({
  v: z.literal(1),
  watches: z.array(watchEntrySchema),
  overrides: z.record(z.string(), z.string()).optional(),
}).passthrough();

const cursorEntrySchema = z.preprocess((v: unknown) => {
  if (v === null || typeof v === 'string') return {cursor: v, seq: 0};
  if (v && typeof v === 'object' && !Array.isArray(v)) {
    const o = v as Record<string, unknown>;
    const cursor = o['cursor'] === null || typeof o['cursor'] === 'string' ? o['cursor'] : null;
    const seq = typeof o['seq'] === 'number' && Number.isFinite(o['seq']) ? o['seq'] : 0;
    return {cursor, seq};
  }
  return {cursor: null, seq: 0};
}, z.object({cursor: z.string().nullable(), seq: z.number()}));
const cursorsSchema = z.object({v: z.literal(1), cursors: z.record(z.string(), cursorEntrySchema).refine(v => !Array.isArray(v))});

/** An observation with a recognized discriminator carries its payload shape;
 * anything else (e.g. an adapter wrapper pending P2) just needs to be an
 * object so a later reader can decide. */
const observationSchema = z.preprocess((v: unknown) => v, z.custom<object>(
  (v): v is object => {
    if (!v || typeof v !== 'object' || Array.isArray(v)) return false;
    const o = v as Record<string, unknown>;
    if (o['type'] === 'event') {
      const e = o['event'] as Record<string, unknown> | undefined;
      return !!e && typeof e === 'object' && typeof e['eventId'] === 'string';
    }
    if (o['type'] === 'gap') return o['cursor'] === null || typeof o['cursor'] === 'string';
    return true;
  },
)) as z.ZodType<object>;

const pendingItemSchema = z.object({
  id: z.string(),
  watchKey: z.string(),
  observation: observationSchema,
  enqueuedAt: z.string(),
  seq: z.number().finite().optional(),
  cursor: z.string().nullable().optional(),
  prevCursor: z.string().nullable().optional(),
}).passthrough();

const inflightEntrySchema = z.preprocess((v: unknown) => {
  const o = (v && typeof v === 'object' ? v : {}) as Record<string, unknown>;
  if (!Array.isArray(o['itemIds'])) return undefined;
  return {
    id: typeof o['id'] === 'string' ? o['id'] : `claim-${randomUUID()}`,
    owner: typeof o['owner'] === 'string' ? o['owner'] : 'unknown',
    pid: typeof o['pid'] === 'number' ? o['pid'] : -1,
    itemIds: (o['itemIds'] as unknown[]).filter((i): i is string => typeof i === 'string'),
    claimedAt: typeof o['claimedAt'] === 'string' ? o['claimedAt'] : new Date(0).toISOString(),
    ...(typeof o['ceilingMs'] === 'number' && Number.isFinite(o['ceilingMs']) && o['ceilingMs'] > 0 ? {ceilingMs: o['ceilingMs']} : {}),
    ...(typeof o['watchKey'] === 'string' ? {watchKey: o['watchKey']} : {}),
    ...(o['cursor'] === null || typeof o['cursor'] === 'string' ? {cursor: o['cursor']} : {}),
    ...(typeof o['sessionID'] === 'string' ? {sessionID: o['sessionID']} : {}),
    ...(typeof o['leasedAt'] === 'string' ? {leasedAt: o['leasedAt']} : {}),
  };
}, z.object({
  id: z.string(), owner: z.string(), pid: z.number(),
  itemIds: z.array(z.string()), claimedAt: z.string(),
  ceilingMs: z.number().optional(), watchKey: z.string().optional(),
  cursor: z.string().nullable().optional(), sessionID: z.string().optional(),
  leasedAt: z.string().optional(),
}).passthrough());

const pendingSchema = z.object({
  v: z.literal(1),
  items: z.array(pendingItemSchema),
  nextSeq: z.preprocess((v: unknown) => typeof v === 'number' && Number.isFinite(v) ? v : 0, z.number()),
  inflight: z.preprocess((v: unknown) => {
    if (v === undefined) return [];
    return (Array.isArray(v) ? v : [v]).flatMap(entry => {
      const parsed = inflightEntrySchema.safeParse(entry);
      return parsed.success ? [parsed.data] : [];
    });
  }, z.array(inflightEntrySchema)),
}).passthrough();

const seenSchema = z.object({
  v: z.literal(1),
  max: z.preprocess((v: unknown) => typeof v === 'number' ? v : undefined, z.number().optional()),
  ids: z.preprocess((v: unknown) => Array.isArray(v) ? v.filter((x): x is string => typeof x === 'string') : [], z.array(z.string())),
});

const webhookIdentitySchema = z.object({key: z.string(), secret: z.string()}).passthrough();
const webhooksSchema = z.object({v: z.literal(1), identities: z.array(webhookIdentitySchema)});

export function parseLayout(raw: unknown): LayoutV1 {
  // Confined assertion: the schema checks every field the store reads
  // (v, adapter, stateDir); remaining V1 fields are writer-provided and never
  // trusted for control flow. Same contract on each parser below.
  return parseFile('layout.json', layoutSchema, raw) as unknown as LayoutV1;
}
export function parseLoadMarker(raw: unknown): LoadMarkerV1 {
  return parseFile('load-marker.json', loadMarkerSchema, raw) as unknown as LoadMarkerV1;
}
export function parseWatches(raw: unknown): WatchesFileV1 {
  return parseFile('watches.json', watchesSchema, raw) as unknown as WatchesFileV1;
}
export function parseCursors(raw: unknown): CursorsFileV1 {
  const parsed = parseFile('cursors.json', cursorsSchema, raw);
  return {v: 1 as const, cursors: parsed.cursors as unknown as CursorsFileV1['cursors']};
}
export function parsePending(raw: unknown): PendingFileV1 {
  const parsed = parseFile('pending.json', pendingSchema, raw);
  const {inflight, ...rest} = parsed as unknown as {inflight: unknown[]} & Omit<PendingFileV1, 'inflight'>;
  return {...rest, ...(inflight.length ? {inflight} : {})} as PendingFileV1;
}
export function parseSeenFile(limits: StateLimits) {
  return (raw: unknown): SeenFileV1 => {
    const parsed = parseFile('seen.json', seenSchema, raw);
    return {v: 1 as const, max: parsed.max ?? limits.maxSeenIds, ids: parsed.ids};
  };
}
export function parseWebhooks(raw: unknown): WebhooksFileV1 {
  return parseFile('webhooks.json', webhooksSchema, raw) as unknown as WebhooksFileV1;
}
