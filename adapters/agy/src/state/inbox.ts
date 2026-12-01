import {closeSync, existsSync, openSync, readFileSync, statSync, unlinkSync, writeFileSync} from 'node:fs';
import {resolve} from 'node:path';
import {z} from 'zod';
import type {Observation} from '../core/client.js';
import {EventsClientError, EventsClientErrorCode as ErrorCode, limitExceeded} from '../core/errors.js';
import {deliveryStatusSchema, EventProtocolError, occurrence, remoteError} from '../core/protocol.js';
import {decodeState, encodeState, readState, writeState} from './state-file.js';

export type InboxItem = {server: string; watch: string; observation: Observation};
export type InboxOptions = {maxItems?: number; maxBytes?: number};
export type CheckpointOptions = {maxEntries?: number; maxBytes?: number};

export const DEFAULT_INBOX_LIMITS = {
  maxItems: 1000,
  maxBytes: 4 * 1024 * 1024,
} as const;

const inboxOptionsSchema = z.object({
  path: z.string().min(1).transform(path => resolve(path)).optional(),
  maxItems: z.number().int().positive().default(DEFAULT_INBOX_LIMITS.maxItems),
  maxBytes: z.number().int().positive().default(DEFAULT_INBOX_LIMITS.maxBytes),
});

const checkpointOptionsSchema = z.object({
  path: z.string().min(1).transform(path => resolve(path)).optional(),
  maxEntries: z.number().int().positive().default(512),
  maxBytes: z.number().int().positive().default(256 * 1024),
});

const observationSchema: z.ZodType<Observation> = z.discriminatedUnion('type', [
  z.object({
    type: z.literal('event'),
    event: occurrence.extend({
      data: z.record(z.string(), z.json()),
      _meta: z.record(z.string(), z.json()).optional(),
    }),
  }),
  z.object({type: z.literal('gap'), cursor: z.string().nullable()}),
  z.discriminatedUnion('status', [
    z.object({type: z.literal('status'), status: z.enum(['retrying', 'stopped'])}),
    z.object({
      type: z.literal('status'),
      status: z.literal('source-error'),
      error: remoteError.extend({data: z.record(z.string(), z.json()).optional()}).transform(error => new EventProtocolError(error)),
    }),
    z.object({type: z.literal('status'), status: z.literal('webhook-delivery'), deliveryStatus: deliveryStatusSchema}),
  ]),
]);

const inboxItemSchema = z.object({server: z.string().min(1), watch: z.string().min(1), observation: observationSchema});
const inboxStateSchema = z.strictObject({version: z.literal(1), items: z.array(inboxItemSchema)});
const checkpointStateSchema = z.strictObject({
  version: z.literal(1),
  cursors: z.array(z.tuple([z.string().min(1), z.string()])),
  deliveredIds: z.array(z.string()).default([]),
});

function parseStorageOptions<S extends z.ZodType>(schema: S, value: unknown): z.output<S> {
  const parsed = schema.safeParse(value);
  if (!parsed.success) throw new EventsClientError(ErrorCode.InvalidOptions, 'Invalid MCP Events storage options');
  return parsed.data;
}

/** Use one active writer per file. Omit the path for an in-memory inbox. */
export class Inbox {
  private readonly options: z.output<typeof inboxOptionsSchema>;
  private items: InboxItem[];
  private writeError?: EventsClientError;

  constructor(path?: string, options: InboxOptions = {}) {
    this.options = parseStorageOptions(inboxOptionsSchema, {...options, path});
    this.items = readState(this.options.path, {version: 1, items: []}, inboxStateSchema, this.options.maxBytes).items;
    this.check(this.items);
    encodeState({version: 1, items: this.items}, this.options.maxBytes);
  }

  get size() { return this.items.length; }

  toMemory(): Inbox {
    const inbox = new Inbox(undefined, this.options);
    inbox.items = [...this.snapshot()];
    return inbox;
  }

  private check(items: readonly InboxItem[]) {
    if (items.length > this.options.maxItems) throw limitExceeded('maxItems', this.options.maxItems);
  }

  private save(items: InboxItem[]) {
    this.check(items);
    const text = encodeState({version: 1, items}, this.options.maxBytes);
    const detached = decodeState(text, inboxStateSchema).items;
    try { writeState(this.options.path, text); }
    catch (error) {
      if (error instanceof EventsClientError && error.details?.replaced === true) {
        this.items = detached;
        this.writeError = error;
      }
      throw error;
    }
    this.items = detached;
  }

  accept(item: InboxItem) {
    if (this.writeError) throw this.writeError;
    let parsed: InboxItem;
    try { parsed = inboxItemSchema.parse(item); }
    catch { throw new EventsClientError(ErrorCode.InvalidState, 'Invalid MCP Events inbox observation'); }
    this.save([...this.items, parsed]);
  }

  snapshot(): readonly InboxItem[] {
    return decodeState(encodeState({version: 1, items: this.items}, this.options.maxBytes), inboxStateSchema).items;
  }

  acknowledge(count: number) {
    if (this.writeError) throw this.writeError;
    if (!Number.isInteger(count) || count < 0 || count > this.items.length) {
      throw new EventsClientError(ErrorCode.InvalidOptions, 'Inbox acknowledgement must be a valid prefix count');
    }
    if (count > 0) this.save(this.items.slice(count));
  }

  acknowledgeRange(start: number, count: number) {
    if (this.writeError) throw this.writeError;
    if (!Number.isInteger(start) || start < 0 || !Number.isInteger(count) || count < 0 || start + count > this.items.length) {
      throw new EventsClientError(ErrorCode.InvalidOptions, 'Inbox acknowledgement range must be within queued items');
    }
    if (count > 0) this.save([...this.items.slice(0, start), ...this.items.slice(start + count)]);
  }
}

const DELIVERED_IDS_MAX = 8192;

function acquireLockfile(lockPath: string, timeoutMs = 5000): () => void {
  const start = Date.now();
  while (true) {
    try {
      const fd = openSync(lockPath, 'wx');
      try { writeFileSync(fd, JSON.stringify({pid: process.pid, ts: Date.now()})); } catch { /* best effort */ }
      closeSync(fd);
      return () => { try { unlinkSync(lockPath); } catch { /* ignore */ } };
    } catch (error: any) {
      if (error?.code !== 'EEXIST') throw error;
      try {
        const st = statSync(lockPath);
        const age = Date.now() - st.mtimeMs;
        if (age > 30_000) { try { unlinkSync(lockPath); } catch { /* ignore */ } continue; }
        const raw = JSON.parse(readFileSync(lockPath, 'utf8')) as {pid?: number};
        if (typeof raw.pid === 'number') {
          try { process.kill(raw.pid, 0); }
          catch { try { unlinkSync(lockPath); } catch { /* ignore */ } continue; }
        }
      } catch { /* ignore */ }
      if (Date.now() - start > timeoutMs) {
        throw new EventsClientError(ErrorCode.StateWriteFailed, 'Timed out acquiring MCP Events state lock');
      }
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 25);
    }
  }
}

/** Use one active writer per file. Omit the path for in-memory checkpoints. */
export class Checkpoints {
  private readonly options: z.output<typeof checkpointOptionsSchema>;
  private values: Map<string, string>;
  private deliveredIds: Set<string>;
  private deliveredOrder: string[];
  private writeError?: EventsClientError;

  constructor(path?: string, options: CheckpointOptions = {}) {
    this.options = parseStorageOptions(checkpointOptionsSchema, {...options, path});
    const state = readState(this.options.path, {version: 1, cursors: [], deliveredIds: []}, checkpointStateSchema, this.options.maxBytes);
    this.values = new Map(state.cursors);
    if (this.values.size !== state.cursors.length) throw new EventsClientError(ErrorCode.InvalidState, 'Duplicate stored event checkpoint');
    this.deliveredOrder = [...(state.deliveredIds ?? [])];
    this.deliveredIds = new Set(this.deliveredOrder);
    this.check(this.values);
    encodeState({version: 1, cursors: [...this.values], deliveredIds: this.deliveredOrder}, this.options.maxBytes);
  }

  get(key: string): string | null { return this.values.get(key) ?? null; }
  entries(): ReadonlyMap<string, string> { return new Map(this.values); }
  delivered(): readonly string[] { return [...this.deliveredOrder]; }

  hasDelivered(eventId: string): boolean { return this.deliveredIds.has(eventId); }

  markDelivered(eventId: string) {
    if (this.writeError) throw this.writeError;
    if (this.deliveredIds.has(eventId)) return;
    this.deliveredIds.add(eventId);
    this.deliveredOrder.push(eventId);
    while (this.deliveredOrder.length > DELIVERED_IDS_MAX) {
      const old = this.deliveredOrder.shift()!;
      this.deliveredIds.delete(old);
    }
  }

  toMemory(): Checkpoints {
    const checkpoints = new Checkpoints(undefined, this.options);
    checkpoints.values = new Map(this.values);
    checkpoints.deliveredIds = new Set(this.deliveredIds);
    checkpoints.deliveredOrder = [...this.deliveredOrder];
    return checkpoints;
  }

  private check(values: ReadonlyMap<string, string>) {
    if (values.size > this.options.maxEntries) throw limitExceeded('maxEntries', this.options.maxEntries);
  }

  private save(values: Map<string, string>) {
    this.check(values);
    const text = encodeState({version: 1, cursors: [...values], deliveredIds: this.deliveredOrder}, this.options.maxBytes);
    try { writeState(this.options.path, text); }
    catch (error) {
      if (error instanceof EventsClientError && error.details?.replaced === true) {
        this.values = values;
        this.writeError = error;
      }
      throw error;
    }
    this.values = values;
  }

  set(key: string, cursor: string | null) {
    if (this.writeError) throw this.writeError;
    if (typeof key !== 'string' || !key || (typeof cursor !== 'string' && cursor !== null)) {
      throw new EventsClientError(ErrorCode.InvalidOptions, 'A checkpoint requires a key and a string or null cursor');
    }
    if (this.get(key) === cursor) return;
    const values = new Map(this.values);
    if (cursor === null) values.delete(key);
    else values.set(key, cursor);
    this.save(values);
  }

  retain(keys: Iterable<string>) {
    if (this.writeError) throw this.writeError;
    const active = new Set(keys);
    const values = new Map([...this.values].filter(([key]) => active.has(key)));
    if (values.size !== this.values.size) this.save(values);
  }

  /** Reload cursors and deliveredIds from disk (for shared multi-process mode). */
  reload() {
    if (!this.options.path) return;
    const state = readState(this.options.path, {version: 1, cursors: [], deliveredIds: []}, checkpointStateSchema, this.options.maxBytes);
    this.values = new Map(state.cursors);
    this.deliveredOrder = [...(state.deliveredIds ?? [])];
    this.deliveredIds = new Set(this.deliveredOrder);
  }

  /** Acquire an O_EXCL lockfile for this checkpoint file. No-op when in-memory. */
  lock(): () => void {
    if (!this.options.path) return () => {};
    return acquireLockfile(`${this.options.path}.lock`);
  }

  /** Persist current in-memory state (cursors + deliveredIds). */
  flush() {
    if (this.writeError) throw this.writeError;
    this.save(this.values);
  }
}
