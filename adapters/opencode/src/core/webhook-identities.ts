import {isUtf8} from 'node:buffer';
import {randomBytes, randomUUID} from 'node:crypto';
import {closeSync, fsyncSync, mkdirSync, openSync, readSync, renameSync, unlinkSync, writeFileSync} from 'node:fs';
import {dirname, resolve} from 'node:path';
import {z} from 'zod';
import {EventsClientError, EventsClientErrorCode as ErrorCode, limitExceeded} from './errors.js';

export const webhookIdentitySchema = z.strictObject({
  routeId: z.string().regex(/^[a-f0-9]{48}$/),
  secret: z.string().regex(/^whsec_[A-Za-z0-9+/]+={0,2}$/).refine(value => {
    const encoded = value.slice(6);
    const bytes = Buffer.from(encoded, 'base64');
    return bytes.length >= 24 && bytes.length <= 64 && bytes.toString('base64') === encoded;
  }),
});
export type WebhookIdentity = z.infer<typeof webhookIdentitySchema>;
export function createWebhookIdentity(): WebhookIdentity {
  return {routeId: randomBytes(24).toString('hex'), secret: `whsec_${randomBytes(32).toString('base64')}`};
}
type CheckpointOptions = {maxEntries?: number; maxBytes?: number};
const optionsSchema = z.object({
  path: z.string().min(1).transform(path => resolve(path)).optional(),
  maxEntries: z.number().int().positive().default(512),
  maxBytes: z.number().int().positive().default(256 * 1024),
});
const stateSchema = z.strictObject({version: z.literal(1), identities: z.array(z.tuple([z.string().min(1), webhookIdentitySchema]))});

function encodeState(value: unknown, maxBytes: number): string {
  let text: string | undefined;
  try { text = JSON.stringify(value); }
  catch { throw new EventsClientError(ErrorCode.InvalidState, 'MCP Events state must contain JSON values'); }
  if (text === undefined) throw new EventsClientError(ErrorCode.InvalidState, 'MCP Events state must contain JSON values');
  if (Buffer.byteLength(text) > maxBytes) throw limitExceeded('maxBytes', maxBytes);
  return text;
}

function readState<T>(path: string | undefined, empty: T, schema: z.ZodType<T>, maxBytes: number): T {
  if (path === undefined) return empty;
  let fd: number;
  try { fd = openSync(path, 'r'); }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return empty;
    throw new EventsClientError(ErrorCode.StateReadFailed, 'Could not read MCP Events state', {cause: error, details: {path}});
  }
  try {
    const buffer = Buffer.alloc(Math.min(8192, maxBytes + 1));
    const chunks: Buffer[] = [];
    let bytes = 0;
    while (bytes <= maxBytes) {
      const read = readSync(fd, buffer, 0, Math.min(buffer.length, maxBytes + 1 - bytes), null);
      if (read === 0) break;
      bytes += read;
      if (bytes > maxBytes) throw limitExceeded('maxBytes', maxBytes);
      chunks.push(Buffer.from(buffer.subarray(0, read)));
    }
    const raw = Buffer.concat(chunks);
    if (!isUtf8(raw)) throw new EventsClientError(ErrorCode.InvalidState, 'MCP Events state must be UTF-8 JSON');
    try { return schema.parse(JSON.parse(raw.toString('utf8'))); }
    catch { throw new EventsClientError(ErrorCode.InvalidState, 'Invalid or unsupported MCP Events state'); }
  } catch (error) {
    if (error instanceof EventsClientError) throw error;
    throw new EventsClientError(ErrorCode.StateReadFailed, 'Could not read MCP Events state', {cause: error, details: {path}});
  } finally { closeSync(fd); }
}

function writeState(path: string | undefined, text: string) {
  if (path === undefined) return;
  const directory = dirname(path);
  const temporary = `${path}.${randomUUID()}.tmp`;
  let created = false;
  let replaced = false;
  try {
    mkdirSync(directory, {recursive: true, mode: 0o700});
    const fd = openSync(temporary, 'wx', 0o600);
    created = true;
    try { writeFileSync(fd, text); fsyncSync(fd); }
    finally { closeSync(fd); }
    renameSync(temporary, path);
    created = false;
    replaced = true;
    // Windows does not support opening a directory for fsync.
    if (process.platform !== 'win32') {
      const directoryFd = openSync(directory, 'r');
      try { fsyncSync(directoryFd); } finally { closeSync(directoryFd); }
    }
  } catch (error) {
    const message = replaced
      ? 'MCP Events state was replaced but could not be synced; reopen the store before writing again'
      : 'Could not save MCP Events state';
    throw new EventsClientError(ErrorCode.StateWriteFailed, message, {cause: error, details: {path, replaced}});
  } finally {
    if (created) {
      try { unlinkSync(temporary); }
      catch { /* Preserve the write failure if temporary-file cleanup also fails. */ }
    }
  }
}

export class WebhookIdentities {
  private readonly options: z.output<typeof optionsSchema>;
  private values: Map<string, WebhookIdentity>;
  private writeError?: EventsClientError;
  constructor(path?: string, options: CheckpointOptions = {}) {
    const parsed = optionsSchema.safeParse({...options, path});
    if (!parsed.success) throw new EventsClientError(ErrorCode.InvalidOptions, 'Invalid webhook identity storage options');
    this.options = parsed.data;
    const state = readState(this.options.path, {version: 1, identities: []}, stateSchema, this.options.maxBytes);
    this.values = new Map(state.identities);
    if (this.values.size !== state.identities.length) throw new EventsClientError(ErrorCode.InvalidState, 'Duplicate stored webhook identity');
    this.check(this.values);
    encodeState({version: 1, identities: [...this.values]}, this.options.maxBytes);
  }
  get(key: string): WebhookIdentity | undefined {
    const identity = this.values.get(key);
    return identity && {...identity};
  }
  toMemory(): WebhookIdentities {
    const identities = new WebhookIdentities(undefined, this.options);
    identities.values = new Map(this.values);
    return identities;
  }
  private check(values: ReadonlyMap<string, WebhookIdentity>) {
    if (values.size > this.options.maxEntries) throw limitExceeded('maxEntries', this.options.maxEntries);
  }
  private save(values: Map<string, WebhookIdentity>) {
    this.check(values);
    const text = encodeState({version: 1, identities: [...values]}, this.options.maxBytes);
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
  ensure(key: string) {
    if (this.writeError) throw this.writeError;
    if (!key) throw new EventsClientError(ErrorCode.InvalidOptions, 'A webhook identity requires a key');
    if (this.values.has(key)) return;
    this.save(new Map([...this.values, [key, createWebhookIdentity()]]));
  }
  retain(keys: Iterable<string>) {
    if (this.writeError) throw this.writeError;
    const active = new Set(keys);
    const values = new Map([...this.values].filter(([key]) => active.has(key)));
    if (values.size !== this.values.size) this.save(values);
  }
}
