import {mkdirSync} from 'node:fs';
import {join} from 'node:path';
import {
  EventsClientError, EventsClientErrorCode as ErrorCode,
  WebhookIdentities, openStateStore, pluginLoadMarker, statePaths, writeJsonFileAtomic,
  type Observation, type StateStore, type PendingItemV1, type WatchRecordV1,
} from '@mcp-events/core';

import type {WatchDefinition} from './watch-definitions.js';

export type {WatchDefinition};
export type InboxItem = {server: string; watch: string; observation: Observation};
export type InboxOptions = {maxItems?: number; maxBytes?: number};
export type CheckpointOptions = {maxEntries?: number; maxBytes?: number};
export type PersistenceWarning = Readonly<{
  code: 'PERSISTENCE_UNAVAILABLE';
  operation: 'read' | 'write';
  message: string;
  error: EventsClientError;
}>;
export type SessionStateOptions = {
  inbox?: InboxOptions;
  checkpoints?: CheckpointOptions;
  onWarning?: (warning: PersistenceWarning) => void | Promise<void>;
};

type StoredInbox = {server: string; watch: string; observation: any};
function toInboxItem(item: PendingItemV1): InboxItem {
  const obs: any = item.observation;
  if (obs && typeof obs.server === 'string' && typeof obs.watch === 'string' && 'observation' in obs) {
    return {server: obs.server, watch: obs.watch, observation: obs.observation as Observation};
  }
  return {server: item.watchKey, watch: item.watchKey, observation: obs as Observation};
}
function toStored(item: InboxItem): StoredInbox { return {server: item.server, watch: item.watch, observation: item.observation}; }

export class SessionState {
  private store?: StateStore;
  private identities: WebhookIdentities;
  private persistence: 'memory' | 'persistent' | 'degraded';
  private persistenceWarning?: PersistenceWarning;
  private readonly onWarning?: SessionStateOptions['onWarning'];
  private readonly stateDir?: string;
  private readonly maxItems: number;
  private memPending: InboxItem[] = [];
  private memCursors = new Map<string, string>();
  private memWatches = new Map<string, WatchDefinition>();
  private memOverrides: Record<string, string> = {};
  private memSeen = new Set<string>();
  private initialized = false;
  private initPromise?: Promise<void>;

  constructor(stateDir?: string, options: SessionStateOptions = {}) {
    this.onWarning = options.onWarning;
    this.maxItems = options.inbox?.maxItems ?? 100;
    this.identities = new WebhookIdentities(undefined, options.checkpoints);
    this.persistence = stateDir === undefined ? 'memory' : 'persistent';
    this.stateDir = stateDir;
  }

  async initialize(): Promise<void> {
    if (this.initialized) return;
    if (this.initPromise) return this.initPromise;
    this.initPromise = this.doInitialize();
    await this.initPromise;
  }
  private async doInitialize(): Promise<void> {
    this.initialized = true;
    if (!this.stateDir) return;
    try {
      mkdirSync(this.stateDir, {recursive: true, mode: 0o755});
      this.store = openStateStore({stateDir: this.stateDir, adapter: 'claude'});
      await this.store.initialize();
      this.identities = new WebhookIdentities(join(this.stateDir, 'webhook-identities.json'));
      this.loadCache();
      await this.stamp();
    } catch (error) {
      const e = error instanceof EventsClientError ? error
        : new EventsClientError(ErrorCode.StateReadFailed, 'Could not open MCP Events state', {cause: error});
      this.degrade(e, 'read');
    }
  }

  private loadCache() {
    if (!this.store) return;
    const watches = this.store.readWatches();
    this.memWatches.clear();
    for (const w of watches.watches) this.memWatches.set(w.id, w as unknown as WatchDefinition);
    this.memOverrides = {...(watches.overrides ?? {})};
    const cursors = this.store.readCursors();
    this.memCursors = new Map(Object.entries(cursors.cursors).filter(([, v]) => typeof v === 'string') as [string, string][]);
    this.memPending = this.store.readPending().items.map(toInboxItem);
    const seen = this.store.readSeen();
    this.memSeen = new Set(seen.ids);
  }

  get watches(): WatchDefinition[] { return [...this.memWatches.values()].map(w => ({...w})); }
  get configuredOverrides(): Record<string, string> { return {...this.memOverrides}; }

  async saveWatch(value: WatchDefinition, configuredId?: string, _maxEntries?: number): Promise<void> {
    await this.initialize();
    this.memWatches.set(value.id, {...value});
    if (configuredId) this.memOverrides[configuredId] = value.id;
    if (!this.store || this.persistence === 'degraded') return;
    try {
      await this.store.saveWatch(value as unknown as WatchRecordV1);
      await this.persistWatchesFile();
      await this.stamp();
    } catch (error) { this.handleWrite(error); }
  }

  private async persistWatchesFile(): Promise<void> {
    if (!this.store || !this.stateDir) return;
    const paths = statePaths(this.stateDir);
    writeJsonFileAtomic(paths.watches, {v: 1, watches: [...this.memWatches.values()], overrides: this.memOverrides} as any);
  }

  async removeWatch(id: string): Promise<void> {
    await this.initialize();
    this.memWatches.delete(id);
    for (const [k, v] of Object.entries(this.memOverrides)) if (v === id) delete this.memOverrides[k];
    if (!this.store || this.persistence === 'degraded') return;
    try {
      await this.store.removeWatch(id);
      await this.persistWatchesFile();
      await this.stamp();
    } catch (error) { this.handleWrite(error); }
  }

  get mode() { return this.persistence; }
  get warning() { return this.persistenceWarning; }
  get size() { return this.memPending.length; }
  snapshot(): readonly InboxItem[] { return this.memPending.map(i => ({server: i.server, watch: i.watch, observation: i.observation})); }

  async accept(item: InboxItem): Promise<void> {
    await this.initialize();
    const obs: any = item.observation;
    const eventId = obs?.type === 'event' ? obs.event?.eventId as string | undefined : undefined;
    if (eventId && this.memSeen.has(eventId)) {
      // True duplicate if already seen and not pending; requeue if seen but acked from pending.
      const pendingHas = this.memPending.some(p => (p.observation as any)?.event?.eventId === eventId);
      if (pendingHas) return;
      // requeue of acked-but-seen item: add back to pending
      this.memPending.push({server: item.server, watch: item.watch, observation: item.observation});
      await this.persistPending();
      return;
    }
    if (this.memPending.length >= this.maxItems) throw new EventsClientError(ErrorCode.LimitExceeded, `Limit exceeded: maxItems ${this.maxItems}`);
    if (!this.store || this.persistence === 'degraded') {
      if (eventId) this.memSeen.add(eventId);
      this.memPending.push({server: item.server, watch: item.watch, observation: item.observation});
      return;
    }
    try {
      const result = await this.store.storeBeforeAck({
        watchKey: item.watch,
        observation: toStored(item) as any,
        seenEventId: eventId,
      });
      if (result.duplicate) {
        if (eventId) this.memSeen.add(eventId);
        const pendingHas = this.memPending.some(p => (p.observation as any)?.event?.eventId === eventId);
        if (eventId && !pendingHas) {
          this.memPending.push({server: item.server, watch: item.watch, observation: item.observation});
          await this.persistPending();
        }
        return;
      }
      if (eventId) this.memSeen.add(eventId);
      this.memPending.push({server: item.server, watch: item.watch, observation: item.observation});
      await this.stamp();
    } catch (error) { this.handleWrite(error); }
  }

  private async persistPending(): Promise<void> {
    if (!this.store || !this.stateDir) return;
    const paths = statePaths(this.stateDir);
    const existing = this.store.readPending();
    const inflight = existing.inflight ? {inflight: existing.inflight} : {};
    const items = this.memPending.map((item, i) => ({
      id: (item.observation as any)?.type === 'event' ? `event:${(item.observation as any).event.eventId}` : `obs:${i}:${Date.now()}`,
      watchKey: item.watch,
      observation: toStored(item),
      enqueuedAt: new Date().toISOString(),
    }));
    writeJsonFileAtomic(paths.pending, {v: 1, items, ...inflight} as any);
  }

  async acknowledge(count: number): Promise<void> {
    await this.initialize();
    if (!Number.isInteger(count) || count < 0 || count > this.memPending.length) {
      throw new EventsClientError(ErrorCode.InvalidOptions, 'Inbox acknowledgement must be a valid prefix count');
    }
    if (count === 0) return;
    this.memPending.splice(0, count);
    if (!this.store || this.persistence === 'degraded') return;
    try {
      const pending = this.store.readPending();
      const ids = pending.items.slice(0, count).map(i => i.id);
      if (ids.length) await this.store.acknowledgePending(ids);
      await this.stamp();
    } catch (error) { this.handleWrite(error); }
  }

  async rewrite(keep: InboxItem[], drop: number): Promise<void> {
    await this.initialize();
    if (!Number.isInteger(drop) || drop < 0 || drop > this.memPending.length) {
      throw new EventsClientError(ErrorCode.InvalidOptions, 'Inbox rewrite must drop a valid prefix count');
    }
    this.memPending = keep.map(i => ({server: i.server, watch: i.watch, observation: i.observation}));
    if (!this.store || this.persistence === 'degraded') return;
    try {
      const pending = this.store.readPending();
      const allIds = pending.items.map(i => i.id);
      if (allIds.length) await this.store.acknowledgePending(allIds);
      await this.persistPending();
      const paths = statePaths(this.stateDir!);
      const {readJsonFile} = await import('@mcp-events/core');
      const next = readJsonFile(paths.pending, {parse: (r: any) => r});
      (this.store as any).pending = next ?? {v: 1, items: []};
      await this.stamp();
    } catch (error) { this.handleWrite(error); }
  }

  getCursor(key: string): string | null { return this.memCursors.get(key) ?? null; }
  async setCursor(key: string, cursor: string | null): Promise<void> {
    await this.initialize();
    if (cursor === null) this.memCursors.delete(key); else this.memCursors.set(key, cursor);
    if (!this.store || this.persistence === 'degraded') return;
    try { await this.store.setCursor(key, cursor); await this.stamp(); }
    catch (error) { this.handleWrite(error); }
  }
  async retainCursors(keys: Iterable<string>): Promise<void> {
    await this.initialize();
    const active = new Set(keys);
    for (const k of [...this.memCursors.keys()]) if (!active.has(k)) this.memCursors.delete(k);
    if (!this.store || this.persistence === 'degraded') return;
    try { await this.store.retainCursors(active); await this.stamp(); }
    catch (error) { this.handleWrite(error); }
  }

  webhookIdentity(key: string) {
    try { this.identities.ensure(key); } catch (error) { this.handleWrite(error); }
    return this.identities.get(key)!;
  }
  async retainWebhookIdentities(keys: Iterable<string>): Promise<void> {
    await this.initialize();
    try { this.identities.retain(keys); await this.stamp(); } catch (error) { this.handleWrite(error); }
  }

  private async stamp() {
    if (!this.store || this.persistence !== 'persistent') return;
    try { await this.store.writeLoadMarker(pluginLoadMarker() as any); } catch {}
  }

  private handleWrite(error: unknown) {
    if (!(error instanceof EventsClientError) || error.code !== ErrorCode.StateWriteFailed) throw error;
    this.degrade(error, 'write');
  }

  private degrade(error: EventsClientError, operation: PersistenceWarning['operation']) {
    this.store = undefined;
    this.persistence = 'degraded';
    const reason = operation === 'read'
      ? 'MCP Events could not restore saved state. Some pending events or resume progress may be unavailable.'
      : 'MCP Events could not save state.';
    this.persistenceWarning = Object.freeze({
      code: 'PERSISTENCE_UNAVAILABLE', operation, error,
      message: `${reason} Event delivery will continue in memory for this session. New progress will not be saved; restarting may lose pending events or repeat earlier ones. Check the event state files and storage access before the next session.`,
    });
    try { void Promise.resolve(this.onWarning?.(this.persistenceWarning)).catch(() => {}); } catch {}
  }
}
