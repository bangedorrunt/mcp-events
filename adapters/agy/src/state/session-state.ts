import {EventsClientError, EventsClientErrorCode as ErrorCode} from '../core/errors.js';
import type {WebhookIdentity} from '../core/webhook-identities.js';
import {V1StateDir, watchKey as v1WatchKey} from '../v1-state.js';
import {Checkpoints, Inbox, type CheckpointOptions, type InboxItem, type InboxOptions} from './inbox.js';
import {WatchDefinitions, type WatchDefinition} from './watch-definitions.js';
import {WebhookIdentities} from './webhook-identities.js';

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

/** Best-effort persistence with one active writer. Omit the path to use only memory. */
export class SessionState {
  private inbox: Inbox;
  private checkpoints: Checkpoints;
  private identities: WebhookIdentities;
  private definitions = new WatchDefinitions();
  private persistence: 'memory' | 'persistent' | 'degraded';
  private persistenceWarning?: PersistenceWarning;
  private readonly onWarning?: SessionStateOptions['onWarning'];
  private readonly v1?: V1StateDir;

  constructor(path?: string, options: SessionStateOptions = {}) {
    this.inbox = new Inbox(undefined, options.inbox);
    this.checkpoints = new Checkpoints(undefined, options.checkpoints);
    this.identities = new WebhookIdentities(undefined, options.checkpoints);
    this.onWarning = options.onWarning;
    this.persistence = path === undefined ? 'memory' : 'persistent';
    if (path === undefined) return;
    let readError: EventsClientError | undefined;
    const restore = (operation: () => void) => {
      try { operation(); }
      catch (error) {
        if (!(error instanceof EventsClientError) || ![
          ErrorCode.InvalidState, ErrorCode.StateReadFailed, ErrorCode.LimitExceeded,
        ].some(code => code === error.code)) throw error;
        readError ??= error;
      }
    };
    restore(() => {
      this.inbox = new Inbox(path, options.inbox);
      this.checkpoints = new Checkpoints(`${path}.cursors.json`, options.checkpoints);
    });
    restore(() => { this.identities = new WebhookIdentities(`${path}.webhooks.json`, options.checkpoints); });
    restore(() => { this.definitions = new WatchDefinitions(`${path}.watches.json`); });
    if (readError) {
      this.degrade(readError, 'read');
      this.notify();
    }
    try {
      // v1 layout in the state directory (dirname of the base path)
      const dir = path.replace(/[\\/][^\\/]+$/, "");
      this.v1 = new V1StateDir(dir, "agy");
      this.v1.ensureLayout();
      void this.syncV1();
    } catch {
      // best-effort v1 sync
    }
  }

  get watches() { return this.definitions.list(); }
  get configuredOverrides() { return this.definitions.configuredOverrides(); }
  saveWatch(value: WatchDefinition, configuredId?: string, maxEntries?: number) {
    this.mutate(() => this.definitions.set(value, configuredId, maxEntries));
  }
  removeWatch(id: string) { this.mutate(() => this.definitions.remove(id)); }

  get mode() { return this.persistence; }
  get warning() { return this.persistenceWarning; }
  get size() { return this.inbox.size; }
  snapshot(): readonly InboxItem[] { return this.inbox.snapshot(); }
  accept(item: InboxItem) { this.mutate(() => this.inbox.accept(item)); }
  acknowledge(count: number) { this.mutate(() => this.inbox.acknowledge(count)); }
  acknowledgeRange(start: number, count: number) { this.mutate(() => this.inbox.acknowledgeRange(start, count)); }
  getCursor(key: string) { return this.checkpoints.get(key); }
  setCursor(key: string, cursor: string | null) { this.mutate(() => this.checkpoints.set(key, cursor)); }
  retainCursors(keys: Iterable<string>) {
    const active = [...keys];
    this.mutate(() => this.checkpoints.retain(active));
  }
  hasDelivered(eventId: string) { return this.checkpoints.hasDelivered(eventId); }
  markDelivered(eventId: string) { this.checkpoints.markDelivered(eventId); }
  reloadCheckpoints() { this.checkpoints.reload(); }
  lockCheckpoints(): () => void { return this.checkpoints.lock(); }
  flushCheckpoints() { this.mutate(() => this.checkpoints.flush()); }

  webhookIdentity(key: string): WebhookIdentity {
    this.mutate(() => this.identities.ensure(key));
    return this.identities.get(key)!;
  }
  setWebhookIdentity(key: string, identity: WebhookIdentity) {
    this.mutate(() => this.identities.set(key, identity));
  }
  rotateWebhookIdentity(key: string): WebhookIdentity {
    let rotated: WebhookIdentity | undefined;
    this.mutate(() => { rotated = this.identities.rotate(key); });
    return rotated ?? this.identities.get(key)!;
  }
  retainWebhookIdentities(keys: Iterable<string>) {
    const active = [...keys];
    this.mutate(() => this.identities.retain(active));
  }

  private mutate(operation: () => void) {
    try { operation(); }
    catch (error) {
      if (!(error instanceof EventsClientError) || error.code !== ErrorCode.StateWriteFailed) throw error;
      this.degrade(error, 'write');
      if (error.details?.replaced !== true) {
        try { operation(); }
        finally { this.notify(); }
      } else {
        this.notify();
      }
    }
    void this.syncV1();
  }

  private async syncV1(): Promise<void> {
    if (!this.v1) return;
    try {
      await this.v1.mutate(() => {
        const watches: Record<string, any> = {};
        for (const w of this.definitions.list()) {
          const wk = v1WatchKey(w.server, w.name, w.arguments);
          const wa = w as any;
          watches[wk] = {
            ...w,
            id: w.id ?? wk,
            server: w.server,
            name: w.name,
            arguments: w.arguments ?? {},
            mode: w.mode ?? "poll",
            sessionDelivery: wa.sessionDelivery ?? "queue",
            status: wa.status ?? (w.phase === "stopped" || w.phase === "expired" ? "stopped" : "active"),
            stopped: wa.stopped ?? (w.phase === "stopped" || w.phase === "expired"),
          };
        }
        this.v1!.writeWatches({v: 1, watches});
        const cursors: Record<string, string | null> = {};
        for (const [k, v] of this.checkpoints.entries()) cursors[k] = v;
        for (const wk of Object.keys(watches)) if (!(wk in cursors)) cursors[wk] = null;
        this.v1!.writeCursors({v: 1, cursors});
        const delivered = this.checkpoints.delivered();
        const prev = this.v1!.readSeen();
        const max = prev.max || 8192;
        const ids = [...new Set([...prev.ids, ...delivered])].slice(-max);
        this.v1!.writeSeen({v: 1, max, ids});
        const items = this.inbox.snapshot().map((it: any, i: number) => ({
          id: String(it?.id ?? it?.eventId ?? `item-${i}`),
          watchKey: String(it?.watchKey ?? it?.subscription ?? "unknown"),
          observation: it?.observation ?? it,
          accepted_at: new Date().toISOString(),
        }));
        this.v1!.writePending({v: 1, items, inflight: null});
      });
    } catch {
      // best-effort v1 sync
    }
  }

  private degrade(error: EventsClientError, operation: PersistenceWarning['operation']) {
    this.inbox = this.inbox.toMemory();
    this.checkpoints = this.checkpoints.toMemory();
    this.identities = this.identities.toMemory();
    this.definitions = this.definitions.toMemory();
    this.persistence = 'degraded';
    const reason = operation === 'read'
      ? 'MCP Events could not restore saved state. Some pending events or resume progress may be unavailable.'
      : 'MCP Events could not save state.';
    this.persistenceWarning = Object.freeze({
      code: 'PERSISTENCE_UNAVAILABLE',
      operation,
      error,
      message: `${reason} Event delivery will continue in memory for this session. New progress will not be saved; restarting may lose pending events or repeat earlier ones. Check the event state files and storage access before the next session.`,
    });
  }

  private notify() {
    try { void Promise.resolve(this.onWarning?.(this.persistenceWarning!)).catch(() => {}); }
    catch {
      // Keep the warning accessible on the state instance if the callback fails.
    }
  }
}
