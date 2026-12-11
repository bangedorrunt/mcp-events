import { mkdtempSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { z } from "zod"
import type { DeliveryMode, PayloadMode, WatchConfig } from "./config.js"
import {
  EventsInterpreter,
  openStateStore,
  systemTimers,
  type BatchView,
  type ClientModel,
  type ClientMsg,
  type HostArms,
  type Observation,
  type ObservationDescriptor,
  type StateStore,
  type PendingItemV1,
  type TimerControl,
  type TransportEndpoint,
  type WatchPhase as FoldWatchPhase,
  type WatchStatus as FoldWatchStatus,
  type WatchRecordV1,
} from "@mcp-events/core"

export type ClientArms = {
  onDeliver?: (observation: ObservationDescriptor) => void | Promise<void>
  onCheckpoint?: (cursor: string | null) => void | Promise<void>
  onNotifyStatus?: (status: ClientModel["status"]) => void | Promise<void>
}

export type JsonValue = null | boolean | number | string | JsonValue[] | { [key: string]: JsonValue }
export type StorageJsonValue = null | boolean | number | string | readonly StorageJsonValue[] | { readonly [key: string]: StorageJsonValue }

export interface MemoryStorage {
  get(key: string): Promise<StorageJsonValue | undefined>
  set(key: string, value: StorageJsonValue): Promise<void>
  remove(key: string): Promise<void>
  scan(options: { prefix: string; after?: string; limit?: number }): Promise<{
    entries: readonly { key: string; value: StorageJsonValue }[]
    next?: string
  }>
}

export type ResolvedWatchDefinition = Omit<WatchConfig, "mode"> & {
  mode: DeliveryMode
  autoMode?: boolean | undefined
  configured?: boolean | undefined
  modeConfigured?: boolean | undefined
}
export type WatchStatus = "starting" | "active" | "retrying" | "stopped" | "failed"
export type StoreLimits = { maxPendingItems?: number; maxPendingBytes?: number; maxSeenEventIds?: number }

const definitionSchema = z.strictObject({
  id: z.string().min(1).max(128),
  server: z.string().min(1),
  name: z.string().min(1),
  arguments: z.record(z.string(), z.json()),
  mode: z.enum(["poll", "push", "webhook"]),
  autoMode: z.boolean().optional(),
  configured: z.boolean().optional(),
  modeConfigured: z.boolean().optional(),
  sessionID: z.string().min(1).optional(),
  sessionDelivery: z.enum(["queue", "steer"]),
  payload: z.enum(["hint", "full"]).optional(),
  ttlMs: z.number().int().positive().nullable().optional(),
  maxAgeMs: z.number().int().nonnegative().optional(),
  maxEvents: z.number().int().positive(),
})

export type PendingObservation = { id: string; observation: Observation }
export type BatchLease = {
  id: string
  items: readonly PendingObservation[]
  definition: ResolvedWatchDefinition
  cursor: string | null
  sessionID?: string
}

export class StateError extends Error {
  constructor(message: string, options?: ErrorOptions) { super(message, options); this.name = "StateError" }
}

export function watchStateKey(directory: string, watchID: string): string {
  // legacy key shape kept for compat; watch id is the canonical key in core
  return watchID
}

let loadMarker: {package: string; version: string; rev?: string} | undefined
export function setLoadMarker(marker: {package: string; version: string; rev?: string}): void { loadMarker = marker }

function toWatchRecord(def: ResolvedWatchDefinition, status: WatchStatus, stopped: boolean, projectDir: string, lastError?: string): WatchRecordV1 {
  return {
    id: def.id,
    server: def.server,
    name: def.name,
    arguments: def.arguments as Record<string, any>,
    mode: def.mode,
    ...(def.autoMode === undefined ? {} : { autoMode: def.autoMode }),
    ...(def.configured === undefined ? {} : { configured: def.configured }),
    ...(def.modeConfigured === undefined ? {} : { modeConfigured: def.modeConfigured }),
    ...(def.sessionID === undefined ? {} : { sessionID: def.sessionID }),
    sessionDelivery: def.sessionDelivery,
    ...(def.payload === undefined ? {} : { payload: def.payload }),
    ...(def.ttlMs === undefined ? {} : { ttlMs: def.ttlMs }),
    ...(def.maxAgeMs === undefined ? {} : { maxAgeMs: def.maxAgeMs }),
    ...(def.maxEvents === undefined ? {} : { maxEvents: def.maxEvents }),
    phase: stopped ? "stopped" : "active",
    status,
    ...(lastError ? { lastError } : {}),
    ...(projectDir ? { directory: projectDir } as any : {}),
  } as WatchRecordV1
}

function fromWatchRecord(r: WatchRecordV1): { definition: ResolvedWatchDefinition; status: WatchStatus; stopped: boolean; lastError?: string } {
  const definition: ResolvedWatchDefinition = {
    id: r.id, server: r.server, name: r.name, arguments: r.arguments as any, mode: r.mode as DeliveryMode,
    sessionDelivery: (r.sessionDelivery ?? "queue") as "queue" | "steer",
    maxEvents: r.maxEvents ?? 100,
    ...(r.autoMode === undefined ? {} : { autoMode: r.autoMode }),
    ...(r.configured === undefined ? {} : { configured: r.configured }),
    ...(r.modeConfigured === undefined ? {} : { modeConfigured: r.modeConfigured }),
    ...(r.sessionID === undefined ? {} : { sessionID: r.sessionID }),
    ...(r.payload === undefined ? {} : { payload: r.payload }),
    ...(r.ttlMs === undefined ? {} : { ttlMs: r.ttlMs }),
    ...(r.maxAgeMs === undefined ? {} : { maxAgeMs: r.maxAgeMs }),
  }
  const stopped = r.phase === "stopped"
  return { definition, status: r.status as WatchStatus, stopped, ...(r.lastError ? { lastError: r.lastError } : {}) }
}

const testStores = new Map<string, { store: StateStore; dir: string }>()
/** Test-only: clear the in-memory fallback registry used when no stateDir is passed. */
export function __resetWatchStoreRegistry(): void { testStores.clear() }

export class WatchStore {
  private definitionValue: ResolvedWatchDefinition
  private runState: 'starting' | 'active' | 'retrying' | 'failed' | 'stopped-user' | 'stopped-transport'
  private lastErrorValue: string | undefined
  private lastClientFailureValue: string | undefined
  private tail: Promise<void> = Promise.resolve()
  private lastGapCursor: string | null | undefined = undefined
  private interp: EventsInterpreter | null = null
  private closedValue = false
  private pendingRespond: ((batch: BatchView | undefined) => void) | null = null
  private readonly timers: TimerControl = systemTimers()
  private readonly ownerValue: string

  private constructor(
    private readonly store: StateStore,
    private readonly key: string,
    private readonly projectDir: string,
    private readonly stateDirectory: string,
    record: WatchRecordV1,
  ) {
    const parsed = fromWatchRecord(record)
    this.definitionValue = parsed.definition
    this.runState = parsed.stopped ? 'stopped-user' : parsed.status === 'stopped' ? 'stopped-transport' : parsed.status
    this.lastErrorValue = parsed.lastError
    // Claim owner: per watch and per process, so a restarted bridge never
    // mistakes a dead process's claim for its own live one.
    this.ownerValue = `opencode:${process.pid}:${this.definitionValue.id}`
  }

  static async openShared(storeDir: string, limits: StoreLimits = {}): Promise<StateStore> {
    const store = openStateStore({ storeDir, adapter: "opencode", limits: { maxSeenIds: limits.maxSeenEventIds ?? 4096, maxPendingItems: limits.maxPendingItems ?? 100, maxPendingBytes: limits.maxPendingBytes ?? 256 * 1024 } })
    await store.initialize()
    if (loadMarker) {
      try {
        await store.writeLoadMarker({ package: loadMarker.package, version: loadMarker.version, ...(loadMarker.rev ? { rev: loadMarker.rev } : {}), pid: process.pid, ppid: process.ppid, startedAt: new Date().toISOString() } as any)
      } catch {}
    }
    return store
  }

  static async create(
    storage: MemoryStorage,
    key: string,
    directory: string,
    definition: ResolvedWatchDefinition,
    storeLimits: StoreLimits,
    stateDirectory?: string,
    shared?: StateStore,
  ): Promise<WatchStore> {
    const parsed = definitionSchema.safeParse(definition)
    if (!parsed.success) throw new StateError("Invalid watch definition", { cause: parsed.error })
    if (shared === undefined && stateDirectory === undefined) {
      if (testStores.has(key)) throw new StateError(`Watch state already exists for ${key}`)
      const dir = mkdtempSync(join(tmpdir(), "oc-mcp-test-"))
      const store = await WatchStore.openShared(dir, storeLimits)
      const rec = toWatchRecord(parsed.data, "starting", false, directory)
      await store.saveWatch(rec)
      testStores.set(key, { store, dir })
      return new WatchStore(store, key, directory, dir, rec)
    }
    const store = shared ?? await WatchStore.openShared(stateDirectory ?? directory, storeLimits)
    const existing = store.readWatches().watches.find(w => w.id === parsed.data.id)
    if (existing) throw new StateError(`Watch state already exists for ${key}`)
    const rec = toWatchRecord(parsed.data, "starting", false, directory)
    await store.saveWatch(rec)
    return new WatchStore(store, key, directory, stateDirectory ?? directory, rec)
  }

  static async load(
    storage: MemoryStorage,
    key: string,
    storeLimits: StoreLimits,
    stateDirectory?: string,
    shared?: StateStore,
    projectDir?: string,
  ): Promise<WatchStore | undefined> {
    if (shared === undefined && stateDirectory === undefined) {
      const entry = testStores.get(key)
      if (!entry) return undefined
      const rec = entry.store.readWatches().watches.find(w => w.id === key)
      if (!rec) return undefined
      return new WatchStore(entry.store, key, (rec as any).directory ?? projectDir ?? '', entry.dir, rec)
    }
    const dir = stateDirectory ?? undefined
    const store = shared ?? (dir ? await WatchStore.openShared(dir, storeLimits) : undefined)
    if (!store) return undefined
    const rec = store.readWatches().watches.find(w => w.id === key)
    if (!rec) return undefined
    return new WatchStore(store, key, (rec as any).directory ?? projectDir ?? dir ?? '', dir ?? projectDir ?? '', rec)
  }

  get directory(): string { return this.stateDirectory }
  get projectDirectory(): string { return this.projectDir }
  get definition(): ResolvedWatchDefinition { return this.definitionValue }
  get cursor(): string | null { return this.store.getCursor(this.definitionValue.id) }
  get sessionID(): string | undefined { return this.definitionValue.sessionID }
  /** User-stopped watches stay stopped until an explicit restart. A transport
   * stop (status stopped without a user stop) is a different state. */
  get stopped(): boolean { return this.runState === 'stopped-user' }
  get status(): WatchStatus {
    return this.runState === 'stopped-user' || this.runState === 'stopped-transport' ? 'stopped' : this.runState
  }
  get lastError(): string | undefined { return this.lastErrorValue }
  get pendingCount(): number { return this.store.readPending().items.filter(i => i.watchKey === this.definitionValue.id).length }
  snapshot(): readonly PendingObservation[] {
    return this.store.readPending().items.filter(i => i.watchKey === this.definitionValue.id).map(i => ({ id: i.id, observation: i.observation as any }))
  }

  private async serialize<T>(fn: () => Promise<T>): Promise<T> {
    const run = this.tail.then(fn, fn)
    this.tail = run.then(() => undefined, () => undefined)
    return run
  }

  private userStopped(): boolean {
    return this.runState === 'stopped-user'
  }

  private async persistRecord(): Promise<void> {
    await this.store.saveWatch(toWatchRecord(this.definitionValue, this.status, this.userStopped(), this.projectDir, this.lastErrorValue))
  }

  async accept(observation: Observation): Promise<void> {
    await this.serialize(async () => {
      if (observation.type === "status") return
      if (observation.type === "gap" && this.lastGapCursor === observation.cursor) return
      const id = observation.type === "event" ? `event:${observation.event.eventId}` : `gap:${observation.cursor ?? "none"}`
      const res = await this.store.storeBeforeAck({
        watchKey: this.definitionValue.id,
        observation: observation as any,
        // No cursor here: cursor ownership stays with the checkpoint path,
        // which the manager defers while a batch is pending. Advancing the
        // received watermark on store would mark events delivered early.
        ...(observation.type === "event" ? { seenEventId: observation.event.eventId } : {}),
      })
      if (observation.type === "gap") this.lastGapCursor = observation.cursor
      void res; void id
    })
  }

  async setCursor(cursor: string | null): Promise<void> {
    await this.serialize(async () => { await this.store.setCursor(this.definitionValue.id, cursor) })
  }

  /** Client-loop arms: the manager drives the watch through the fold and
   * delivers fold-ordered observations here. Set before the runner starts. */
  private clientArms: ClientArms = {}

  setClientArms(arms: ClientArms): void {
    this.clientArms = arms
  }

  /** The watch's fold interpreter (delivery slot doubles as the client slot
   * owner: one interpreter per watch, watch id as the client slot id). */
  async supervisor(): Promise<EventsInterpreter | null> {
    return this.interpOrNull()
  }

  async dispatchClient(msg: ClientMsg): Promise<void> {
    if (msg.type === "failed") this.lastClientFailureValue = msg.error
    const interp = await this.interpOrNull()
    if (!interp) return
    await interp.dispatchClient(this.definitionValue.id, msg)
  }

  get clientFailure(): string | undefined { return this.lastClientFailureValue }

  async clientSettled(): Promise<ClientModel | undefined> {
    const interp = await this.interpOrNull()
    if (!interp) return undefined
    return interp.clientSettled(this.definitionValue.id)
  }

  async attachTransport(endpoint: TransportEndpoint): Promise<void> {
    const interp = await this.interpOrNull()
    if (interp) interp.attachTransport(this.definitionValue.id, endpoint)
  }

  detachTransport(): void {
    this.interp?.detachTransport(this.definitionValue.id)
  }

  /** Claim owner: per watch and per process, so a restarted bridge never
   * mistakes a dead process's claim for its own live one. */
  private owner(): string {
    return this.ownerValue
  }

  private async interpOrNull(): Promise<EventsInterpreter | null> {
    if (this.closedValue) return null
    const arms: HostArms = {
      notifyText: () => {},
      notifyStatus: status => {
        return this.clientArms.onNotifyStatus?.(status)
      },
      respondBatch: view => {
        const pending = this.pendingRespond
        this.pendingRespond = null
        pending?.(view)
      },
      respondEmpty: () => {
        const pending = this.pendingRespond
        this.pendingRespond = null
        pending?.(undefined)
      },
      persistPhase: (_watchId: string, _phase: FoldWatchPhase, _status: FoldWatchStatus) => {},
      clientStart: (_watchId: string) => {},
      clientStop: (_watchId: string) => {},
      transportFetchPage: (_cursor: string | null) => {},
      transportOpenStream: (_cursor: string | null) => {},
      deliverObservation: observation => this.clientArms.onDeliver?.(observation),
      checkpointWrite: cursor => this.clientArms.onCheckpoint?.(cursor),
    }
    if (!this.interp) {
      this.interp = new EventsInterpreter({
        store: this.store,
        arms,
        owner: this.owner(),
        timers: this.timers,
      })
      try {
        await this.interp.start()
      } catch {
        this.interp = null
        return null
      }
    }
    return this.closedValue ? null : this.interp
  }

  /** Adopt live own claims the fold hasn't seen (reload/crash recovery) by
   * feeding them as stored items under their existing claim ids; the next
   * serve probes them fenced and dead claims converge out. */
  private async adoptOutstanding(interp: EventsInterpreter): Promise<void> {
    const model = interp.deliveryModel
    if (model.kind !== 'open') return
    if (model.held.length > 0 || model.offer.kind !== 'none' || model.handedOff.length > 0 || model.pendingServe !== null) return
    const inflight = (this.store.readPending().inflight ?? []) as Array<{id: string; owner: string; itemIds: readonly string[]}>
    const mine = inflight.filter(c => c.owner === this.owner())
    if (mine.length === 0) return
    const byId = new Map(this.store.readPending().items.filter(i => i.watchKey === this.definitionValue.id).map(i => [i.id, i] as const))
    for (const claim of mine) {
      const items = claim.itemIds.map(id => byId.get(id as string)).filter((i): i is PendingItemV1 => i !== undefined)
      if (items.length === 0) continue
      const descriptors = []
      for (const item of items) {
        const kind = item.observation.type === 'event' ? 'event' as const : item.observation.type === 'gap' ? 'gap' as const : undefined
        if (kind === undefined) continue
        descriptors.push({id: item.id as never, watch: item.watchKey, kind, byteLength: Buffer.byteLength(JSON.stringify(item.observation), 'utf8')})
      }
      if (descriptors.length === 0) continue
      await interp.dispatchDelivery({type: 'items.stored', items: descriptors, claimId: claim.id as never})
    }
  }

  /** One fold round trip; exactly one respond per demand. Throws when the
   * fold reports the store unavailable, so the manager surfaces a diagnostic
   * instead of spinning silently on an empty inbox. */
  private async roundTripDrain(): Promise<BatchView | undefined> {
    const interp = await this.interpOrNull()
    if (!interp) return undefined
    await this.adoptOutstanding(interp)
    let settled: BatchView | undefined
    let responded = false
    this.pendingRespond = batch => {
      settled = batch
      responded = true
    }
    try {
      await interp.dispatchDelivery({type: 'drain.requested', maxEvents: 100, maxBytes: 8 * 1024 * 1024, watchKey: this.definitionValue.id})
    } finally {
      this.pendingRespond = null
    }
    if (!responded) return undefined
    const model = interp.deliveryModel
    if (model.kind === 'open' && model.persistence.kind === 'degraded') {
      throw new StateError('Event store unavailable, delivery degraded')
    }
    return settled
  }

  private materialize(view: BatchView): {id: string; items: readonly PendingObservation[]} | undefined {
    const byId = new Map(this.store.readPending().items.map(i => [i.id, i] as const))
    const items: PendingObservation[] = []
    for (const id of view.itemIds.map(String)) {
      const found = byId.get(id)
      if (!found) return undefined
      items.push({id: found.id, observation: found.observation as any})
    }
    if (items.length === 0) return undefined
    return {id: view.batchId, items}
  }

  async beginBatch(): Promise<BatchLease | undefined> {
    return this.serialize(async () => {
      const interp = await this.interpOrNull()
      if (!interp) return undefined
      // Re-serve an unacked batch instead of claiming anew: a second
      // beginBatch while one is in flight returns the same lease.
      const model = interp.deliveryModel
      if (model.kind !== 'open') return undefined
      if (model.handedOff.length > 0) {
        const memo = model.handedOff[model.handedOff.length - 1]!
        const lease = this.materialize(memo)
        if (lease) return {...lease, definition: this.definitionValue, cursor: this.store.getCursor(this.definitionValue.id), ...(this.claimSession(memo.claims) ?? {})}
      }
      const view = await this.roundTripDrain()
      if (!view) return undefined
      const lease = this.materialize(view)
      if (!lease) return undefined
      return {...lease, definition: this.definitionValue, cursor: this.store.getCursor(this.definitionValue.id), ...(this.claimSession(view.claims) ?? {})}
    })
  }

  /** Session binding stamped on the serving claim, if any. */
  private claimSession(claims: ReadonlyArray<{claimId: unknown}>): {sessionID: string} | undefined {
    const inflight = (this.store.readPending().inflight ?? []) as Array<{id: unknown; sessionID?: string}>
    for (const claim of claims) {
      const found = inflight.find(c => c.id === claim.claimId)
      if (found?.sessionID !== undefined) return {sessionID: found.sessionID}
    }
    return undefined
  }

  async acknowledgeBatch(id: string): Promise<void> {
    await this.serialize(async () => {
      const interp = await this.interpOrNull()
      if (!interp) throw new StateError('In-flight batch acknowledgement does not match')
      const model = interp.deliveryModel
      const known = model.kind === 'open' && model.handedOff.some(batch => batch.batchId === id)
      if (!known) throw new StateError('In-flight batch acknowledgement does not match')
      await interp.dispatchDelivery({type: 'batch.acked', batchId: id})
      const after = interp.deliveryModel
      if (after.kind === 'open' && after.persistence.kind === 'degraded') {
        throw new StateError('Event store unavailable, delivery degraded')
      }
    })
  }

  async updateDefinition(patch: Partial<Pick<ResolvedWatchDefinition, "mode" | "autoMode" | "configured" | "modeConfigured" | "sessionDelivery" | "payload" | "maxEvents" | "maxAgeMs" | "ttlMs">>): Promise<void> {
    await this.serialize(async () => {
      const parsed = definitionSchema.safeParse({ ...this.definitionValue, ...patch })
      if (!parsed.success) throw new StateError("Invalid watch update", { cause: parsed.error })
      this.definitionValue = parsed.data as ResolvedWatchDefinition
      await this.persistRecord()
    })
  }

  async bindSessionID(sessionID: string): Promise<boolean> {
    return this.serialize(async () => {
      if (this.definitionValue.sessionID !== undefined) return this.definitionValue.sessionID === sessionID
      this.definitionValue = { ...this.definitionValue, sessionID }
      await this.persistRecord()
      return true
    })
  }

  async replaceSessionID(expected: string, replacement: string): Promise<string> {
    return this.serialize(async () => {
      if (this.definitionValue.sessionID !== undefined && this.definitionValue.sessionID !== expected) return this.definitionValue.sessionID
      this.definitionValue = { ...this.definitionValue, sessionID: replacement }
      await this.persistRecord()
      return replacement
    })
  }

  async bindBatchSessionID(batchID: string, sessionID: string): Promise<boolean> {
    return this.serialize(async () => {
      const interp = await this.interpOrNull()
      const model = interp?.deliveryModel
      const batch = model?.kind === 'open' ? model.handedOff.find(b => b.batchId === batchID) : undefined
      if (!interp || !batch) throw new StateError("In-flight batch session binding does not match")
      let bound = true
      for (const claim of batch.claims) {
        bound = (await this.store.bindClaimSession(claim.claimId as string, sessionID)) && bound
      }
      return bound
    })
  }

  async destroy(): Promise<void> {
    this.closedValue = true
    this.interp?.close()
    this.interp = null
    await this.serialize(async () => { await this.store.removeWatch(this.definitionValue.id) })
  }

  async setStopped(stopped: boolean): Promise<void> {
    await this.serialize(async () => {
      if (this.userStopped() === stopped) return
      this.runState = stopped ? "stopped-user" : "starting"
      await this.persistRecord()
    })
  }

  async setStatus(status: WatchStatus, lastError?: string): Promise<void> {
    await this.serialize(async () => {
      if (status === "stopped") {
        if (!this.userStopped()) this.runState = "stopped-transport"
      } else {
        if (this.userStopped()) throw new StateError("A stopped watch cannot have a live status")
        this.runState = status
      }
      this.lastErrorValue = lastError
      await this.persistRecord()
    })
  }
}

export function payloadMode(value: PayloadMode | undefined, fallback: PayloadMode): PayloadMode {
  return value ?? fallback
}
