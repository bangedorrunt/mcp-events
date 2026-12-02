import { randomUUID } from "node:crypto"
import { mkdtempSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { z } from "zod"
import type { DeliveryMode, PayloadMode, WatchConfig } from "./config.js"
import { openStateStore, type Observation, type StateStore, type PendingItemV1, type WatchRecordV1 } from "@mcp-events/core"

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
  private statusValue: WatchStatus
  private stoppedValue: boolean
  private lastErrorValue: string | undefined
  private tail: Promise<void> = Promise.resolve()
  private lastGapCursor: string | null | undefined = undefined

  private constructor(
    private readonly store: StateStore,
    private readonly key: string,
    private readonly projectDir: string,
    private readonly stateDirectory: string,
    record: WatchRecordV1,
  ) {
    const parsed = fromWatchRecord(record)
    this.definitionValue = parsed.definition
    this.statusValue = parsed.status
    this.stoppedValue = parsed.stopped
    this.lastErrorValue = parsed.lastError
  }

  static async openShared(stateDir: string, limits: StoreLimits = {}): Promise<StateStore> {
    const store = openStateStore({ seatDir: stateDir, adapter: "opencode", limits: { maxSeenIds: limits.maxSeenEventIds ?? 4096, maxPendingItems: limits.maxPendingItems ?? 100, maxPendingBytes: limits.maxPendingBytes ?? 256 * 1024 } })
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
  get stopped(): boolean { return this.stoppedValue }
  get status(): WatchStatus { return this.statusValue }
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

  private async persistRecord(): Promise<void> {
    await this.store.saveWatch(toWatchRecord(this.definitionValue, this.statusValue, this.stoppedValue, this.projectDir, this.lastErrorValue))
  }

  async accept(observation: Observation): Promise<void> {
    await this.serialize(async () => {
      if (observation.type === "status") return
      if (observation.type === "gap" && this.lastGapCursor === observation.cursor) return
      const id = observation.type === "event" ? `event:${observation.event.eventId}` : `gap:${observation.cursor ?? "none"}`
      const res = await this.store.storeBeforeAck({
        watchKey: this.definitionValue.id,
        observation: observation as any,
        ...(observation.type === "event" ? { seenEventId: observation.event.eventId, ...(observation.event.cursor !== undefined ? { cursor: observation.event.cursor } : {}) } : {}),
      })
      if (observation.type === "gap") this.lastGapCursor = observation.cursor
      void res; void id
    })
  }

  async setCursor(cursor: string | null): Promise<void> {
    await this.serialize(async () => { await this.store.setCursor(this.definitionValue.id, cursor) })
  }

  async beginBatch(): Promise<BatchLease | undefined> {
    return this.serialize(async () => {
      const inflight = (this.store.readPending().inflight ?? []) as any[]
      const mine = inflight.find(c => c.owner === `opencode:${this.definitionValue.id}`)
      if (mine) {
        const byId = new Map(this.store.readPending().items.filter(i => i.watchKey === this.definitionValue.id).map(i => [i.id, i]))
        const items = mine.itemIds.map((id: string) => byId.get(id)).filter(Boolean).map((i: any) => ({ id: i.id, observation: i.observation }))
        return { id: mine.id, items, definition: this.definitionValue, cursor: this.store.getCursor(this.definitionValue.id), ...(mine.sessionID ? { sessionID: mine.sessionID } : {}) }
      }
      const items = await this.store.claimPending({ owner: `opencode:${this.definitionValue.id}`, max: 100, watchKey: this.definitionValue.id })
      if (items.length === 0) return undefined
      const claim = (this.store.readPending().inflight ?? []).find((c: any) => c.owner === `opencode:${this.definitionValue.id}`)
      return { id: claim?.id ?? `claim-${randomUUID()}`, items: items.map(i => ({ id: i.id, observation: i.observation as any })), definition: this.definitionValue, cursor: this.store.getCursor(this.definitionValue.id), ...(claim?.sessionID ? { sessionID: claim.sessionID } : {}) }
    })
  }

  async acknowledgeBatch(id: string): Promise<void> {
    await this.serialize(async () => {
      const claim = (this.store.readPending().inflight ?? []).find((c: any) => c.id === id && c.owner === `opencode:${this.definitionValue.id}`)
      if (!claim) throw new StateError("In-flight batch acknowledgement does not match")
      await this.store.acknowledgePending(claim.itemIds)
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
      const pending = this.store.readPending() as any
      const inflight = (pending.inflight ?? []) as any[]
      const idx = inflight.findIndex((c: any) => c.id === batchID)
      if (idx < 0) throw new StateError("In-flight batch session binding does not match")
      if (inflight[idx].sessionID !== undefined) return inflight[idx].sessionID === sessionID
      inflight[idx] = { ...inflight[idx], sessionID }
      // write pending with updated inflight through core? core has no direct inflight setter; hack: save via write pending file not exposed.
      // We'll store sessionID in watch definition as fallback and also in memory by reloading.
      // Better: use acknowledgePending not suitable. Instead persist by writing pending directly via store internal path is not possible.
      // For now, keep in-memory via definition isn't right. We'll need to extend core or work around.
      // Workaround: re-write pending.json through a cheap helper.
      await this.writeInflightSessionID(batchID, sessionID)
      return true
    })
  }

  private async writeInflightSessionID(batchID: string, sessionID: string): Promise<void> {
    const paths = (this.store as any).paths
    if (!paths) return
    const { readFileSync, writeFileSync, renameSync, openSync, closeSync, fsyncSync } = await import("node:fs")
    const { randomUUID } = await import("node:crypto")
    const release = await this.store.lockCheckpoints()
    try {
      const raw = JSON.parse(readFileSync(paths.pending, "utf8"))
      const inflight = Array.isArray(raw.inflight) ? raw.inflight : (raw.inflight ? [raw.inflight] : [])
      const idx = inflight.findIndex((c: any) => c.id === batchID)
      if (idx >= 0) {
        inflight[idx].sessionID = sessionID
        raw.inflight = inflight
        const tmp = `${paths.pending}.${randomUUID()}.tmp`
        const fd = openSync(tmp, "w", 0o644)
        try { writeFileSync(fd, JSON.stringify(raw) + "\n"); fsyncSync(fd) } finally { closeSync(fd) }
        renameSync(tmp, paths.pending)
      }
    } finally {
      release()
    }
    await this.store.reloadCheckpoints().catch(() => {})
  }

  async destroy(): Promise<void> {
    await this.serialize(async () => { await this.store.removeWatch(this.definitionValue.id) })
  }

  async setStopped(stopped: boolean): Promise<void> {
    await this.serialize(async () => {
      if (this.stoppedValue === stopped) return
      this.stoppedValue = stopped
      this.statusValue = stopped ? "stopped" : "starting"
      await this.persistRecord()
    })
  }

  async setStatus(status: WatchStatus, lastError?: string): Promise<void> {
    await this.serialize(async () => {
      if (this.stoppedValue && status !== "stopped") throw new StateError("A stopped watch cannot have a live status")
      this.statusValue = status
      this.lastErrorValue = lastError
      await this.persistRecord()
    })
  }
}

export function payloadMode(value: PayloadMode | undefined, fallback: PayloadMode): PayloadMode {
  return value ?? fallback
}
