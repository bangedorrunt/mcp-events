import { createHash } from "node:crypto"
import { mkdirSync, renameSync, writeFileSync } from "node:fs"
import { join } from "node:path"
import { z } from "zod"
import type { DeliveryMode, PayloadMode, WatchConfig } from "./config.js"
import type { Observation } from "./core/client.js"
import { writeLoadMarker, type LoadMarker } from "./load-marker.js"
import { V1StateDir, watchKey as v1WatchKey } from "./v1-state.js"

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

const occurrenceSchema = z.strictObject({
  eventId: z.string().min(1),
  name: z.string().min(1),
  timestamp: z.string().min(1),
  data: z.record(z.string(), z.json()),
  cursor: z.string().nullable().optional(),
  _meta: z.record(z.string(), z.json()).optional(),
})

const observationSchema = z.discriminatedUnion("type", [
  z.strictObject({ type: z.literal("event"), event: occurrenceSchema }),
  z.strictObject({ type: z.literal("gap"), cursor: z.string().nullable() }),
])

const pendingSchema = z.strictObject({ id: z.string().min(1), observation: observationSchema })
const inflightSchema = z.strictObject({
  id: z.string().min(1),
  itemIds: z.array(z.string().min(1)).min(1),
  definition: definitionSchema,
  cursor: z.string().nullable(),
  sessionID: z.string().min(1).optional(),
})

const stateSchema = z.strictObject({
  version: z.literal(1),
  directory: z.string().min(1),
  definition: definitionSchema,
  cursor: z.string().nullable(),
  pending: z.array(pendingSchema),
  inflight: inflightSchema.optional(),
  seen: z.array(z.string()),
  lastGapCursor: z.string().nullable().optional(),
  sessionID: z.string().min(1).optional(),
  stopped: z.boolean(),
  status: z.enum(["starting", "active", "retrying", "stopped", "failed"]),
  lastError: z.string().min(1).optional(),
})

type StoredState = z.infer<typeof stateSchema>
export type PendingObservation = z.infer<typeof pendingSchema>
export type BatchLease = {
  id: string
  items: readonly PendingObservation[]
  definition: ResolvedWatchDefinition
  cursor: string | null
  sessionID?: string
}

export class StateError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = "StateError"
  }
}

export function watchStateKey(directory: string, watchID: string): string {
  return createHash("sha256").update(`${directory}\0${watchID}`).digest("hex")
}

function limits(value: StoreLimits) {
  return {
    maxPendingItems: value.maxPendingItems ?? 100,
    maxPendingBytes: value.maxPendingBytes ?? 256 * 1024,
    maxSeenEventIds: value.maxSeenEventIds ?? 4096,
  }
}

let loadMarker: Omit<LoadMarker, "pid" | "ppid"> | undefined
export function setLoadMarker(marker: Omit<LoadMarker, "pid" | "ppid">): void {
  loadMarker = marker
}

export class WatchStore {
  private current: StoredState
  private tail: Promise<void> = Promise.resolve()
  private readonly bounds: ReturnType<typeof limits>
  private readonly v1: V1StateDir | undefined

  private constructor(
    private readonly storage: MemoryStorage,
    private readonly key: string,
    state: StoredState,
    storeLimits: StoreLimits,
    private readonly stateDirectory: string,
  ) {
    this.bounds = limits(storeLimits)
    this.check(state)
    this.current = state
    try {
      this.v1 = new V1StateDir(stateDirectory, "opencode")
      this.v1.ensureLayout()
    } catch {
      this.v1 = undefined
    }
  }

  static async create(
    storage: MemoryStorage,
    key: string,
    directory: string,
    definition: ResolvedWatchDefinition,
    storeLimits: StoreLimits,
    stateDirectory = directory,
  ): Promise<WatchStore> {
    if ((await storage.get(key)) !== undefined) throw new StateError(`Watch state already exists for ${key}`)
    const parsed = definitionSchema.safeParse(definition)
    if (!parsed.success) throw new StateError("Invalid watch definition", { cause: parsed.error })
    const state: StoredState = {
      version: 1,
      directory,
      definition: parsed.data,
      cursor: null,
      pending: [],
      seen: [],
      stopped: false,
      status: "starting",
      ...(definition.sessionID === undefined ? {} : { sessionID: definition.sessionID }),
    }
    const store = new WatchStore(storage, key, state, storeLimits, stateDirectory)
    await store.persist(state)
    return store
  }

  static async load(
    storage: MemoryStorage,
    key: string,
    storeLimits: StoreLimits,
    stateDirectory?: string,
  ): Promise<WatchStore | undefined> {
    const value = await storage.get(key)
    if (value === undefined) return undefined
    const parsed = stateSchema.safeParse(value)
    if (!parsed.success) throw new StateError(`Invalid stored watch state for ${key}`, { cause: parsed.error })
    // A reloaded plugin keeps its seat stateDir snapshot path, not the
    // directory recorded by the previous instance.
    return new WatchStore(storage, key, parsed.data, storeLimits, stateDirectory ?? parsed.data.directory)
  }

  get directory(): string {
    return this.stateDirectory
  }

  get projectDirectory(): string {
    return this.current.directory
  }

  get definition(): ResolvedWatchDefinition {
    return this.current.definition
  }

  get cursor(): string | null {
    return this.current.cursor
  }

  get sessionID(): string | undefined {
    return this.current.sessionID
  }

  get stopped(): boolean {
    return this.current.stopped
  }

  get status(): WatchStatus {
    return this.current.status
  }

  get lastError(): string | undefined {
    return this.current.lastError
  }

  get pendingCount(): number {
    return this.current.pending.length
  }

  snapshot(): readonly PendingObservation[] {
    return this.current.pending
  }

  async accept(observation: Observation): Promise<void> {
    await this.serialize(async () => {
      if (observation.type === "status") return
      const id = observation.type === "event"
        ? `event:${observation.event.eventId}`
        : `gap:${observation.cursor ?? "none"}`
      if (observation.type === "event" && this.current.seen.includes(observation.event.eventId)) return
      if (observation.type === "gap" && this.current.lastGapCursor === observation.cursor) return
      const parsed = pendingSchema.safeParse({ id, observation })
      if (!parsed.success) throw new StateError("Invalid event observation", { cause: parsed.error })
      const seen = observation.type === "event"
        ? [...this.current.seen, observation.event.eventId].slice(-this.bounds.maxSeenEventIds)
        : this.current.seen
      const next: StoredState = {
        ...this.current,
        pending: [...this.current.pending, parsed.data],
        seen,
        ...(observation.type === "gap" ? { lastGapCursor: observation.cursor } : {}),
      }
      await this.persist(next)
    })
  }

  async setCursor(cursor: string | null): Promise<void> {
    await this.serialize(async () => {
      if (this.current.cursor === cursor) return
      await this.persist({ ...this.current, cursor })
    })
  }

  async beginBatch(): Promise<BatchLease | undefined> {
    return this.serialize(async () => {
      if (this.current.inflight) {
        const byID = new Map(this.current.pending.map((item) => [item.id, item]))
        const items = this.current.inflight.itemIds.map((id) => byID.get(id))
        if (items.some((item) => item === undefined)) throw new StateError("In-flight batch is missing pending events")
        return {
          id: this.current.inflight.id,
          items: items as PendingObservation[],
          definition: this.current.inflight.definition,
          cursor: this.current.inflight.cursor,
          ...(this.current.inflight.sessionID === undefined ? {} : { sessionID: this.current.inflight.sessionID }),
        }
      }
      if (this.current.pending.length === 0) return undefined
      const itemIds = this.current.pending.map((item) => item.id)
      const id = createHash("sha256")
        .update(JSON.stringify([this.stateDirectory, this.current.definition.id, itemIds]))
        .digest("hex")
      await this.persist({
        ...this.current,
        inflight: { id, itemIds, definition: this.current.definition, cursor: this.current.cursor },
      })
      return { id, items: this.current.pending, definition: this.current.definition, cursor: this.current.cursor }
    })
  }

  async acknowledgeBatch(id: string): Promise<void> {
    await this.serialize(async () => {
      if (this.current.inflight?.id !== id) throw new StateError("In-flight batch acknowledgement does not match")
      const removed = new Set(this.current.inflight.itemIds)
      const next: StoredState = {
        ...this.current,
        pending: this.current.pending.filter((item) => !removed.has(item.id)),
      }
      delete next.inflight
      await this.persist(next)
    })
  }

  async updateDefinition(patch: Partial<Pick<ResolvedWatchDefinition, "mode" | "autoMode" | "configured" | "modeConfigured" | "sessionDelivery" | "payload" | "maxEvents" | "maxAgeMs" | "ttlMs">>): Promise<void> {
    await this.serialize(async () => {
      const parsed = definitionSchema.safeParse({ ...this.current.definition, ...patch })
      if (!parsed.success) throw new StateError("Invalid watch update", { cause: parsed.error })
      await this.persist({ ...this.current, definition: parsed.data })
    })
  }

  async bindSessionID(sessionID: string): Promise<boolean> {
    return this.serialize(async () => {
      if (this.current.sessionID !== undefined) return this.current.sessionID === sessionID
      await this.persist({ ...this.current, sessionID })
      return true
    })
  }

  async replaceSessionID(expected: string, replacement: string): Promise<string> {
    return this.serialize(async () => {
      if (this.current.sessionID !== undefined && this.current.sessionID !== expected) return this.current.sessionID
      await this.persist({ ...this.current, sessionID: replacement })
      return replacement
    })
  }

  async bindBatchSessionID(batchID: string, sessionID: string): Promise<boolean> {
    return this.serialize(async () => {
      const inflight = this.current.inflight
      if (inflight?.id !== batchID) throw new StateError("In-flight batch session binding does not match")
      if (inflight.sessionID !== undefined) return inflight.sessionID === sessionID
      await this.persist({ ...this.current, inflight: { ...inflight, sessionID } })
      return true
    })
  }

  async destroy(): Promise<void> {
    await this.serialize(async () => {
      await this.storage.remove(this.key)
    })
  }

  async setStopped(stopped: boolean): Promise<void> {
    await this.serialize(async () => {
      if (this.current.stopped === stopped) return
      await this.persist({ ...this.current, stopped, status: stopped ? "stopped" : "starting" })
    })
  }

  async setStatus(status: WatchStatus, lastError?: string): Promise<void> {
    await this.serialize(async () => {
      const next: StoredState = {
        ...this.current,
        status,
        ...(lastError === undefined ? {} : { lastError }),
      }
      if (lastError === undefined) delete next.lastError
      await this.persist(next)
    })
  }

  private async serialize<T>(operation: () => Promise<T>): Promise<T> {
    const run = this.tail.then(operation, operation)
    this.tail = run.then(() => undefined, () => undefined)
    return run
  }

  private check(next: StoredState) {
    if (next.stopped && next.status !== "stopped") throw new StateError("A stopped watch cannot have a live status")
    if (next.pending.length > this.bounds.maxPendingItems) throw new StateError("Pending event limit exceeded")
    if (Buffer.byteLength(JSON.stringify(next.pending)) > this.bounds.maxPendingBytes) {
      throw new StateError("Pending event byte limit exceeded")
    }
    if (next.seen.length > this.bounds.maxSeenEventIds) throw new StateError("Event dedupe limit exceeded")
    if (Buffer.byteLength(JSON.stringify(next.seen)) > 4 * 1024 * 1024) {
      throw new StateError("Event dedupe byte limit exceeded")
    }
  }

  private async persist(next: StoredState): Promise<void> {
    this.check(next)
    const json = JSON.parse(JSON.stringify(next)) as StorageJsonValue
    await this.storage.set(this.key, json)
    try {
      mkdirSync(this.stateDirectory, { recursive: true })
      const path = join(this.stateDirectory, `${this.key}.watch.json`)
      const tmp = `${path}.${process.pid}.tmp`
      writeFileSync(tmp, `${JSON.stringify(next)}\n`, { mode: 0o600 })
      renameSync(tmp, path)
      if (loadMarker) writeLoadMarker(this.stateDirectory, loadMarker)
    } catch {
      // In-memory hosts use synthetic directories; kv storage stays the record.
    }
    // Write v1 layout files (best-effort, do not fail KV write)
    if (this.v1) {
      try {
        await this.v1.mutate(() => {
          const wk = v1WatchKey(next.definition.server, next.definition.name, next.definition.arguments)
          const watches = this.v1!.readWatches()
          const rec: any = {
            id: next.definition.id,
            server: next.definition.server,
            name: next.definition.name,
            arguments: next.definition.arguments as Record<string, unknown>,
            mode: next.definition.mode,
            sessionDelivery: next.definition.sessionDelivery ?? "queue",
            status: next.status,
            stopped: next.stopped,
            lastError: next.lastError ?? null,
          }
          if (next.definition.autoMode !== undefined) rec.autoMode = next.definition.autoMode
          if (next.definition.configured !== undefined) rec.configured = next.definition.configured
          if (next.definition.modeConfigured !== undefined) rec.modeConfigured = next.definition.modeConfigured
          if (next.sessionID !== undefined) rec.sessionID = next.sessionID
          if (next.definition.payload !== undefined) rec.payload = next.definition.payload
          if (next.definition.ttlMs !== undefined) rec.ttlMs = next.definition.ttlMs
          if (next.definition.maxAgeMs !== undefined) rec.maxAgeMs = next.definition.maxAgeMs
          if (next.definition.maxEvents !== undefined) rec.maxEvents = next.definition.maxEvents
          watches.watches[wk] = rec
          this.v1!.writeWatches(watches)
          const cursors = this.v1!.readCursors()
          cursors.cursors[wk] = next.cursor
          this.v1!.writeCursors(cursors)
          const seen = this.v1!.readSeen()
          const merged = [...new Set([...seen.ids, ...next.seen])].slice(-seen.max)
          this.v1!.writeSeen({ v: 1, max: seen.max, ids: merged })
          const pendingFile = this.v1!.readPending()
          const otherItems = pendingFile.items.filter((it) => it.watchKey !== wk)
          const newItems = next.pending.map((p) => ({ id: p.id, watchKey: wk, observation: p.observation as unknown, accepted_at: new Date().toISOString() }))
          this.v1!.writePending({ v: 1, items: [...otherItems, ...newItems], inflight: null })
        })
      } catch {
        // v1 write best-effort; KV remains source of truth for now
      }
    }
    this.current = next
  }
}

export function payloadMode(value: PayloadMode | undefined, fallback: PayloadMode): PayloadMode {
  return value ?? fallback
}
