import { mkdtempSync, readFileSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it } from "vitest"
import { setLoadMarker, watchStateKey, WatchStore, type MemoryStorage } from "../src/state.js"
import type { Observation } from "@mcp-events/core"

function storage(): MemoryStorage {
  const values = new Map<string, unknown>()
  return {
    get: async (key) => values.get(key) as any,
    set: async (key, value) => { values.set(key, value) },
    remove: async (key) => { values.delete(key) },
    scan: async () => ({ entries: [] }),
  }
}

function definition() {
  return {
    id: "watch-a",
    server: "weather",
    name: "weather.alert",
    arguments: { stationId: "harbor" },
    mode: "push" as const,
    sessionDelivery: "queue" as const,
    maxEvents: 50,
  }
}

function event(eventId = "evt-1"): Observation {
  return { type: "event", event: { eventId, name: "weather.alert", timestamp: "2026-11-26T10:00:00Z", data: { stationId: "harbor" }, cursor: "cursor-1" } } as any
}

describe("WatchStore (core-backed)", () => {
  it("keeps each watch's batch scoped to its own pending items", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-state-"))
    try {
      const shared = await WatchStore.openShared(dir, {})
      const defA = {...definition(), id: "watch-a"}
      const defB = {...definition(), id: "watch-b"}
      const storeA = await WatchStore.create(storage(), watchStateKey(dir, "watch-a"), "/project", defA, {}, dir, shared)
      const storeB = await WatchStore.create(storage(), watchStateKey(dir, "watch-b"), "/project", defB, {}, dir, shared)
      await storeA.accept(event("evt-a"))
      await storeB.accept(event("evt-b"))
      const batchA = await storeA.beginBatch()
      const batchB = await storeB.beginBatch()
      // Watch-scoped claims: neither bridge takes the other's pending item.
      expect(batchA?.items.map(i => i.id)).toHaveLength(1)
      expect(batchB?.items.map(i => i.id)).toHaveLength(1)
      expect(batchA?.items[0]?.id).not.toBe(batchB?.items[0]?.id)
      await storeA.acknowledgeBatch(batchA!.id)
      await storeB.acknowledgeBatch(batchB!.id)
      expect(storeA.pendingCount).toBe(0)
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })

  it("writes canonical v1 state files in stateDir", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-state-"))
    try {
      const key = watchStateKey(dir, "watch-a")
      const store = await WatchStore.create(storage(), key, "/project", definition(), {}, dir)
      await store.accept(event())
      const layout = JSON.parse(readFileSync(join(dir, "layout.json"), "utf8"))
      expect(layout.v).toBe(1)
      expect(layout.adapter).toBe("opencode")
      const watches = JSON.parse(readFileSync(join(dir, "watches.json"), "utf8"))
      expect(watches.watches[0].name).toBe("weather.alert")
      const pending = JSON.parse(readFileSync(join(dir, "pending.json"), "utf8"))
      expect(pending.items).toHaveLength(1)
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })

  it("persists accepted events before cursor and deduplicates replay after reload", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-state-"))
    try {
      const key = watchStateKey(dir, "watch-a")
      const first = await WatchStore.create(storage(), key, "/project", definition(), {}, dir)
      await first.accept(event())
      await first.setCursor("cursor-1")
      const shared = await WatchStore.openShared(dir, {})
      const restored = await WatchStore.load(storage(), key, {}, dir, shared, "/project")
      expect(restored?.cursor).toBe("cursor-1")
      await restored?.accept(event())
      expect(restored?.snapshot()).toHaveLength(1)
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })

  it("keeps an in-flight batch stable when new events arrive", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-state-"))
    try {
      const key = watchStateKey(dir, "watch-a")
      const store = await WatchStore.create(storage(), key, "/project", definition(), {}, dir)
      await store.accept(event("evt-1"))
      const first = await store.beginBatch()
      await store.accept(event("evt-2"))
      expect((await store.beginBatch())?.id).toBe(first?.id)
      expect(first?.items.map((item) => item.id)).toEqual(['event:["watch-a","evt-1"]'])
      await store.acknowledgeBatch(first!.id)
      const second = await store.beginBatch()
      expect(second?.items.map((item) => item.id)).toEqual(['event:["watch-a","evt-2"]'])
      expect(second?.id).not.toBe(first?.id)
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })

  it("persists batch session binding and refuses to rebind after reload", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-state-"))
    try {
      const key = watchStateKey(dir, "watch-a")
      const store = await WatchStore.create(storage(), key, "/project", definition(), {}, dir)
      await store.accept(event("evt-1"))
      const lease = await store.beginBatch()
      expect(lease).toBeDefined()
      expect(await store.bindBatchSessionID(lease!.id, "ses_first")).toBe(true)
      const shared = await WatchStore.openShared(dir, {})
      const restored = await WatchStore.load(storage(), key, {}, dir, shared, "/project")
      const batch = await restored?.beginBatch()
      expect(batch?.sessionID).toBe("ses_first")
      expect(await restored?.bindBatchSessionID(lease!.id, "ses_other")).toBe(false)
      expect(await restored?.bindBatchSessionID(lease!.id, "ses_first")).toBe(true)
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })

  it("keeps stopped watches in stopped status", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-state-"))
    try {
      const store = await WatchStore.create(storage(), watchStateKey(dir, "watch-a"), "/project", definition(), {}, dir)
      await store.setStopped(true)
      expect(store.status).toBe("stopped")
      await expect(store.setStatus("active")).rejects.toThrow()
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })

  it("binds one batch session atomically when deliveries race", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-state-"))
    try {
      const store = await WatchStore.create(storage(), watchStateKey(dir, "watch-a"), "/project", definition(), {}, dir)
      await store.accept(event("evt-1"))
      const lease = await store.beginBatch()
      const results = await Promise.all([
        store.bindBatchSessionID(lease!.id, "ses_first"),
        store.bindBatchSessionID(lease!.id, "ses_other"),
      ])
      expect(results.filter(Boolean)).toHaveLength(1)
      expect((await store.beginBatch())?.sessionID).toBeDefined()
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })

  it("does not charge dedupe history against the pending-byte budget", async () => {
    const { writeFileSync } = await import("node:fs")
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-state-"))
    try {
      const key = watchStateKey(dir, "watch-a")
      await WatchStore.create(storage(), key, "/project", definition(), {}, dir)
      const seen = Array.from({ length: 4096 }, (_, index) => index.toString(16).padStart(64, "0"))
      writeFileSync(join(dir, "seen.json"), JSON.stringify({ v: 1, max: 8192, ids: seen }) + "\n")
      const shared = await WatchStore.openShared(dir, {})
      const store = await WatchStore.load(storage(), key, {}, dir, shared, "/project")
      await store?.setCursor("cursor-1")
      expect(store?.cursor).toBe("cursor-1")
      expect(store?.pendingCount).toBe(0)
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })

  it("refuses to overwrite an existing watch key", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-state-"))
    try {
      const key = watchStateKey(dir, "watch-a")
      await WatchStore.create(storage(), key, "/project", definition(), {}, dir)
      await expect(WatchStore.create(storage(), key, "/project", definition(), {}, dir)).rejects.toThrow("already exists")
      const shared = await WatchStore.openShared(dir, {})
      const store = await WatchStore.load(storage(), key, {}, dir, shared, "/project")
      expect(store?.definition.name).toBe("weather.alert")
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })

  it("writes load marker through core store", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-state-"))
    try {
      setLoadMarker({ package: "opencode-mcp-events", version: "0.0.0-test", rev: "deadbeef" })
      await WatchStore.create(storage(), watchStateKey(dir, "watch-a"), "/project", definition(), {}, dir)
      const marker = JSON.parse(readFileSync(join(dir, "load-marker.json"), "utf8"))
      expect(marker.adapter).toBe("opencode")
      expect(marker.package).toBe("opencode-mcp-events")
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })
})

describe("WatchStore claim ownership (O2)", () => {
  it("claims in the owner name including the process pid", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-state-"))
    try {
      const key = watchStateKey(dir, "watch-a")
      const store = await WatchStore.create(storage(), key, "/project", definition(), {}, dir)
      await store.accept(event("evt-1"))
      await store.beginBatch()
      const shared = await WatchStore.openShared(dir, {})
      expect(shared.readPending().inflight?.[0]?.owner).toBe(`opencode:${process.pid}:watch-a`)
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })
})
