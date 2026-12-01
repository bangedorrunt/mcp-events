import { createHash } from "node:crypto"
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it } from "vitest"
import { setLoadMarker, watchStateKey, WatchStore, type MemoryStorage, type StorageJsonValue } from "../src/state.js"
import type { Observation } from "../src/core/client.js"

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
  return {
    type: "event",
    event: {
      eventId,
      name: "weather.alert",
      timestamp: "2026-11-26T10:00:00Z",
      data: { stationId: "harbor" },
      cursor: "cursor-1",
    },
  }
}

describe("WatchStore", () => {
  it("writes the watch state into the seat stateDir as JSON", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-state-"))
    const values = new Map<string, unknown>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key),
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    try {
      const key = watchStateKey(dir, "watch-a")
      const store = await WatchStore.create(storage, key, dir, definition(), {})
      await store.accept(event())
      const path = join(dir, `${key}.watch.json`)
      expect(existsSync(path), `stateDir watch file ${path}`).toBe(true)
      const doc = JSON.parse(readFileSync(path, "utf8"))
      expect(doc.definition.name).toBe("weather.alert")
      expect(doc.status).toBe(store.status)
      expect(doc.pending).toHaveLength(1)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })

  it("persists accepted events before the cursor and deduplicates replay after reload", async () => {
    const values = new Map<string, unknown>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key),
      set: async (key, value) => {
        values.set(key, value)
      },
      remove: async (key) => {
        values.delete(key)
      },
      scan: async ({ prefix }) => ({
        entries: [...values]
          .filter(([key]) => key.startsWith(prefix))
          .map(([key, value]) => ({ key, value })),
      }),
    }
    const key = watchStateKey("/project", "watch-a")
    expect(key).toBe(createHash("sha256").update("/project\0watch-a").digest("hex"))

    const first = await WatchStore.create(storage, key, "/project", definition(), {})
    await first.accept(event())
    await first.setCursor("cursor-1")

    const restored = await WatchStore.load(storage, key, {})
    expect(restored?.cursor).toBe("cursor-1")
    await restored?.accept(event())
    expect(restored?.snapshot()).toHaveLength(1)
  })

  it("keeps an in-flight batch stable when new events arrive", async () => {
    const values = new Map<string, unknown>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key) as never,
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    const key = watchStateKey("/project", "watch-a")
    const store = await WatchStore.create(storage, key, "/project", definition(), {})
    await store.accept(event("evt-1"))
    const first = await store.beginBatch()
    await store.accept(event("evt-2"))

    expect(await store.beginBatch()).toEqual(first)
    expect(first?.items.map((item) => item.id)).toEqual(["event:evt-1"])

    await store.acknowledgeBatch(first!.id)
    const second = await store.beginBatch()
    expect(second?.items.map((item) => item.id)).toEqual(["event:evt-2"])
    expect(second?.id).not.toBe(first?.id)
  })

  it("persists the first batch session binding and refuses to rebind it after reload", async () => {
    const values = new Map<string, StorageJsonValue>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key),
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    const key = watchStateKey("/project", "watch-a")
    const store = await WatchStore.create(storage, key, "/project", definition(), {})
    await store.accept(event("evt-1"))
    const lease = await store.beginBatch()

    expect(lease).toBeDefined()
    expect(await store.bindBatchSessionID(lease!.id, "ses_first")).toBe(true)
    const restored = await WatchStore.load(storage, key, {})
    expect(await restored?.beginBatch()).toEqual({ ...lease, sessionID: "ses_first" })
    expect(await restored?.bindBatchSessionID(lease!.id, "ses_other")).toBe(false)
    expect(await restored?.bindBatchSessionID(lease!.id, "ses_first")).toBe(true)
    expect(await restored?.beginBatch()).toEqual({ ...lease, sessionID: "ses_first" })
    expect(restored?.sessionID).toBeUndefined()
  })

  it("binds one batch session atomically when deliveries race", async () => {
    const values = new Map<string, StorageJsonValue>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key),
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    const store = await WatchStore.create(storage, watchStateKey("/project", "watch-a"), "/project", definition(), {})
    await store.accept(event("evt-1"))
    const lease = await store.beginBatch()

    const results = await Promise.all([
      store.bindBatchSessionID(lease!.id, "ses_first"),
      store.bindBatchSessionID(lease!.id, "ses_other"),
    ])

    expect(results.filter(Boolean)).toHaveLength(1)
    expect((await store.beginBatch())?.sessionID).toBeDefined()
  })

  it("does not charge dedupe history against the pending-byte budget", async () => {
    const values = new Map<string, unknown>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key) as never,
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    const key = watchStateKey("/project", "watch-a")
    const seen = Array.from({ length: 4096 }, (_, index) => index.toString(16).padStart(64, "0"))
    values.set(key, {
      version: 1,
      directory: "/project",
      definition: definition(),
      cursor: null,
      pending: [],
      seen,
      stopped: false,
      status: "active",
    })

    const store = await WatchStore.load(storage, key, {})
    await store?.setCursor("cursor-1")
    expect(store?.cursor).toBe("cursor-1")
    expect(store?.pendingCount).toBe(0)
  })

  it("keeps stopped watches in the stopped status", async () => {
    const values = new Map<string, unknown>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key) as never,
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    const store = await WatchStore.create(storage, watchStateKey("/project", "watch-a"), "/project", definition(), {})
    await store.setStopped(true)
    await expect(store.setStatus("active")).rejects.toThrow("stopped")
  })

  it("refuses to overwrite an existing unreadable state key", async () => {
    const values = new Map<string, unknown>([["bad-key", { corrupt: true }]])
    const storage: MemoryStorage = {
      get: async (key) => values.get(key) as never,
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    const key = watchStateKey("/project", "watch-a")
    const original = { corrupt: true }
    values.set(key, original)

    await expect(WatchStore.create(storage, key, "/project", definition(), {})).rejects.toThrow("already exists")
    expect(values.get(key)).toEqual(original)
  })

  it("rewrites the load marker from the process that persists watch state", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-marker-"))
    const values = new Map<string, unknown>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key),
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    try {
      setLoadMarker({ package: "opencode-mcp-events", version: "0.1.0", rev: "abc1234" })
      const key = watchStateKey(dir, "watch-a")
      const store = await WatchStore.create(storage, key, dir, definition(), {})
      const markerPath = join(dir, "load-marker.json")
      const first = JSON.parse(readFileSync(markerPath, "utf8"))
      expect(first.pid).toBe(process.pid)

      // Takeover: a stale marker from a dead process is rewritten on next persist.
      const stale = { ...first, pid: 99999999, ppid: 1 }
      await import("node:fs").then((fs) => fs.writeFileSync(markerPath, `${JSON.stringify(stale)}\n`))
      await store.setCursor("cursor-1")
      const rewritten = JSON.parse(readFileSync(markerPath, "utf8"))
      expect(rewritten.pid).toBe(process.pid)
      expect(rewritten.package).toBe("opencode-mcp-events")
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
