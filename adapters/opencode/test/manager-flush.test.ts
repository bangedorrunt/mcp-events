import { mkdtempSync, readdirSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it, vi } from "vitest"
import { EventsClientError, EventsClientErrorCode } from "@mcp-events/core"
import { parseOptions } from "../src/config.js"
import { WatchManager } from "../src/manager.js"
import type { SessionGateway, SessionInfo } from "../src/session.js"
import type { MemoryStorage, StorageJsonValue } from "../src/state.js"

function storage(): MemoryStorage {
  const values = new Map<string, StorageJsonValue>()
  return {
    get: async (key) => values.get(key),
    set: async (key, value) => { values.set(key, value) },
    remove: async (key) => { values.delete(key) },
    scan: async () => ({ entries: [...values].map(([key, value]) => ({ key, value })) }),
  }
}

async function waitFor(predicate: () => boolean, timeout = 2500): Promise<void> {
  const deadline = Date.now() + timeout
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error("Timed out waiting for condition")
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
}

function options(maxDeliveryRetries: number) {
  return parseOptions({
    servers: { fixture: { transport: "http", url: "http://127.0.0.1:1/mcp" } },
    watches: [{ id: "watch-a", server: "fixture", name: "test.push", mode: "push", sessionID: "ses_test" }],
    batchMs: 1,
    maxDeliveryRetries,
    deliveryTimeoutMs: 100,
  })
}

describe("WatchManager flush retry", () => {
  it("writes the watch state into the configured stateDir after start", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-manager-"))
    const opts = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.push", mode: "push", sessionID: "ses_test" }],
      stateDir: dir,
      batchMs: 1,
    })
    const session: SessionGateway = {
      list: async () => ({ data: [] }),
      get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
      synthetic: async () => {},
    }
    const manager = new WatchManager(opts, "/project", { storage: storage(), session })
    try {
      await manager.start()
      await waitFor(() => readdirSync(dir).includes("layout.json") && readdirSync(dir).includes("watches.json"))
    } finally {
      await manager.close()
      await fixture.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })

  it("keeps a pre-session batch pending and delivers it once a root session exists", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-flush-"))
    let sessions: SessionInfo[] = []
    const synthetic = vi.fn(async () => {})
    const session: SessionGateway = {
      list: async () => ({ data: sessions }),
      get: async ({ sessionID }) => {
        const found = sessions.find((item) => item.id === sessionID)
        if (!found) throw Object.assign(new Error("session not found"), { _tag: "SessionNotFoundError" })
        return found
      },
      synthetic,
    }
    const state = storage()
    const opts = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.push", mode: "push" }],
      stateDir: dir,
      batchMs: 1,
      maxDeliveryRetries: 10,
      deliveryTimeoutMs: 100,
    })
    const snapshot = async (): Promise<Record<string, unknown>> => {
      const { readFileSync, existsSync } = await import("node:fs")
      const sd = dir
      if (!existsSync(join(sd, "watches.json"))) return {}
      const watches = JSON.parse(readFileSync(join(sd, "watches.json"), "utf8"))
      const pending = JSON.parse(readFileSync(join(sd, "pending.json"), "utf8"))
      const cursors = JSON.parse(readFileSync(join(sd, "cursors.json"), "utf8"))
      const w = watches.watches[0] ?? {}
      const curEntry = cursors.cursors[w.id]
      return { ...w, cursor: curEntry?.cursor ?? null, pending: pending.items, lastError: w.lastError }
    }
    const manager = new WatchManager(opts, "/project", { storage: state, session })
    try {
      await manager.start()
      const deadline = Date.now() + 2500
      while (!String((await snapshot()).lastError ?? "").includes("waiting for a root OpenCode session")) {
        if (Date.now() >= deadline) throw new Error("no-session warning never appeared")
        await new Promise((resolve) => setTimeout(resolve, 10))
      }
      expect(synthetic).not.toHaveBeenCalled()
      expect((await snapshot()).cursor).toBe("c1")
      sessions = [{ id: "ses_root", time: { updated: 1 }, location: { directory: "/project" } }]
      await waitFor(() => synthetic.mock.calls.length === 1)
      expect((await snapshot()).cursor).toBe("c2")
      expect((await snapshot()).pending).toHaveLength(0)
    } finally {
      await manager.close()
      await fixture.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })

  it("preserves exponential backoff after a failed delivery", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const synthetic = vi.fn(async () => { throw new Error("session unavailable") })
    const session: SessionGateway = {
      list: async () => ({ data: [] }),
      get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
      synthetic,
    }
    const manager = new WatchManager({ ...options(3), servers: { fixture: { transport: "http", url: fixture.url } } }, "/project", { storage: storage(), session })
    try {
      await manager.start()
      await waitFor(() => synthetic.mock.calls.length === 1)
      await new Promise((resolve) => setTimeout(resolve, 150))
      expect(synthetic.mock.calls).toHaveLength(1)
      await waitFor(() => synthetic.mock.calls.length === 2)
    } finally {
      await manager.close()
      await fixture.close()
    }
  })

  it("stops after the configured retry cap without unhandled status-write failures", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const synthetic = vi.fn(async () => { throw new Error("session unavailable") })
    const session: SessionGateway = {
      list: async () => ({ data: [] }),
      get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
      synthetic,
    }
    const state = storage()
    const set = state.set
    state.set = async (key, value) => {
      if (typeof value === "object" && value !== null && !Array.isArray(value) && (value as {status?: unknown}).status === "retrying") throw new Error("status write failed")
      return set(key, value)
    }
    const unhandled: unknown[] = []
    const listener = (error: unknown) => { unhandled.push(error) }
    process.on("unhandledRejection", listener)
    const manager = new WatchManager({ ...options(0), servers: { fixture: { transport: "http", url: fixture.url } } }, "/project", { storage: state, session })
    try {
      await manager.start()
      await waitFor(() => synthetic.mock.calls.length === 1)
      await new Promise((resolve) => setTimeout(resolve, 100))
      expect(synthetic.mock.calls).toHaveLength(1)
      expect(manager.summary("watch-a")?.status).toBe("failed")
      expect(manager.summary("watch-a")?.pending).toBe(1)
      expect(unhandled).toEqual([])
    } finally {
      process.off("unhandledRejection", listener)
      await manager.close()
      await fixture.close()
    }
  })

  it("rethrows a non-retryable accept failure from flushPending instead of parking it (bd-alfv0 item 11)", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-flush-rethrow-"))
    const synthetic = vi.fn(async () => {})
    const session: SessionGateway = {
      list: async () => ({ data: [{ id: "ses_root", time: { updated: 1 }, location: { directory: "/project" } }] }),
      get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
      synthetic,
    }
    const opts = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.push", mode: "push" }],
      stateDir: dir,
      batchMs: 1,
    })
    const manager = new WatchManager(opts, "/project", { storage: storage(), session })
    try {
      await manager.start()
      const entry = (manager as any).watches.get("watch-a")
      expect(entry?.accepting).toBe(true)
      // The fixture emits one event on open; let delivery finish it so the
      // scripted failures below run on a quiet system instead of racing it.
      await expect.poll(() => synthetic.mock.calls.length, { timeout: 15000, interval: 50 }).toBeGreaterThanOrEqual(1)
      await expect.poll(
        () => ((manager as any).pendingRedelivery as Map<string, unknown[]>).size
          + ((manager as any).flushingRedelivery as Set<string>).size
          + entry.store.pendingCount,
        { timeout: 15000, interval: 50 },
      ).toBe(0)
      const observation = {
        type: "event",
        event: { eventId: "pin-1", name: "test.push", timestamp: "2026-11-26T10:00:00Z", data: {}, cursor: "c-pin" },
      } as never
      // Scripted accept: two retryable failures park, then a non-retryable
      // failure must rethrow, then the real store drains what is still queued.
      const realAccept = entry.store.accept.bind(entry.store)
      const failures: unknown[] = [
        new EventsClientError(EventsClientErrorCode.RequestFailed, "busy"),
        new EventsClientError(EventsClientErrorCode.RequestFailed, "busy"),
        new Error("non-retryable boom"),
      ]
      vi.spyOn(entry.store, "accept").mockImplementation(async (...args: unknown[]) => {
        const next = failures.shift()
        if (next !== undefined) throw next
        return (realAccept as (...a: unknown[]) => Promise<void>)(...args)
      })
      await (manager as any).deliverWithRetry(entry, observation)
      expect(((manager as any).pendingRedelivery.get("watch-a") ?? [])).toHaveLength(1)
      await expect((manager as any).flushPending(entry)).rejects.toThrow("non-retryable boom")
      // The failed item stays queued and the flushing guard is released, so a
      // healthy accept drains it on the next flush.
      expect(((manager as any).pendingRedelivery.get("watch-a") ?? [])).toHaveLength(1)
      await (manager as any).flushPending(entry)
      expect(((manager as any).pendingRedelivery.get("watch-a") ?? [])).toHaveLength(0)
    } finally {
      await manager.close()
      await fixture.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
