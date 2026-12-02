import { describe, expect, it, vi } from "vitest"
import { parseOptions } from "../src/config.js"
import { EventsClient } from "@mcp-events/core"
import { WatchManager } from "../src/manager.js"
import type { SessionGateway } from "../src/session.js"
import { WatchStore, type MemoryStorage, type StorageJsonValue } from "../src/state.js"

function storage(): MemoryStorage & { values: Map<string, StorageJsonValue> } {
  const values = new Map<string, StorageJsonValue>()
  return {
    values,
    get: async (key) => values.get(key),
    set: async (key, value) => { values.set(key, value) },
    remove: async (key) => { values.delete(key) },
    scan: async () => ({ entries: [...values].map(([key, value]) => ({ key, value })) }),
  }
}

function session(synthetic: SessionGateway["synthetic"] = vi.fn(async () => ({ id: "msg_test" }))): SessionGateway {
  return {
    list: async () => ({ data: [] }),
    get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
    synthetic,
  }
}

function fakeWatch() {
  const closed = Promise.withResolvers<void>()
  let stops = 0
  return {
    closed: closed.promise,
    get stops() { return stops },
    stop: vi.fn(async () => { stops++; closed.resolve() }),
  }
}

async function waitFor(predicate: () => boolean, timeout = 2000): Promise<void> {
  const deadline = Date.now() + timeout
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error("Timed out waiting for condition")
    await new Promise((resolve) => setTimeout(resolve, 5))
  }
}

describe("WatchManager lifecycle", () => {
  it("does not create configured state after close during startup", async () => {
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const originalOpen = WatchStore.openShared.bind(WatchStore)
    const openSpy = vi.spyOn(WatchStore, "openShared").mockImplementation(async (...args) => {
      entered.resolve()
      await release.promise
      return originalOpen(...args)
    })
    const manager = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: "http://127.0.0.1:1/mcp" } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", mode: "poll" }],
    }), "/project", { storage: storage(), session: session() })
    const starting = manager.start()
    await entered.promise
    const closing = manager.close()
    release.resolve()
    await Promise.all([starting, closing])
    expect(manager.list()).toEqual([])
    openSpy.mockRestore()
  })

  it("stops a watch assigned after stop without waiting for ready", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const originalWatch = EventsClient.prototype.watch
    const originalUpdate = WatchStore.prototype.updateDefinition
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const ready = Promise.withResolvers<void>()
    const watch = fakeWatch()
    WatchStore.prototype.updateDefinition = async function (patch) {
      if (patch.autoMode === false) { entered.resolve(); await release.promise }
      return originalUpdate.call(this, patch)
    }
    EventsClient.prototype.watch = vi.fn(() => ({
      ready: ready.promise, closed: watch.closed, cursor: null, status: "starting", replayComplete: false, options: {}, stop: watch.stop,
    })) as never
    const manager = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.event", arguments: {} }],
    }), "/project", { storage: storage(), session: session() })
    try {
      const starting = manager.start()
      await entered.promise
      const stopping = manager.stop("watch-a")
      release.resolve()
      await expect(Promise.race([stopping.then(() => "stopped"), new Promise((resolve) => setTimeout(() => resolve("timeout"), 100))])).resolves.toBe("stopped")
      expect(watch.stops).toBe(1)
      await starting
    } finally {
      release.resolve()
      ready.resolve()
      EventsClient.prototype.watch = originalWatch
      WatchStore.prototype.updateDefinition = originalUpdate
      await manager.close()
      await fixture.close()
    }
  })

  it("stops an acquired watch when active-status persistence fails", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const originalWatch = EventsClient.prototype.watch
    const watch = fakeWatch()
    EventsClient.prototype.watch = vi.fn(() => ({
      ready: Promise.resolve(), closed: watch.closed, cursor: null, status: "active", replayComplete: false, options: {}, stop: watch.stop,
    })) as never
    const state = storage()
    const originalSetStatus = WatchStore.prototype.setStatus
    WatchStore.prototype.setStatus = async function (status, lastError) {
      if (status === "active") throw new Error("status write failed")
      return originalSetStatus.call(this, status, lastError)
    }
    const manager = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", mode: "poll" }],
    }), "/project", { storage: state, session: session() })
    try {
      await manager.start()
      expect(manager.summary("watch-a")?.status).toBe("failed")
      expect(watch.stops).toBe(1)
    } finally {
      WatchStore.prototype.setStatus = originalSetStatus
      EventsClient.prototype.watch = originalWatch
      await manager.close()
      await fixture.close()
    }
  })

  it("stops the transport even when stopped-state persistence fails", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const originalWatch = EventsClient.prototype.watch
    const watch = fakeWatch()
    EventsClient.prototype.watch = vi.fn(() => ({
      ready: Promise.resolve(), closed: watch.closed, cursor: null, status: "active", replayComplete: false, options: {}, stop: watch.stop,
    })) as never
    const state = storage()
    const originalSetStopped = WatchStore.prototype.setStopped
    WatchStore.prototype.setStopped = async function (stopped) {
      if (stopped === true) throw new Error("stopped write failed")
      return originalSetStopped.call(this, stopped)
    }
    const manager = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", mode: "poll" }],
    }), "/project", { storage: state, session: session() })
    try {
      await manager.start()
      await expect(manager.stop("watch-a")).rejects.toThrow("stopped write failed")
      expect(watch.stops).toBe(1)
    } finally {
      WatchStore.prototype.setStopped = originalSetStopped
      EventsClient.prototype.watch = originalWatch
      await manager.close()
      await fixture.close()
    }
  })

  it("isolates synchronous observer failures", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const originalWatch = EventsClient.prototype.watch
    const watch = fakeWatch()
    EventsClient.prototype.watch = vi.fn(() => ({
      ready: Promise.resolve(), closed: watch.closed, cursor: null, status: "active", replayComplete: false, options: {}, stop: watch.stop,
    })) as never
    const manager = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", mode: "poll" }],
    }), "/project", { storage: storage(), session: session() }, () => { throw new Error("observer defect") })
    try {
      await manager.start()
      expect(manager.summary("watch-a")?.status).toBe("active")
      expect(watch.stops).toBe(0)
    } finally {
      EventsClient.prototype.watch = originalWatch
      await manager.close()
      await fixture.close()
    }
  })

  it("does not let a flush revive a stopped source", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const originalWatch = EventsClient.prototype.watch
    const watch = fakeWatch()
    let accept!: (observation: unknown) => Promise<void>
    EventsClient.prototype.watch = vi.fn((_input, callback) => {
      accept = callback as (observation: unknown) => Promise<void>
      return { ready: Promise.resolve(), closed: watch.closed, cursor: null, status: "active", replayComplete: false, options: {}, stop: watch.stop }
    }) as never
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const manager = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", mode: "poll", sessionID: "ses_test" }],
      batchMs: 1,
    }), "/project", { storage: storage(), session: session(vi.fn(async () => { entered.resolve(); await release.promise; return { id: "msg_test" } })) })
    try {
      await manager.start()
      await accept({ type: "event", event: { eventId: "e", name: "test.poll", timestamp: "2026-11-26T10:00:00Z", cursor: "c2", data: { message: "x" } } })
      await entered.promise
      await accept({ type: "status", status: "stopped" })
      release.resolve()
      await waitFor(() => manager.summary("watch-a")?.pending === 0)
      expect(manager.summary("watch-a")?.status).toBe("stopped")
    } finally {
      release.resolve()
      EventsClient.prototype.watch = originalWatch
      await manager.close()
      await fixture.close()
    }
  })

  it("rejects a cancelled create while connection setup is pending", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const originalConnect = EventsClient.prototype.connect
    const gate = Promise.withResolvers<void>()
    vi.spyOn(EventsClient.prototype, "connect").mockImplementation(() => gate.promise as never)
    const state = storage()
    const manager = new WatchManager(parseOptions({ servers: { fixture: { transport: "http", url: fixture.url } } }), "/project", { storage: state, session: session() })
    try {
      const controller = new AbortController()
      const creating = manager.create({ server: "fixture", name: "test.poll", arguments: {}, mode: "poll", sessionID: "ses_test" }, controller.signal)
      controller.abort(new Error("cancelled"))
      await expect(Promise.race([creating.catch((error) => error.message), new Promise((resolve) => setTimeout(() => resolve("timeout"), 100))])).resolves.toBe("cancelled")
      gate.resolve()
      await new Promise((resolve) => setTimeout(resolve, 20))
      expect(manager.list()).toEqual([])
      expect(state.values.size).toBe(0)
    } finally {
      gate.resolve()
      EventsClient.prototype.connect = originalConnect
      await manager.close()
      await fixture.close()
    }
  })
})
