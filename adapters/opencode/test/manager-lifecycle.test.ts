import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it, vi } from "vitest"
import { parseOptions } from "../src/config.js"
import { EventsClient } from "@mcp-events/core"
import type { ClientMsg } from "@mcp-events/core"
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

function mockRunner(status = "active", autoActive = true) {
  const closed = Promise.withResolvers<void>()
  const started = Promise.withResolvers<void>()
  let stops = 0
  let report!: (msg: ClientMsg) => void | Promise<void>
  const create = vi.fn((_spec: unknown, dispatch: (msg: ClientMsg) => void | Promise<void>) => {
    report = dispatch
    return {
      status,
      position: null,
      closed: closed.promise,
      start: async () => {
        if (autoActive) await dispatch({type: "stream.active", next: null, truncated: false, nowMs: Date.now()})
        else await dispatch({type: "stream.requested", nowMs: Date.now()})
        started.resolve()
      },
      openStream: async () => {},
      fetchPage: async () => {},
      relist: async () => {},
      stop: async () => {},
      close: async () => {
        stops++
        closed.resolve()
      },
    }
  })
  return {
    create,
    started: started.promise,
    report: (msg: ClientMsg) => report(msg),
    get stops() {
      return stops
    },
    resolveClosed: () => closed.resolve(),
    rejectClosed: (error: unknown) => closed.reject(error),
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
    const originalUpdate = WatchStore.prototype.updateDefinition
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const runner = mockRunner("starting")
    const originalCreateRunner = EventsClient.prototype.createRunner
    EventsClient.prototype.createRunner = runner.create as never
    WatchStore.prototype.updateDefinition = async function (patch) {
      if (patch.autoMode === false) { entered.resolve(); await release.promise }
      return originalUpdate.call(this, patch)
    }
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
      expect(runner.stops).toBe(1)
      await starting
    } finally {
      release.resolve()
      EventsClient.prototype.createRunner = originalCreateRunner
      WatchStore.prototype.updateDefinition = originalUpdate
      await manager.close()
      await fixture.close()
    }
  })

  it("reaches active after a retryable stream failure", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const originalCreateRunner = EventsClient.prototype.createRunner
    const runner = mockRunner("active")
    EventsClient.prototype.createRunner = runner.create as never
    const manager = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.event", arguments: {} }],
    }), "/project", { storage: storage(), session: session() })
    try {
      await manager.start()
      expect(manager.summary("watch-a")?.status).toBe("active")
      await runner.report({ type: "failed", error: "Invalid event stream message", retryable: true, nowMs: Date.now(), jitter01: 1 })
      await new Promise((resolve) => setTimeout(resolve, 50))
      console.log("DEBUG after failed", manager.summary("watch-a")?.status)
      await waitFor(() => manager.summary("watch-a")?.status === "retrying")
      await runner.report({ type: "stream.active", next: null, truncated: false, nowMs: Date.now() })
      await waitFor(() => manager.summary("watch-a")?.status === "active")
    } finally {
      EventsClient.prototype.createRunner = originalCreateRunner
      await manager.close()
      await fixture.close()
    }
  })

  it("stops an acquired watch when active-status persistence fails", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const originalCreateRunner = EventsClient.prototype.createRunner
    const runner = mockRunner("active")
    EventsClient.prototype.createRunner = runner.create as never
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
      await waitFor(() => manager.summary("watch-a")?.status === "failed")
      await waitFor(() => runner.stops === 1)
    } finally {
      WatchStore.prototype.setStatus = originalSetStatus
      EventsClient.prototype.createRunner = originalCreateRunner
      await manager.close()
      await fixture.close()
    }
  })

  it("stops the transport even when stopped-state persistence fails", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const originalCreateRunner = EventsClient.prototype.createRunner
    const runner = mockRunner("active")
    EventsClient.prototype.createRunner = runner.create as never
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
      expect(runner.stops).toBe(1)
    } finally {
      WatchStore.prototype.setStopped = originalSetStopped
      EventsClient.prototype.createRunner = originalCreateRunner
      await manager.close()
      await fixture.close()
    }
  })

  it("isolates synchronous observer failures", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const originalCreateRunner = EventsClient.prototype.createRunner
    const runner = mockRunner("active")
    EventsClient.prototype.createRunner = runner.create as never
    const manager = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", mode: "poll" }],
    }), "/project", { storage: storage(), session: session() }, () => { throw new Error("observer defect") })
    try {
      await manager.start()
      await waitFor(() => manager.summary("watch-a")?.status === "active")
      expect(runner.stops).toBe(0)
    } finally {
      EventsClient.prototype.createRunner = originalCreateRunner
      await manager.close()
      await fixture.close()
    }
  })

  it("does not let a flush revive a stopped source", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const originalCreateRunner = EventsClient.prototype.createRunner
    const runner = mockRunner("active")
    EventsClient.prototype.createRunner = runner.create as never
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const manager = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", mode: "poll", sessionID: "ses_test" }],
      batchMs: 1,
    }), "/project", { storage: storage(), session: session(vi.fn(async () => { entered.resolve(); await release.promise; return { id: "msg_test" } })) })
    try {
      await manager.start()
      await runner.report({type: "stream.event", event: {eventId: "e", cursor: "c2", watch: "watch-a", kind: "event", name: "test.poll", timestampMs: Date.parse("2026-11-26T10:00:00Z"), data: {message: "x"}}})
      await entered.promise
      await manager.stop("watch-a")
      release.resolve()
      await waitFor(() => manager.summary("watch-a")?.pending === 0)
      expect(manager.summary("watch-a")?.status).toBe("stopped")
    } finally {
      release.resolve()
      EventsClient.prototype.createRunner = originalCreateRunner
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

  it("reload without a sessionID re-adopts the bound session instead of failing reconcile (bd-mzap5 S17)", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-s17-"))
    const options = () => parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.push", mode: "push", sessionDelivery: "queue", maxEvents: 50 }],
      stateDir: dir,
    })
    try {
      const manager = new WatchManager(options(), "/project", { storage: storage(), session: session() })
      try {
        await manager.start()
        const entry = (manager as any).watches.get("watch-a")
        // Simulate a prior delivery having bound the session.
        expect(await entry.store.bindSessionID("ses_root")).toBe(true)
      } finally {
        await manager.close().catch(() => {})
      }
      const reloaded = new WatchManager(options(), "/project", { storage: storage(), session: session() })
      try {
        // Same project reload with no sessionID in config: adopts the stored
        // binding instead of throwing "differs from its stored definition".
        await reloaded.start()
        const entry = (reloaded as any).watches.get("watch-a")
        expect(entry.store.definition.sessionID).toBe("ses_root")
        await waitFor(() => reloaded.summary("watch-a")?.status === "active")
      } finally {
        await reloaded.close().catch(() => {})
      }
    } finally {
      await fixture.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })

  it("reload with a different sessionID still fails reconcile (bd-mzap5 S17)", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-events-s17b-"))
    const options = (sessionID?: string) => parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.push", mode: "push", sessionDelivery: "queue", maxEvents: 50, ...(sessionID === undefined ? {} : { sessionID }) }],
      stateDir: dir,
    })
    try {
      const manager = new WatchManager(options(), "/project", { storage: storage(), session: session() })
      try {
        await manager.start()
        const entry = (manager as any).watches.get("watch-a")
        expect(await entry.store.bindSessionID("ses_root")).toBe(true)
      } finally {
        await manager.close().catch(() => {})
      }
      // An explicitly different session is still a config drift, not an adoption.
      const reloaded = new WatchManager(options("ses_other"), "/project", { storage: storage(), session: session() })
      try {
        await expect(reloaded.start()).rejects.toThrow(/differs from its stored definition/)
      } finally {
        await reloaded.close().catch(() => {})
      }
    } finally {
      await fixture.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
