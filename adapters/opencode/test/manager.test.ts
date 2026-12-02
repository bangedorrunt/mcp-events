import { execFileSync } from "node:child_process"
import { mkdtemp, rm } from "node:fs/promises"
import { createServer } from "node:net"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it, vi, type Mock } from "vitest"
import { parseOptions } from "../src/config.js"
import { EventsClient } from "@mcp-events/core"
import { WatchManager } from "../src/manager.js"
import type { SessionGateway } from "../src/session.js"
import { WatchStore, watchStateKey, type MemoryStorage, type StorageJsonValue } from "../src/state.js"

async function waitFor(predicate: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error("Timed out waiting for MCP event delivery")
    await new Promise((resolve) => setTimeout(resolve, 20))
  }
}

async function freePort(): Promise<number> {
  const server = createServer()
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))
  const address = server.address()
  if (!address || typeof address === "string") throw new Error("No test port")
  await new Promise<void>((resolve) => server.close(() => resolve()))
  return address.port
}

function storage(): MemoryStorage {
  const values = new Map<string, StorageJsonValue>()
  return {
    get: async (key) => values.get(key),
    set: async (key, value) => { values.set(key, value) },
    remove: async (key) => { values.delete(key) },
    scan: async ({ prefix, after }) => {
      const entries = [...values]
        .filter(([key]) => key.startsWith(prefix) && (after === undefined || key > after))
        .sort(([left], [right]) => left.localeCompare(right))
        .map(([key, value]) => ({ key, value }))
      return { entries }
    },
  }
}

function session(synthetic: SessionGateway["synthetic"]): SessionGateway {
  return {
    list: async () => ({ data: [] }),
    get: async ({ sessionID }) => ({
      id: sessionID,
      time: { updated: 1 },
      location: { directory: "/project" },
    }),
    synthetic,
  }
}

describe("WatchManager protocol integration", () => {
  it("rejects a duplicate watch started from a different session", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const options = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{
        id: "watch-a",
        server: "fixture",
        name: "test.poll",
        arguments: {},
        mode: "poll",
        sessionID: "ses_a",
      }],
    })
    const manager = new WatchManager(options, "/project", { storage: storage(), session: session(vi.fn(async () => ({ id: "msg_test" }))) })
    try {
      await manager.start()
      await expect(manager.create({
        server: "fixture",
        name: "test.poll",
        arguments: {},
        mode: "poll",
        sessionID: "ses_b",
      })).rejects.toThrow("different session")
    } finally {
      await manager.close()
      await fixture.close()
    }
  })

  it("binds an unbound duplicate watch to the calling session", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const options = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", arguments: {}, mode: "poll" }],
    })
    const manager = new WatchManager(options, "/project", { storage: storage(), session: session(vi.fn(async () => ({ id: "msg_test" }))) })
    try {
      await manager.start()
      const summary = await manager.create({
        server: "fixture",
        name: "test.poll",
        arguments: {},
        mode: "poll",
        sessionID: "ses_caller",
      })
      expect(summary.sessionID).toBe("ses_caller")
    } finally {
      await manager.close()
      await fixture.close()
    }
  })

  it("allows only one concurrent caller to bind an unbound duplicate watch", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const bindingStarted = Promise.withResolvers<void>()
    const releaseBinding = Promise.withResolvers<void>()
    let delayed = false
    const originalBind = WatchStore.prototype.bindSessionID
    const bindSpy = vi.spyOn(WatchStore.prototype, "bindSessionID").mockImplementation(async function (this: WatchStore, ...args) {
      if (!delayed) {
        delayed = true
        bindingStarted.resolve()
        await releaseBinding.promise
      }
      return originalBind.apply(this, args)
    })
    const options = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", arguments: {}, mode: "poll" }],
    })
    const manager = new WatchManager(options, "/project", { storage: storage(), session: session(vi.fn(async () => ({ id: "msg_test" }))) })
    try {
      await manager.start()
      const first = manager.create({ server: "fixture", name: "test.poll", arguments: {}, mode: "poll", sessionID: "ses_a" })
      const second = manager.create({ server: "fixture", name: "test.poll", arguments: {}, mode: "poll", sessionID: "ses_b" })
      await bindingStarted.promise
      releaseBinding.resolve()
      const results = await Promise.allSettled([first, second])
      expect(results.filter((result) => result.status === "fulfilled")).toHaveLength(1)
      expect(results.filter((result) => result.status === "rejected")).toHaveLength(1)
      expect(["ses_a", "ses_b"]).toContain(manager.summary("watch-a")?.sessionID)
    } finally {
      releaseBinding.resolve()
      bindSpy.mockRestore()
      await manager.close()
      await fixture.close()
    }
  })

  it("removes a newly created watch that fails before accepting events", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const state = storage()
    const options = parseOptions({ servers: { fixture: { transport: "http", url: fixture.url } } })
    const manager = new WatchManager(options, "/project", { storage: state, session: session(vi.fn(async () => ({ id: "msg_test" }))) })
    try {
      await expect(manager.create({
        server: "fixture",
        name: "test.push",
        arguments: {},
        mode: "poll",
        sessionID: "ses_test",
      })).rejects.toThrow("does not support")
      expect(manager.list()).toEqual([])
      expect((await state.scan({ prefix: "" })).entries).toEqual([])
    } finally {
      await manager.close()
      await fixture.close()
    }
  })

  it("rejects and removes a create that finishes after shutdown", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const state = storage()
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const originalCreate = WatchStore.create.bind(WatchStore)
    const createSpy = vi.spyOn(WatchStore, "create").mockImplementation(async (...args) => {
      entered.resolve()
      await release.promise
      return originalCreate(...args)
    })
    const manager = new WatchManager(parseOptions({ servers: { fixture: { transport: "http", url: fixture.url } } }), "/project", {
      storage: state,
      session: session(vi.fn(async () => ({ id: "msg_test" }))),
    })
    try {
      const creating = manager.create({ server: "fixture", name: "test.poll", arguments: {}, mode: "poll", sessionID: "ses_test" })
      await entered.promise
      await manager.close()
      release.resolve()
      await expect(creating).rejects.toThrow("closed")
      expect(manager.list()).toEqual([])
      expect((await state.scan({ prefix: "" })).entries).toEqual([])
    } finally {
      release.resolve()
      createSpy.mockRestore()
      await manager.close()
      await fixture.close()
    }
  })

  it("rejects configured watch drift instead of silently keeping the old definition", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const state = storage()
    const firstOptions = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", arguments: { station: "a" }, mode: "poll" }],
    })
    const first = new WatchManager(firstOptions, "/project", { storage: state, session: session(vi.fn(async () => ({ id: "msg_test" }))) })
    await first.start()
    await first.close()

    const secondOptions = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", arguments: { station: "b" }, mode: "poll" }],
    })
    const second = new WatchManager(secondOptions, "/project", { storage: state, session: session(vi.fn(async () => ({ id: "msg_test" }))) })
    try {
      await expect(second.start()).rejects.toThrow("differs")
    } finally {
      await second.close()
      await fixture.close()
    }
  })

  it("treats removed optional configuration as drift", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const state = storage()
    const base = { id: "watch-a", server: "fixture", name: "test.poll", arguments: {}, mode: "poll" as const }
    const first = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ ...base, sessionID: "ses_old", payload: "full", ttlMs: 1000, maxAgeMs: 500 }],
    }), "/project", { storage: state, session: session(vi.fn(async () => ({ id: "msg_test" }))) })
    await first.start()
    await first.close()

    const second = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [base],
    }), "/project", { storage: state, session: session(vi.fn(async () => ({ id: "msg_test" }))) })
    try {
      await expect(second.start()).rejects.toThrow("differs")
    } finally {
      await second.close()
      await fixture.close()
    }
  })

  it("treats removing an explicit delivery mode as drift", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const state = storage()
    const base = { id: "watch-a", server: "fixture", name: "test.poll", arguments: {} }
    const first = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ ...base, mode: "poll" }],
    }), "/project", { storage: state, session: session(vi.fn(async () => ({ id: "msg_test" }))) })
    await first.start()
    await first.close()

    const second = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [base],
    }), "/project", { storage: state, session: session(vi.fn(async () => ({ id: "msg_test" }))) })
    try {
      await expect(second.start()).rejects.toThrow("differs")
    } finally {
      await second.close()
      await fixture.close()
    }
  })

  it("migrates legacy configured and conversational watch origins", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const { mkdtempSync, rmSync } = await import("node:fs")
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-mig-"))
    const fixture = await startEventsServer()
    const state = storage()
    await WatchStore.create(state, watchStateKey(dir, "watch-a"), "/project", {
      id: "watch-a", server: "fixture", name: "test.poll", arguments: {}, mode: "poll", sessionDelivery: "queue", maxEvents: 50,
    }, {}, dir)
    await WatchStore.create(state, watchStateKey(dir, "watch_generated"), "/project", {
      id: "watch_generated", server: "fixture", name: "test.poll", arguments: {}, mode: "poll", sessionDelivery: "queue", maxEvents: 50, sessionID: "ses_test",
    }, {}, dir)
    const manager = new WatchManager(parseOptions({ servers: { fixture: { transport: "http", url: fixture.url } }, stateDir: dir }), "/project", {
      storage: state,
      session: session(vi.fn(async () => ({ id: "msg_test" }))),
    })
    try {
      await manager.start()
      expect(manager.summary("watch-a")?.status).toBe("stopped")
      expect(manager.summary("watch_generated")?.status).toBe("active")
      expect((await WatchStore.load(state, watchStateKey(dir, "watch-a"), {}, dir, undefined, "/project"))?.definition.configured).toBe(true)
      expect((await WatchStore.load(state, watchStateKey(dir, "watch_generated"), {}, dir, undefined, "/project"))?.definition.configured).toBe(false)
    } finally {
      await manager.close()
      await fixture.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })

  it("stops a stored configured watch when its default is removed", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const state = storage()
    const firstOptions = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", arguments: {}, mode: "poll" }],
    })
    const first = new WatchManager(firstOptions, "/project", { storage: state, session: session(vi.fn(async () => ({ id: "msg_test" }))) })
    await first.start()
    await first.close()

    const second = new WatchManager(parseOptions({ servers: { fixture: { transport: "http", url: fixture.url } } }), "/project", {
      storage: state,
      session: session(vi.fn(async () => ({ id: "msg_test" }))),
    })
    try {
      await second.start()
      expect(second.summary("watch-a")?.status).toBe("stopped")
    } finally {
      await second.close()
      await fixture.close()
    }
  })

  it("fails closed without overwriting corrupt stored state", async () => {
    const { mkdtempSync, rmSync, mkdirSync, writeFileSync, readFileSync } = await import("node:fs")
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-corrupt-"))
    mkdirSync(dir, { recursive: true })
    writeFileSync(join(dir, "layout.json"), JSON.stringify({ v: 1, adapter: "opencode", stateDir: dir, createdAt: new Date().toISOString() }) + "\n")
    writeFileSync(join(dir, "watches.json"), "{ corrupt\n")
    const options = parseOptions({
      servers: { fixture: { transport: "http", url: "http://127.0.0.1:1/mcp" } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.event", arguments: {}, mode: "poll" }],
      stateDir: dir,
    })
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const manager = new WatchManager(options, "/project", { storage: storage(), session: session(synthetic) })

    await expect(manager.start()).rejects.toThrow()
    expect(synthetic).not.toHaveBeenCalled()
    await manager.close()
    rmSync(dir, { recursive: true, force: true })
  })

  it("surfaces corrupt checkpoint files instead of starting fresh", async () => {
    const fs = await import("node:fs")
    for (const file of ["cursors.json", "seen.json", "pending.json"] as const) {
      const dir = fs.mkdtempSync(join(tmpdir(), "oc-mcp-corrupt-"))
      fs.mkdirSync(dir, { recursive: true })
      fs.writeFileSync(join(dir, "layout.json"), JSON.stringify({ v: 1, adapter: "opencode", stateDir: dir, createdAt: new Date().toISOString() }) + "\n")
      fs.writeFileSync(join(dir, file), "{ corrupt\n")
      const before = fs.readFileSync(join(dir, file))
      const options = parseOptions({
        servers: { fixture: { transport: "http", url: "http://127.0.0.1:1/mcp" } },
        watches: [{ id: "watch-a", server: "fixture", name: "test.event", arguments: {}, mode: "poll" }],
        stateDir: dir,
      })
      const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
      const manager = new WatchManager(options, "/project", { storage: storage(), session: session(synthetic) })
      await expect(manager.start()).rejects.toThrow(/InvalidState/)
      expect(synthetic).not.toHaveBeenCalled()
      expect(manager.list()).toEqual([])
      // Adoption moves the flat files into state/; the corrupt content is untouched.
      expect(fs.readFileSync(join(dir, file)).equals(before)).toBe(true)
      await manager.close()
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })

  it.each(["poll", "push"] as const)("delivers one %s event and resumes without a duplicate after reload", async (mode) => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const state = storage()
    const options = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{
        id: "watch-a",
        server: "fixture",
        name: "test.event",
        arguments: {},
        mode,
        sessionID: "ses_test",
      }],
    })
    const firstSynthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const first = new WatchManager(options, "/project", { storage: state, session: session(firstSynthetic) })
    try {
      await first.start()
      await waitFor(() => firstSynthetic.mock.calls.length === 1)
      expect(firstSynthetic.mock.calls[0]?.[0]?.text).toContain(mode === "poll" ? "evt-poll" : "evt-push")
      expect(firstSynthetic.mock.calls[0]?.[0]?.text).not.toContain("PRIVATE BODY")
      expect(firstSynthetic.mock.calls[0]?.[0]).toMatchObject({ sessionID: "ses_test", delivery: "queue", resume: true })
      expect(first.summary("watch-a")?.cursor).toBe("c2")
    } finally {
      await first.close()
    }

    const secondSynthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const second = new WatchManager(options, "/project", { storage: state, session: session(secondSynthetic) })
    try {
      await second.start()
      await new Promise((resolve) => setTimeout(resolve, 200))
      expect(second.summary("watch-a")?.cursor).toBe("c2")
      expect(secondSynthetic).not.toHaveBeenCalled()
    } finally {
      await second.close()
      await fixture.close()
    }
  })

  it("stops cleanly while the initial watch is still starting", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const opened = Promise.withResolvers<void>()
    const closedRunners: Array<{close: () => Promise<void>}> = []
    const runnerSpy = vi.spyOn(EventsClient.prototype, "createRunner").mockImplementation((_spec, dispatch) => {
      opened.resolve()
      const runner = {
        status: "starting",
        position: null,
        closed: new Promise(() => {}),
        start: async () => {
          await dispatch({type: "stream.requested", nowMs: Date.now()})
        },
        openStream: async () => {},
        fetchPage: async () => {},
        relist: async () => {},
        stop: async () => {},
        close: vi.fn(async () => {}),
      }
      closedRunners.push(runner)
      return runner as never
    })
    const options = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", arguments: {}, mode: "poll", sessionID: "ses_test" }],
    })
    const manager = new WatchManager(options, "/project", { storage: storage(), session: session(vi.fn(async () => ({ id: "msg_test" }))) })
    try {
      const starting = manager.start()
      await waitFor(() => runnerSpy.mock.calls.length === 1)
      await expect(manager.stop("watch-a")).resolves.toMatchObject({ status: "stopped" })
      await starting
      expect(closedRunners).toHaveLength(1)
      expect(closedRunners[0]!.close).toHaveBeenCalled()
      expect(manager.summary("watch-a")?.status).toBe("stopped")
    } finally {
      runnerSpy.mockRestore()
      await manager.close()
      await fixture.close()
    }
  })

  it.each([false, true])("keeps stopped status while a pending batch drains (failure=%s)", async (failure) => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const options = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.event", arguments: {}, mode: "poll", sessionID: "ses_test" }],
    })
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const synthetic = vi.fn(async () => {
      entered.resolve()
      await release.promise
      if (failure) throw new Error("delivery failed")
      return { id: "msg_test" }
    })
    const manager = new WatchManager(options, "/project", { storage: storage(), session: session(synthetic) })
    try {
      await manager.start()
      await entered.promise
      await manager.stop("watch-a")
      release.resolve()
      await new Promise((resolve) => setTimeout(resolve, 50))
      expect(manager.summary("watch-a")?.status).toBe("stopped")
    } finally {
      release.resolve()
      await manager.close()
      await fixture.close()
    }
  })

  it("serializes concurrent stop and restart commands", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const options = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{
        id: "watch-race",
        server: "fixture",
        name: "test.event",
        arguments: {},
        mode: "poll",
        sessionID: "ses_test",
      }],
    })
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const manager = new WatchManager(options, "/project", { storage: storage(), session: session(synthetic) })
    try {
      await manager.start()
      await waitFor(() => synthetic.mock.calls.length === 1)
      const before = fixture.polls.length
      await Promise.all([manager.stop("watch-race"), manager.restart("watch-race")])
      await waitFor(() => fixture.polls.length > before)
      expect(manager.summary("watch-race")?.status).toBe("active")
    } finally {
      await manager.close()
      await fixture.close()
    }
  })

  it("restarts an active poll watch when maxEvents changes", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const options = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{
        id: "watch-update",
        server: "fixture",
        name: "test.event",
        arguments: {},
        mode: "poll",
        maxEvents: 50,
        sessionID: "ses_test",
      }],
    })
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const manager = new WatchManager(options, "/project", { storage: storage(), session: session(synthetic) })
    try {
      await manager.start()
      await waitFor(() => synthetic.mock.calls.length === 1)
      await manager.update("watch-update", { maxEvents: 1 })
      expect(fixture.polls.some((poll) => poll.maxEvents === 1)).toBe(true)
    } finally {
      await manager.close()
      await fixture.close()
    }
  })

  it("selects poll automatically for a configured poll-only event", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const options = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{
        id: "watch-auto",
        server: "fixture",
        name: "test.poll",
        arguments: {},
        sessionID: "ses_test",
      }],
    })
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const manager = new WatchManager(options, "/project", { storage: storage(), session: session(synthetic) })
    try {
      await manager.start()
      await waitFor(() => synthetic.mock.calls.length === 1)
      expect(manager.summary("watch-auto")?.mode).toBe("poll")
      expect(synthetic.mock.calls[0]?.[0]?.text).toContain("evt-poll")
    } finally {
      await manager.close()
      await fixture.close()
    }
  })

  it("verifies and delivers a signed webhook event", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const root = await mkdtemp(join(tmpdir(), "opencode-mcp-events-webhook-"))
    const keyFile = join(root, "key.pem")
    const certFile = join(root, "cert.pem")
    execFileSync("openssl", [
      "req", "-x509", "-newkey", "rsa:2048", "-nodes",
      "-keyout", keyFile, "-out", certFile, "-days", "1", "-subj", "/CN=127.0.0.1",
    ], { stdio: "ignore" })
    const port = await freePort()
    const state = storage()
    const options = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{
        id: "watch-webhook",
        server: "fixture",
        name: "test.webhook",
        arguments: {},
        sessionID: "ses_test",
      }],
      webhook: {
        publicUrl: `https://127.0.0.1:${port}/hooks`,
        host: "127.0.0.1",
        port,
        keyFile,
        certFile,
      },
      stateDir: root,
    })
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const manager = new WatchManager(options, "/project", { storage: state, session: session(synthetic) })
    try {
      await manager.start()
      await waitFor(() => synthetic.mock.calls.length === 1)
      expect(synthetic.mock.calls[0]?.[0]?.text).toContain("evt-webhook")
      expect(synthetic.mock.calls[0]?.[0]?.text).not.toContain("PRIVATE BODY")
      expect(manager.summary("watch-webhook")?.cursor).toBe("c2")
    } finally {
      await manager.close()
      await fixture.close()
      await rm(root, { recursive: true, force: true })
    }
  })
})
