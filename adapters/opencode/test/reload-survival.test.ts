import { mkdtempSync, readFileSync, readdirSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it } from "vitest"
import { parseOptions } from "../src/config.js"
import plugin from "../src/index.js"
import { watchStateKey } from "../src/state.js"
import { startReloadServer } from "./fixtures/reload-server.mjs"

async function waitFor(predicate: () => boolean, timeout = 5000): Promise<void> {
  const deadline = Date.now() + timeout
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error("Timed out waiting for reload condition")
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
}

function makeStorage(writeDelayMs: number) {
  const values = new Map<string, unknown>()
  let tail: Promise<void> = Promise.resolve()
  return {
    values,
    set: async (key: string, value: unknown) => {
      const run = tail.then(async () => {
        await new Promise((resolve) => setTimeout(resolve, writeDelayMs))
        values.set(key, value)
      })
      tail = run.catch(() => {})
      return run
    },
    get: async (key: string) => values.get(key),
    remove: async (key: string) => { values.delete(key) },
    scan: async () => ({ entries: [...values].map(([key, value]) => ({ key, value })) }),
  }
}

type Storage = ReturnType<typeof makeStorage>

function seedWatch(_storage: Storage, stateDir: string, id: string) {
  const { mkdirSync, writeFileSync, readFileSync, existsSync } = require("node:fs") as typeof import("node:fs")
  const storeDir = stateDir
  mkdirSync(storeDir, { recursive: true })
  const readJson = (name: string, fallback: any) => {
    try { return JSON.parse(readFileSync(join(storeDir, name), "utf8")) } catch { return fallback }
  }
  const writeJson = (name: string, value: unknown) => writeFileSync(join(storeDir, name), JSON.stringify(value) + "\n")
  if (!existsSync(join(storeDir, "layout.json"))) {
    writeJson("layout.json", { v: 1, adapter: "opencode", stateDir: storeDir, createdAt: new Date().toISOString() })
  }
  const watches = readJson("watches.json", { v: 1, watches: [] })
  if (!watches.watches.some((w: any) => w.id === id)) {
    watches.watches.push({
      id, server: "fixture", name: "test.push", arguments: { pin: id }, mode: "push",
      phase: "active", status: "starting", sessionDelivery: "queue", maxEvents: 50,
      configured: true, modeConfigured: true,
    })
    writeJson("watches.json", watches)
  }
  const cursors = readJson("cursors.json", { v: 1, cursors: {} })
  cursors.cursors[id] = { cursor: "carry-1", seq: 0 }
  writeJson("cursors.json", cursors)
  const seen = readJson("seen.json", { v: 1, max: 4096, ids: [] })
  if (!seen.ids.includes("evt-carry")) seen.ids.push("evt-carry")
  writeJson("seen.json", seen)
  if (!existsSync(join(storeDir, "pending.json"))) writeJson("pending.json", { v: 1, items: [], nextSeq: 0 })
  return id
}

function makeCtx(options: unknown, storage: Storage, stateDir: string) {
  const handlers: Record<string, (input: unknown, context: unknown) => Promise<unknown>> = {}
  return {
    options,
    location: { directory: stateDir },
    storage: {
      get: storage.get,
      set: storage.set as never,
      remove: storage.remove,
      scan: storage.scan as never,
    },
    session: {
      list: async () => ({
        data: [{
          id: "ses_root",
          time: { updated: 1 },
          location: { directory: stateDir },
        }],
      }),
      get: async ({ sessionID }: { sessionID: string }) => ({
        id: sessionID,
        time: { updated: 1 },
        location: { directory: stateDir },
      }),
      synthetic: async () => ({ id: "msg_test" }),
    },
    event: {
      subscribe: async function* () {
        yield { type: "session.inbox.delivered", data: { sessionID: "ses_root", inboxID: "msg_test" } }
      },
    },
    tool: {
      transform: async (callback: (editor: { add(tool: { name: string }): void }) => void) => {
        callback({ add: () => {} })
        return { dispose: async () => {} }
      },
    },
    rpc: Object.assign(
      () => ({ status: async () => ({ watches: [], warnings: [] }) }),
      {
        register: async (_definition: unknown, rpcHandlers: Record<string, (input: unknown, context: unknown) => Promise<unknown>>) => {
          Object.assign(handlers, rpcHandlers)
          return { dispose: async () => {}, events: { emit: async () => {} } }
        },
      },
    ),
    handlers,
  }
}

type SnapshotValue = {
  cursor: string | null;
  seen: unknown[];
  pending: unknown[];
  status?: unknown;
  stopped?: unknown;
  [key: string]: unknown;
};
function snapshots(stateDir: string): Array<{name: string; value: SnapshotValue}> {
  const storeDir = stateDir
  const readJson = (name: string) => {
    try { return JSON.parse(readFileSync(join(storeDir, name), "utf8")) } catch { return undefined }
  }
  const watches = readJson("watches.json")?.watches ?? []
  const cursors = readJson("cursors.json")?.cursors ?? {}
  const seen = readJson("seen.json")?.ids ?? []
  const pending = readJson("pending.json")?.items ?? []
  return watches.map((w: any) => ({
    name: w.id,
    value: {
      ...w,
      cursor: cursors[w.id]?.cursor ?? null,
      seen,
      pending: pending.filter((i: any) => i.watchKey === w.id),
    },
  }))
}

function watchStopped(stateDir: string, id: string): boolean {
  try {
    const watches = JSON.parse(readFileSync(join(stateDir, "watches.json"), "utf8")).watches ?? []
    const w = watches.find((x: any) => x.id === id)
    return w?.phase === "stopped"
  } catch { return false }
}

function storedSessionId(stateDir: string, id: string): string | undefined {
  try {
    const watches = JSON.parse(readFileSync(join(stateDir, "watches.json"), "utf8")).watches ?? []
    const w = watches.find((x: any) => x.id === id)
    return typeof w?.sessionID === "string" ? w.sessionID : undefined
  } catch { return undefined }
}

function serverOptionsWithoutWatches(url: string, stateDir: string) {
  return { servers: { fixture: { transport: "http", url } }, stateDir }
}

function serverOptions(url: string, stateDir: string, ids: string[], sessions: Record<string, string | undefined> = {}) {
  return parseOptions({
    servers: { fixture: { transport: "http", url } },
    watches: ids.map((id) => ({
      id,
      server: "fixture",
      name: "test.push",
      arguments: { pin: id },
      mode: "push" as const,
      sessionDelivery: "queue" as const,
      maxEvents: 50,
      ...(sessions[id] === undefined ? {} : { sessionID: sessions[id] }),
    })),
    stateDir,
    client: { heartbeatMs: 300_000, pollFloorMs: 10, retryMs: 10, maxRetries: 0, catalogAckTimeoutMs: 1000 },
  })
}

describe("reload survival", () => {
  it("T1 keeps one active stream per watch across three setup/deactivate cycles", { timeout: 30_000 }, async () => {
    const stateDir = mkdtempSync(join(tmpdir(), "oc-mcp-reload-"))
    const server = await startReloadServer({ streamDelayMs: 500 })
    try {
      const storage = makeStorage(20)
      const keys = [seedWatch(storage, stateDir, "mail-a"), seedWatch(storage, stateDir, "mail-b")]
      const options = serverOptions(server.url, stateDir, ["mail-a", "mail-b"])

      for (let cycle = 0; cycle < 2; cycle++) {
        const cleanup = await plugin.setup(makeCtx(options, storage, stateDir) as never)
        expect(cleanup).toBeTypeOf("function")
        // Event-driven: wait until both watches' stream requests have reached
        // the server before deactivating. A fixed sleep flakes under suite load
        // (the subscribes may not even be issued within the window, so the
        // streamOpens/abortedStreams counts never add up).
        await waitFor(() => server.state.streamOpens === (cycle + 1) * 2, 10_000)
        await cleanup!()
      }
      const lastCleanup = await plugin.setup(makeCtx(options, storage, stateDir) as never)
      try {
        await waitFor(() => snapshots(stateDir).length === 2
          && snapshots(stateDir).every((entry) => entry.value.status === "active"), 10_000)
        await waitFor(() => server.state.streamOpens === 6, 10_000)
        await waitFor(() => {
          const byKey = new Map(snapshots(stateDir).map((entry) => [entry.name, entry.value]))
          const a = byKey.get(keys[0]!)?.cursor
          const b = byKey.get(keys[1]!)?.cursor
          // Stream opens race: the 5th/6th server streams can land on either
          // watch, so accept either mapping and pin the cursor to its event below.
          return (a === "c-5" && b === "c-6") || (a === "c-6" && b === "c-5")
        }, 10_000)

        expect(server.state.openStreams).toBe(2)
        expect(server.state.abortedStreams).toBe(4)

        const files = snapshots(stateDir)
        expect(files.map((entry) => entry.name).sort()).toEqual([...keys].sort())
        const byKey = new Map(files.map((entry) => [entry.name, entry.value]))
        const first = byKey.get(keys[0]!)
        const second = byKey.get(keys[1]!)
        expect([first?.cursor, second?.cursor].sort()).toEqual(["c-5", "c-6"])
        for (const [entry, id] of [[first, keys[0]!], [second, keys[1]!]] as const) {
          expect(entry?.seen).toContain("evt-carry")
          // Each watch delivers exactly its own stream's event: the cursor
          // suffix matches the event suffix regardless of arrival order.
          const suffix = String(entry?.cursor).split("-")[1]
          expect(entry?.seen).toContain(`["${id}","evt-${suffix}"]`)
        }
      } finally {
        await lastCleanup!()
      }
    } finally {
      await server.close()
      rmSync(stateDir, { recursive: true, force: true })
    }
  })

  it("T2 deactivate aborts a pending subscribe and prevents a late write", async () => {
    const stateDir = mkdtempSync(join(tmpdir(), "oc-mcp-reload-"))
    const server = await startReloadServer({ streamDelayMs: 1000 })
    try {
      const storage = makeStorage(20)
      const key = seedWatch(storage, stateDir, "mail-a")
      const options = serverOptions(server.url, stateDir, ["mail-a"])

      const cleanup = await plugin.setup(makeCtx(options, storage, stateDir) as never)
      await waitFor(() => server.state.streamOpens === 1)
      await cleanup!()
      await waitFor(() => server.state.abortedStreams === 1, 2000)

      expect(server.state.abortedStreams).toBe(1)
      expect(server.state.openStreams).toBe(0)

      const before = JSON.stringify(snapshots(stateDir))
      await new Promise((resolve) => setTimeout(resolve, 1200))
      expect(JSON.stringify(snapshots(stateDir))).toEqual(before)
      const files = snapshots(stateDir)
      expect(files).toHaveLength(1)
      expect(files[0]!.value.cursor).toBe("carry-1")
      expect(files[0]!.value.seen).toEqual(["evt-carry"])
    } finally {
      await server.close()
      rmSync(stateDir, { recursive: true, force: true })
    }
  })

  it("T3 writes the starting snapshot before the stream opens", async () => {
    const stateDir = mkdtempSync(join(tmpdir(), "oc-mcp-reload-"))
    let atOpen: unknown
    const server = await startReloadServer({
      streamDelayMs: 600,
      onStreamOpen: () => { atOpen = snapshots(stateDir).map((entry) => entry.value.status) },
    })
    try {
      const storage = makeStorage(20)
      seedWatch(storage, stateDir, "mail-a")
      const options = serverOptions(server.url, stateDir, ["mail-a"])

      const cleanup = await plugin.setup(makeCtx(options, storage, stateDir) as never)
      await waitFor(() => server.state.streamOpens === 1)
      expect(atOpen).toEqual(["starting"])
      await cleanup!()
    } finally {
      await server.close()
      rmSync(stateDir, { recursive: true, force: true })
    }
  })

  it("T4 a reload gap must not persist stopped and a later reload restarts configured watches", { timeout: 30_000 }, async () => {
    const stateDir = mkdtempSync(join(tmpdir(), "oc-mcp-reload-"))
    const server = await startReloadServer({ streamDelayMs: 300 })
    try {
      const storage = makeStorage(0)
      const keys = [seedWatch(storage, stateDir, "mail-a"), seedWatch(storage, stateDir, "mail-b")]
      const full = serverOptions(server.url, stateDir, ["mail-a", "mail-b"])
      const gap = serverOptionsWithoutWatches(server.url, stateDir)

      const first = await plugin.setup(makeCtx(full, storage, stateDir) as never)
      await waitFor(() => snapshots(stateDir).length === 2
        && snapshots(stateDir).every((entry) => entry.value.status === "active"), 10_000)
      await first!()
      // Event-driven: the server observes both aborts before the gap
      // instance starts, so no half-closed stream skews the restart.
      await waitFor(() => server.state.openStreams === 0)
      const opened = server.state.streamOpens

      const second = await plugin.setup(makeCtx(gap, storage, stateDir) as never)
      // The gap instance really started both watches (subscribes reached the
      // server) before it is torn down: this is the raced state the test is
      // about, not a fixed 100ms guess that may expire before subscribing.
      await waitFor(() => server.state.streamOpens === opened + 2, 10_000)
      await second!()
      await waitFor(() => server.state.openStreams === 0)

      for (const key of keys) {
        expect(watchStopped(stateDir, key), `${key} must not be stopped by an instance reload`).toBe(false)
      }

      // Delivery during an earlier instance binds the root session into the
      // stored definition; a reload that omits it trips reconcileConfigured
      // ("differs from its stored definition") and never starts. Pass the
      // bound session through so the reload adopts it — the race that flaked
      // this test under parallel load was the flush winning past cleanup.
      const bound: Record<string, string | undefined> = {}
      for (const key of keys) bound[key] = storedSessionId(stateDir, key)
      const third = await plugin.setup(makeCtx(serverOptions(server.url, stateDir, ["mail-a", "mail-b"], bound), storage, stateDir) as never)
      try {
        await waitFor(() => {
          const current = snapshots(stateDir)
          return current.length === 2 && current.every((entry) => entry.value.status === "active")
        }, 10_000)
        expect(server.state.openStreams).toBe(2)
      } catch (error) {
        const dump = [
          "reloaded watches never reached active",
          `sessions=${JSON.stringify(keys.map((key) => [key, storedSessionId(stateDir, key)]))}`,
          `snapshots=${JSON.stringify(snapshots(stateDir).map((entry) => [entry.name, entry.value.status]))}`,
          `server=${JSON.stringify(server.state)}`,
        ].join(" | ")
        throw new Error(`${dump} :: ${(error as Error).message}`)
      } finally {
        await third!()
      }
    } finally {
      await server.close()
      rmSync(stateDir, { recursive: true, force: true })
    }
  })

  it("T6 removing a configured watch stops it without persisting a user stop", async () => {
    const stateDir = mkdtempSync(join(tmpdir(), "oc-mcp-reload-"))
    const server = await startReloadServer({ streamDelayMs: 300 })
    try {
      const storage = makeStorage(0)
      const key = seedWatch(storage, stateDir, "mail-a")
      const full = serverOptions(server.url, stateDir, ["mail-a"])
      const empty = serverOptions(server.url, stateDir, [])

      const first = await plugin.setup(makeCtx(full, storage, stateDir) as never)
      await waitFor(() => snapshots(stateDir)[0]?.value.status === "active")
      await first!()
      await new Promise((resolve) => setTimeout(resolve, 50))

      const second = await plugin.setup(makeCtx(empty, storage, stateDir) as never)
      await new Promise((resolve) => setTimeout(resolve, 100))
      expect(snapshots(stateDir)[0]?.value.status).toBe("stopped")
      expect(watchStopped(stateDir, key), "config removal is not a user stop").toBe(false)
      await second!()

      const third = await plugin.setup(makeCtx(full, storage, stateDir) as never)
      try {
        await waitFor(() => snapshots(stateDir)[0]?.value.status === "active")
      } finally {
        await third!()
      }
    } finally {
      await server.close()
      rmSync(stateDir, { recursive: true, force: true })
    }
  })

  it("T5 an explicit user stop survives a reload as stopped", async () => {
    const stateDir = mkdtempSync(join(tmpdir(), "oc-mcp-reload-"))
    const server = await startReloadServer({ streamDelayMs: 300 })
    try {
      const storage = makeStorage(0)
      const key = seedWatch(storage, stateDir, "mail-a")
      const options = serverOptions(server.url, stateDir, ["mail-a"])
      const ctx = makeCtx(options, storage, stateDir)

      const cleanup = await plugin.setup(ctx as never)
      await waitFor(() => snapshots(stateDir)[0]?.value.status === "active")
      await ctx.handlers.stop!({ id: "mail-a" }, {
        signal: new AbortController().signal,
        error: (_code: unknown, message: string) => { throw new Error(message) },
      })
      await cleanup!()
      await new Promise((resolve) => setTimeout(resolve, 50))
      expect(watchStopped(stateDir, key)).toBe(true)

      const reloadCtx = makeCtx(options, storage, stateDir)
      const reloadCleanup = await plugin.setup(reloadCtx as never)
      await new Promise((resolve) => setTimeout(resolve, 200))
      expect(watchStopped(stateDir, key)).toBe(true)
      expect(snapshots(stateDir)[0]?.value.status).toBe("stopped")
      await reloadCleanup!()
    } finally {
      await server.close()
      rmSync(stateDir, { recursive: true, force: true })
    }
  })
})
