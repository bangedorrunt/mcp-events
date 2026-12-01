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

function seedWatch(storage: Storage, stateDir: string, id: string) {
  const key = watchStateKey(stateDir, id)
  storage.values.set(key, {
    version: 1,
    directory: stateDir,
    definition: {
      id,
      server: "fixture",
      name: "test.push",
      arguments: { pin: id },
      mode: "push",
      autoMode: false,
      configured: true,
      modeConfigured: true,
      sessionDelivery: "queue",
      maxEvents: 50,
    },
    cursor: "carry-1",
    pending: [],
    seen: ["evt-carry"],
    stopped: false,
    status: "starting",
  })
  return key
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

function snapshots(stateDir: string) {
  return readdirSync(stateDir)
    .filter((name) => name.endsWith(".watch.json"))
    .map((name) => ({ name, value: JSON.parse(readFileSync(join(stateDir, name), "utf8")) }))
}

function serverOptionsWithoutWatches(url: string, stateDir: string) {
  return { servers: { fixture: { transport: "http", url } }, stateDir }
}

function serverOptions(url: string, stateDir: string, ids: string[]) {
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
    })),
    stateDir,
    client: { heartbeatMs: 300_000, pollFloorMs: 10, retryMs: 10, maxRetries: 0, catalogAckTimeoutMs: 1000 },
  })
}

describe("reload survival", () => {
  it("T1 keeps one active stream per watch across three setup/deactivate cycles", async () => {
    const stateDir = mkdtempSync(join(tmpdir(), "oc-mcp-reload-"))
    const server = await startReloadServer({ streamDelayMs: 500 })
    try {
      const storage = makeStorage(20)
      const keys = [seedWatch(storage, stateDir, "mail-a"), seedWatch(storage, stateDir, "mail-b")]
      const options = serverOptions(server.url, stateDir, ["mail-a", "mail-b"])

      for (let cycle = 0; cycle < 2; cycle++) {
        const cleanup = await plugin.setup(makeCtx(options, storage, stateDir) as never)
        expect(cleanup).toBeTypeOf("function")
        await new Promise((resolve) => setTimeout(resolve, 100))
        await cleanup!()
      }
      const lastCleanup = await plugin.setup(makeCtx(options, storage, stateDir) as never)
      try {
        await waitFor(() => snapshots(stateDir).length === 2
          && snapshots(stateDir).every((entry) => entry.value.status === "active"), 10_000)
        await waitFor(() => server.state.streamOpens === 6, 10_000)
        await waitFor(() => {
          const byKey = new Map(snapshots(stateDir).map((entry) => [entry.name.replace(".watch.json", ""), entry.value]))
          return byKey.get(keys[0])?.cursor === "c-5" && byKey.get(keys[1])?.cursor === "c-6"
        }, 10_000)

        expect(server.state.openStreams).toBe(2)
        expect(server.state.abortedStreams).toBe(4)

        const files = snapshots(stateDir)
        expect(files.map((entry) => entry.name).sort()).toEqual(keys.map((key) => `${key}.watch.json`).sort())
        const byKey = new Map(files.map((entry) => [entry.name.replace(".watch.json", ""), entry.value]))
        const first = byKey.get(keys[0])
        const second = byKey.get(keys[1])
        expect(first.cursor).toBe("c-5")
        expect(second.cursor).toBe("c-6")
        expect(first.seen).toContain("evt-carry")
        expect(first.seen).toContain("evt-5")
        expect(second.seen).toContain("evt-carry")
        expect(second.seen).toContain("evt-6")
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

      const before = JSON.stringify(storage.values.get(key))
      await new Promise((resolve) => setTimeout(resolve, 1200))
      expect(storage.values.get(key)).toEqual(JSON.parse(before))
      const files = snapshots(stateDir)
      expect(files).toHaveLength(1)
      expect(files[0].value.cursor).toBe("carry-1")
      expect(files[0].value.seen).toEqual(["evt-carry"])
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

  it("T4 a reload gap must not persist stopped and a later reload restarts configured watches", async () => {
    const stateDir = mkdtempSync(join(tmpdir(), "oc-mcp-reload-"))
    const server = await startReloadServer({ streamDelayMs: 300 })
    try {
      const storage = makeStorage(0)
      const keys = [seedWatch(storage, stateDir, "mail-a"), seedWatch(storage, stateDir, "mail-b")]
      const full = serverOptions(server.url, stateDir, ["mail-a", "mail-b"])
      const gap = serverOptionsWithoutWatches(server.url, stateDir)

      const first = await plugin.setup(makeCtx(full, storage, stateDir) as never)
      await waitFor(() => snapshots(stateDir).length === 2
        && snapshots(stateDir).every((entry) => entry.value.status === "active"))
      await first!()
      await new Promise((resolve) => setTimeout(resolve, 50))

      const second = await plugin.setup(makeCtx(gap, storage, stateDir) as never)
      await new Promise((resolve) => setTimeout(resolve, 100))
      await second!()
      await new Promise((resolve) => setTimeout(resolve, 50))

      for (const key of keys) {
        expect((storage.values.get(key) as { stopped: boolean }).stopped, `${key} must not be stopped by an instance reload`).toBe(false)
      }

      const third = await plugin.setup(makeCtx(full, storage, stateDir) as never)
      try {
        await waitFor(() => snapshots(stateDir).every((entry) => entry.value.status === "active"))
        expect(server.state.openStreams).toBe(2)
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
      expect((storage.values.get(key) as { stopped: boolean }).stopped, "config removal is not a user stop").toBe(false)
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
      await ctx.handlers.stop({ id: "mail-a" }, {
        signal: new AbortController().signal,
        error: (_code: unknown, message: string) => { throw new Error(message) },
      })
      await cleanup!()
      await new Promise((resolve) => setTimeout(resolve, 50))
      expect((storage.values.get(key) as { stopped: boolean }).stopped).toBe(true)

      const reloadCtx = makeCtx(options, storage, stateDir)
      const reloadCleanup = await plugin.setup(reloadCtx as never)
      await new Promise((resolve) => setTimeout(resolve, 200))
      expect((storage.values.get(key) as { stopped: boolean }).stopped).toBe(true)
      expect(snapshots(stateDir)[0]?.value.status).toBe("stopped")
      await reloadCleanup!()
    } finally {
      await server.close()
      rmSync(stateDir, { recursive: true, force: true })
    }
  })
})
