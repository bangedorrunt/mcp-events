import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { afterEach, describe, expect, it, vi } from "vitest"
import { parseOptions } from "../src/config.js"
import { EventsClient } from "@mcp-events/core"
import type { ClientMsg } from "@mcp-events/core"
import { recordDelivery, type DeliveryLogRow } from "../src/delivery-log.js"
import { WatchManager } from "../src/manager.js"
import type { SessionGateway } from "../src/session.js"
import { WatchStore, type MemoryStorage, type StorageJsonValue } from "../src/state.js"

const row: DeliveryLogRow = {
  ts: "2026-11-26T10:00:00Z",
  watch: "watch-a",
  name: "test.event",
  event_id: "evt-1",
  cursor: "cursor-1",
}

const originalLogPath = process.env.MCP_EVENTS_DELIVERY_LOG

afterEach(() => {
  if (originalLogPath === undefined) delete process.env.MCP_EVENTS_DELIVERY_LOG
  else process.env.MCP_EVENTS_DELIVERY_LOG = originalLogPath
  vi.restoreAllMocks()
})

describe("delivery log", () => {
  it("writes one row when MCP_EVENTS_DELIVERY_LOG is set and none when it is unset", () => {
    const dir = mkdtempSync(join(tmpdir(), "mcp-events-delivery-log-"))
    try {
      const path = join(dir, "deliveries.jsonl")
      process.env.MCP_EVENTS_DELIVERY_LOG = path
      recordDelivery(row)
      expect(readFileSync(path, "utf8")).toBe(`${JSON.stringify(row)}\n`)

      rmSync(path)
      delete process.env.MCP_EVENTS_DELIVERY_LOG
      recordDelivery(row)
      expect(existsSync(path)).toBe(false)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })

  it("writes the row before the checkpoint", async () => {
    const dir = mkdtempSync(join(tmpdir(), "mcp-events-delivery-log-"))
    const logPath = join(dir, "deliveries.jsonl")
    process.env.MCP_EVENTS_DELIVERY_LOG = logPath
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    let report!: (msg: ClientMsg) => void | Promise<void>
    vi.spyOn(EventsClient.prototype, "createRunner").mockImplementation((_spec, dispatch) => {
      report = dispatch
      return {
        status: "active",
        position: null,
        closed: new Promise<void>(() => {}),
        start: () => {
          void dispatch({type: "stream.active", next: null, truncated: false, nowMs: Date.now()})
        },
        openStream: async () => {},
        fetchPage: async () => {},
        relist: async () => {},
        stop: async () => {},
        close: async () => {},
      } as never
    })
    const values = new Map<string, StorageJsonValue>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key),
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [...values].map(([key, value]) => ({ key, value })) }),
    }
    const session: SessionGateway = {
      list: async () => ({ data: [] }),
      get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
      synthetic: async () => ({ id: "msg_test" }),
    }
    const manager = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.push", mode: "push", sessionID: "ses_test" }],
      batchMs: 1000,
    }), "/project", { storage, session })
    try {
      await manager.start()
      expect(report).toBeTypeOf("function")
      const entry = (manager as unknown as {watches: Map<string, {store: WatchStore}>}).watches.get("watch-a")!
      const deliver = (manager as unknown as {deliverObservation: (entry: unknown, obs: unknown) => Promise<void>}).deliverObservation.bind(manager)
      const checkpoint = (manager as unknown as {checkpointWrite: (entry: unknown, cursor: string | null) => Promise<void>}).checkpointWrite.bind(manager)
      // The fold delivers before it checkpoints (proven in core); the adapter
      // must persist the log row on deliver and hold the cursor while the
      // batch is still pending (deferred, not skipped).
      await deliver(entry as never, {
        watch: "watch-a", kind: "event", eventId: "evt-ordered", cursor: "cursor-1",
        name: "test.push", timestampMs: Date.parse("2026-11-26T10:00:00Z"), data: {message: "PRIVATE BODY"},
      })
      expect(readFileSync(logPath, "utf8")).toContain("evt-ordered")
      expect(readFileSync(logPath, "utf8")).not.toContain("PRIVATE BODY")
      const setCursor = vi.spyOn(entry.store, "setCursor")
      await checkpoint(entry as never, "cursor-1")
      expect(setCursor).not.toHaveBeenCalled()
      expect(entry.store.cursor).toBe(null)
      expect(JSON.parse(readFileSync(logPath, "utf8")).cursor).toBe("cursor-1")
    } finally {
      await manager.close()
      await fixture.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
