import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { afterEach, describe, expect, it, vi } from "vitest"
import { parseOptions } from "../src/config.js"
import { EventsClient, type Observation } from "../src/core/client.js"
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
    const closed = Promise.withResolvers<void>()
    let deliver: ((observation: Observation) => Promise<void> | void) | undefined
    let checkpoint: ((cursor: string | null) => Promise<void> | void) | undefined
    let logAtCheckpoint: string | undefined
    vi.spyOn(EventsClient.prototype, "watch").mockImplementation((_options, onObservation, onCheckpoint) => {
      deliver = (observation) => onObservation(observation, new AbortController().signal)
      checkpoint = (cursor) => {
        logAtCheckpoint = existsSync(logPath) ? readFileSync(logPath, "utf8") : undefined
        return onCheckpoint?.(cursor, new AbortController().signal)
      }
      return {
        ready: Promise.resolve(),
        closed: closed.promise,
        cursor: null,
        status: "active",
        replayComplete: false,
        options: {},
        stop: async () => { closed.resolve() },
      }
    })
    const originalAccept = WatchStore.prototype.accept
    vi.spyOn(WatchStore.prototype, "accept").mockImplementation(function (this: WatchStore, observation) {
      const accepted = originalAccept.call(this, observation)
      void accepted.then(() => queueMicrotask(() => checkpoint?.("cursor-1")))
      return accepted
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
      expect(deliver).toBeTypeOf("function")
      expect(checkpoint).toBeTypeOf("function")
      const delivering = deliver!({
        type: "event",
        event: {
          eventId: "evt-ordered",
          name: "test.push",
          timestamp: "2026-11-26T10:00:00Z",
          data: { message: "PRIVATE BODY" },
          cursor: "cursor-1",
        },
      })
      await delivering
      expect(logAtCheckpoint).toContain("evt-ordered")
      expect(logAtCheckpoint).not.toContain("PRIVATE BODY")
      expect(logAtCheckpoint).toContain("\"watch\":\"watch-a\"")
    } finally {
      await manager.close()
      await fixture.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
