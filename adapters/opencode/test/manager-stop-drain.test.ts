import { describe, expect, it, vi } from "vitest"
import { parseOptions } from "../src/config.js"
import { EventsClient } from "@mcp-events/core"
import type { ClientMsg } from "@mcp-events/core"
import type { SessionGateway } from "../src/session.js"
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
    if (Date.now() >= deadline) throw new Error("Timed out waiting for delivery")
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
}

describe("WatchManager stop drain", () => {
  it("accepts a delivery that arrives while the watch is stopping", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const closed = Promise.withResolvers<void>()
    let report!: (msg: ClientMsg) => void | Promise<void>
    vi.spyOn(EventsClient.prototype, "createRunner").mockImplementation((_spec, dispatch) => {
      report = dispatch
      return {
        status: "active",
        position: null,
        closed: closed.promise,
        start: async () => {
          await dispatch({type: "stream.active", next: null, truncated: false, nowMs: Date.now()})
        },
        openStream: async () => {},
        fetchPage: async () => {},
        relist: async () => {},
        stop: async () => {},
        close: async () => {
          // A delivery racing stop still lands: the fold accepts it while
          // teardown runs, and the pending batch drains afterwards.
          await report({
            type: "stream.event",
            event: {eventId: "evt-queued", cursor: "c2", watch: "watch-a", kind: "event", name: "test.push", timestampMs: Date.parse("2026-11-26T10:00:00Z"), data: {message: "queued before stop"}},
          })
          closed.resolve()
        },
      } as never
    })
    const synthetic = vi.fn(async () => ({ id: "msg_test" }))
    const session: SessionGateway = {
      list: async () => ({ data: [] }),
      get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
      synthetic,
    }
    const manager = new (await import("../src/manager.js")).WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      watches: [{ id: "watch-a", server: "fixture", name: "test.push", mode: "push", sessionID: "ses_test" }],
      batchMs: 1,
    }), "/project", { storage: storage(), session })
    try {
      await manager.start()
      await manager.stop("watch-a")
      await waitFor(() => synthetic.mock.calls.length === 1)
      expect(manager.summary("watch-a")?.pending).toBe(0)
      expect(manager.summary("watch-a")?.status).toBe("stopped")
    } finally {
      await manager.close()
      await fixture.close()
      vi.restoreAllMocks()
    }
  })
})
