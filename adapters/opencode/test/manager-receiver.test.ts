import { describe, expect, it, vi } from "vitest"
import { parseOptions } from "../src/config.js"
import type { SessionGateway } from "../src/session.js"
import type { MemoryStorage } from "../src/state.js"

const harness = vi.hoisted(() => ({ createReceiver: vi.fn(async () => { throw new Error("receiver unavailable") }) }))
vi.mock("../src/transport.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/transport.js")>()
  return { ...actual, createReceiver: harness.createReceiver }
})

import { WatchManager } from "../src/manager.js"

async function waitFor(predicate: () => boolean): Promise<void> {
  const deadline = Date.now() + 3000
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error("Timed out waiting for delivery")
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
}

describe("WatchManager webhook isolation", () => {
  it("does not start an unused webhook receiver for a poll watch", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    const values = new Map<string, unknown>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key) as never,
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    const synthetic = vi.fn(async () => ({ id: "msg_test" }))
    const session: SessionGateway = {
      list: async () => ({ data: [] }),
      get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
      synthetic,
    }
    const manager = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      webhook: { publicUrl: "https://callback.example.com/hooks", host: "127.0.0.1", port: 0 },
      watches: [{ id: "watch-a", server: "fixture", name: "test.poll", mode: "poll", sessionID: "ses_test" }],
      client: { pollFloorMs: 10 },
    }), "/project", { storage, session })
    try {
      await manager.start()
      await waitFor(() => synthetic.mock.calls.length === 1)
      expect(manager.summary("watch-a")?.status).toBe("active")
      expect(harness.createReceiver).not.toHaveBeenCalled()
    } finally {
      await manager.close()
      await fixture.close()
    }
  })
})
