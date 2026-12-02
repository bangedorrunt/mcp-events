import { describe, expect, it, vi } from "vitest"
import { parseOptions } from "../src/config.js"
import { EventsClient } from "@mcp-events/core"
import { WebhookReceiver } from "@mcp-events/core"
import type { SessionGateway } from "../src/session.js"
import type { MemoryStorage } from "../src/state.js"

const harness = vi.hoisted(() => ({ transportCalls: 0 }))

vi.mock("../src/transport.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/transport.js")>()
  return {
    ...actual,
    createServerTransport: (...args: Parameters<typeof actual.createServerTransport>) => {
      harness.transportCalls++
      return actual.createServerTransport(...args)
    },
  }
})

import { WatchManager } from "../src/manager.js"

async function waitFor(predicate: () => boolean): Promise<void> {
  const deadline = Date.now() + 3000
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error("Timed out waiting for watches")
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
}

describe("WatchManager connections", () => {
  it("shares one client when two watches race through receiver startup", async () => {
    const { startEventsServer } = await import("./fixtures/events-server.mjs")
    const fixture = await startEventsServer()
    let release!: () => void
    const gate = new Promise<void>((resolve) => { release = resolve })
    const originalStart = WebhookReceiver.prototype.start
    const start = vi.spyOn(WebhookReceiver.prototype, "start").mockImplementation(function (this: WebhookReceiver) {
      return gate.then(() => originalStart.call(this))
    })
    const closed = Promise.withResolvers<void>()
    vi.spyOn(EventsClient.prototype, "createRunner").mockImplementation((_spec, report) => ({
      status: "active",
      position: null,
      closed: closed.promise,
      start: () => {
        void report({type: "stream.active", next: null, truncated: false, nowMs: Date.now()})
      },
      openStream: async () => {},
      fetchPage: async () => {},
      relist: async () => {},
      stop: async () => {},
      close: async () => { closed.resolve() },
    }) as never)
    const values = new Map<string, unknown>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key) as never,
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    const session: SessionGateway = {
      list: async () => ({ data: [] }),
      get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
      synthetic: async () => ({ id: "msg_test" }),
    }
    const options = parseOptions({
      servers: { fixture: { transport: "http", url: fixture.url } },
      webhook: { publicUrl: "https://callback.example.com/hooks", host: "127.0.0.1", port: 0 },
      watches: [
        { id: "watch-a", server: "fixture", name: "test.webhook", arguments: { channel: "a" }, mode: "webhook", sessionID: "ses_test" },
        { id: "watch-b", server: "fixture", name: "test.webhook", arguments: { channel: "b" }, mode: "webhook", sessionID: "ses_test" },
      ],
    })
    const manager = new WatchManager(options, "/project", { storage, session })
    try {
      const starting = manager.start()
      await waitFor(() => start.mock.calls.length === 1)
      release()
      await starting
      await waitFor(() => manager.list().every((watch) => watch.status === "active"))
      expect(harness.transportCalls).toBe(1)
    } finally {
      release()
      await manager.close()
      await fixture.close()
      vi.restoreAllMocks()
    }
  })
})
