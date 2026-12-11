import { describe, expect, it, vi } from "vitest"
import type { JSONRPCMessage, Transport, TransportSendOptions } from "@modelcontextprotocol/client"
import { EVENTS_EXTENSION, PROTOCOL_VERSION, SUBSCRIPTION_ID } from "@mcp-events/core"
import { parseOptions } from "../src/config.js"
import { WatchManager } from "../src/manager.js"
import { configureSeatIdentity, type SessionGateway } from "../src/session.js"
import { WatchStore, type MemoryStorage, type StorageJsonValue } from "../src/state.js"

const harness = vi.hoisted(() => ({ transport: undefined as unknown as Transport }))
vi.mock("../src/transport.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/transport.js")>()
  return { ...actual, createServerTransport: () => harness.transport }
})

class RestartTransport implements Transport {
  onmessage?: Transport["onmessage"]
  onclose?: Transport["onclose"]
  onerror?: Transport["onerror"]
  streams: Array<{ id: string | number; end: () => void; cursor: string | null }> = []
  private round = 0
  private restarted = false

  constructor(
    private readonly eventName = "test.event",
    private readonly eventData: Record<string, unknown> = { message: "m" },
  ) {}

  async start() {}
  async close() { this.onclose?.() }

  private respond(id: string | number, result: Record<string, unknown>) {
    this.onmessage?.({ jsonrpc: "2.0", id, result: { resultType: "complete", ...result } } as JSONRPCMessage)
  }

  private notify(id: string | number, kind: string, params: Record<string, unknown>) {
    this.onmessage?.({
      jsonrpc: "2.0",
      method: `notifications/events/${kind}`,
      params: { ...params, _meta: { [SUBSCRIPTION_ID]: id } },
    } as JSONRPCMessage)
  }

  private event(id: number) {
    return { eventId: `e${id}`, name: this.eventName, timestamp: "2026-01-01T00:00:00.000Z", data: { ...this.eventData, message: `m${id}` }, cursor: `c${id}` }
  }

  restart() {
    this.restarted = true
    for (const stream of this.streams.splice(0)) stream.end()
  }

  async send(message: JSONRPCMessage, options?: TransportSendOptions) {
    if (!("method" in message) || message.method === undefined) return
    if (!("id" in message) || message.id === undefined) return
    const id = message.id
    switch (message.method) {
      case "server/discover":
        this.respond(id, { supportedVersions: [PROTOCOL_VERSION], capabilities: { extensions: { [EVENTS_EXTENSION]: {} } } })
        return
      case "events/list":
        this.respond(id, {
          events: [{
            name: this.eventName,
            description: "Fixture event",
            delivery: ["poll", "push"],
            inputSchema: { type: "object", additionalProperties: true },
            payloadSchema: { type: "object", additionalProperties: true },
          }],
        })
        return
      case "events/stream": {
        const cursor = ((message.params ?? {}) as { cursor?: string | null }).cursor ?? null
        this.streams.push({ id, cursor, end: () => options?.onRequestStreamEnd?.() })
        const round = this.round++
        const eventId = this.restarted ? 100 + round : round + 1
        this.notify(id, "active", { cursor, truncated: false })
        this.notify(id, "event", this.event(eventId))
        return
      }
      case "notifications/cancelled":
      case "notifications/initialized":
        return
      default:
        this.respond(id, {})
    }
  }
}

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

async function waitFor(predicate: () => boolean, timeout = 5000): Promise<void> {
  const deadline = Date.now() + timeout
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error("Timed out waiting for condition")
    await new Promise((resolve) => setTimeout(resolve, 5))
  }
}

describe("WatchManager restart recovery", () => {
  it("reconnects two watches after two server restarts and delivers each event once", async () => {
    const transport = new RestartTransport()
    harness.transport = transport
    const delivered: string[] = []
    const session: SessionGateway = {
      list: async () => ({ data: [] }),
      get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
      synthetic: vi.fn(async (input: { metadata?: { eventIds?: string[] } }) => {
        delivered.push(...(input.metadata?.eventIds ?? []))
        return { id: "msg_test" }
      }),
    }
    const manager = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: "http://127.0.0.1:1/mcp" } },
      batchMs: 0,
      watches: [
        { id: "watch-a", server: "fixture", name: "test.event", arguments: { channel: "a" }, sessionID: "ses_test" },
        { id: "watch-b", server: "fixture", name: "test.event", arguments: { channel: "b" }, sessionID: "ses_test" },
      ],
    }), "/project", { storage: storage(), session })
    try {
      await manager.start()
      await waitFor(() => manager.summary("watch-a")?.status === "active" && manager.summary("watch-b")?.status === "active")
      await waitFor(() => delivered.length >= 2)

      transport.restart()
      await waitFor(() => transport.streams.length >= 2)
      transport.restart()
      await waitFor(() => transport.streams.length >= 2)
      await waitFor(() => manager.summary("watch-a")?.status === "active" && manager.summary("watch-b")?.status === "active")
      await waitFor(() => delivered.length >= 6)
      expect(new Set(delivered).size).toBe(6)
    } finally {
      await manager.close()
    }
  })

  it("drops a mail.addressed for another pin", async () => {
    configureSeatIdentity({ pin: "PinA" })
    try {
      const transport = new RestartTransport("mail.addressed", { recipient_pin: "PinB" })
      harness.transport = transport
      const synthetic = vi.fn(async () => ({ id: "msg_test" }))
      const session: SessionGateway = {
        list: async () => ({ data: [] }),
        get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
        synthetic,
      }
      const manager = new WatchManager(parseOptions({
        servers: { fixture: { transport: "http", url: "http://127.0.0.1:1/mcp" } },
        batchMs: 0,
        watches: [{ id: "watch-a", server: "fixture", name: "mail.addressed", arguments: {}, sessionID: "ses_test" }],
      }), "/project", { storage: storage(), session })
      try {
        await manager.start()
        await waitFor(() => manager.summary("watch-a")?.diagnostic?.includes("PinB") ?? false)
        expect(synthetic).not.toHaveBeenCalled()
      } finally {
        await manager.close()
      }
    } finally {
      configureSeatIdentity({})
    }
  })
})
