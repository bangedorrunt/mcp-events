import { describe, expect, it, vi } from "vitest"
import type { JSONRPCMessage, Transport, TransportSendOptions } from "@modelcontextprotocol/client"
import { EVENTS_EXTENSION, PROTOCOL_VERSION, SUBSCRIPTION_ID } from "@mcp-events/core"
import { parseOptions } from "../src/config.js"
import { WatchManager } from "../src/manager.js"
import { configureSeatIdentity, type SessionGateway } from "../src/session.js"
import { WatchStore, type MemoryStorage, type StorageJsonValue } from "../src/state.js"

const harness = vi.hoisted(() => ({ transport: undefined as unknown as () => Transport }))
vi.mock("../src/transport.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/transport.js")>()
  return { ...actual, createServerTransport: () => harness.transport() }
})

/** A fake server: every restart drops its sessions, so a transport created
 * against an older generation can no longer send. */
class RestartServer {
  private generation = 0
  private seq = 0
  refusing = false
  readonly transports: RestartTransport[] = []

  constructor(
    private readonly eventName = "test.event",
    private readonly eventData: Record<string, unknown> = { message: "m" },
  ) {}

  transport(): RestartTransport {
    const transport = new RestartTransport(this, this.generation)
    this.transports.push(transport)
    return transport
  }

  restart(): void {
    this.generation += 1
    for (const transport of this.transports.splice(0)) transport.invalidate()
  }

  stale(transport: RestartTransport, generation: number): boolean {
    return transport.invalidated || generation !== this.generation
  }

  name(): string { return this.eventName }
  event(): { eventId: string; name: string; timestamp: string; data: Record<string, unknown>; cursor: string } {
    this.seq += 1
    return {
      eventId: `e${this.seq}`,
      name: this.eventName,
      timestamp: "2026-01-01T00:00:00.000Z",
      data: { ...this.eventData, message: `m${this.seq}` },
      cursor: `c${this.seq}`,
    }
  }
}

class RestartTransport implements Transport {
  onmessage?: Transport["onmessage"]
  onclose?: Transport["onclose"]
  onerror?: Transport["onerror"]
  streams: Array<{ id: string | number; end: () => void }> = []
  invalidated = false

  constructor(
    private readonly server: RestartServer,
    private readonly generation: number,
  ) {}

  async start() {}
  async close() { this.onclose?.() }

  invalidate(): void {
    this.invalidated = true
    for (const stream of this.streams.splice(0)) stream.end()
  }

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

  async send(message: JSONRPCMessage, options?: TransportSendOptions) {
    if (!("method" in message) || message.method === undefined) return
    if (!("id" in message) || message.id === undefined) return
    if (message.method === "server/discover" && this.server.refusing) {
      throw new Error("Version negotiation probe failed: ECONNREFUSED")
    }
    if (this.server.stale(this, this.generation)) throw new Error("Session not found")
    const id = message.id
    switch (message.method) {
      case "server/discover":
        this.respond(id, { supportedVersions: [PROTOCOL_VERSION], capabilities: { extensions: { [EVENTS_EXTENSION]: {} } } })
        return
      case "events/list":
        this.respond(id, {
          events: [{
            name: this.server.name(),
            description: "Fixture event",
            delivery: ["poll", "push"],
            inputSchema: { type: "object", additionalProperties: true },
            payloadSchema: { type: "object", additionalProperties: true },
          }],
        })
        return
      case "events/stream": {
        const cursor = ((message.params ?? {}) as { cursor?: string | null }).cursor ?? null
        this.streams.push({ id, end: () => options?.onRequestStreamEnd?.() })
        this.notify(id, "active", { cursor, truncated: false })
        this.notify(id, "event", this.server.event())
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
    const server = new RestartServer()
    harness.transport = () => server.transport()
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

      server.restart()
      await waitFor(() => manager.summary("watch-a")?.status === "active" && manager.summary("watch-b")?.status === "active")
      await waitFor(() => delivered.length >= 4)

      server.restart()
      await waitFor(() => manager.summary("watch-a")?.status === "active" && manager.summary("watch-b")?.status === "active")
      await waitFor(() => delivered.length >= 6)
      expect(new Set(delivered).size).toBe(6)
    } finally {
      await manager.close()
    }
  })

  it("retries a refused connect until the server comes up", async () => {
    const server = new RestartServer()
    server.refusing = true
    harness.transport = () => server.transport()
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
      const started = manager.start()
      await new Promise((resolve) => setTimeout(resolve, 600))
      server.refusing = false
      await started
      await waitFor(() => manager.summary("watch-a")?.status === "active" && manager.summary("watch-b")?.status === "active", 15_000)
      await waitFor(() => delivered.length >= 2, 15_000)
      expect(new Set(delivered).size).toBe(2)
    } finally {
      await manager.close()
    }
  })

  it("recovers after a restart moments after start with a stopped sibling present", async () => {
    const server = new RestartServer()
    harness.transport = () => server.transport()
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
        { id: "watch-a", server: "fixture", name: "test.event", arguments: { channel: "a" }, sessionID: "ses_test", sessionDelivery: "steer" },
        { id: "watch-b", server: "fixture", name: "test.event", arguments: { channel: "b" }, sessionID: "ses_test" },
        { id: "watch-stopped", server: "fixture", name: "test.event", arguments: { channel: "c" }, sessionID: "ses_test" },
      ],
    }), "/project", { storage: storage(), session })
    try {
      await manager.start()
      await manager.stop("watch-stopped")
      await waitFor(() => manager.summary("watch-a")?.status === "active" && manager.summary("watch-b")?.status === "active")
      await waitFor(() => delivered.length >= 2)

      server.restart()
      await waitFor(() => manager.summary("watch-a")?.status === "active" && manager.summary("watch-b")?.status === "active", 15_000)
      await waitFor(() => delivered.length >= 4, 15_000)
      expect(new Set(delivered).size).toBe(4)
      expect(manager.summary("watch-stopped")?.status).toBe("stopped")
    } finally {
      await manager.close()
    }
  })

  it("recovers when a restart lands while the first connect is still refused", async () => {
    const server = new RestartServer()
    server.refusing = true
    harness.transport = () => server.transport()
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
      const started = manager.start()
      await new Promise((resolve) => setTimeout(resolve, 300))
      const restarting = manager.restart("watch-a")
      await new Promise((resolve) => setTimeout(resolve, 300))
      server.refusing = false
      await started
      await restarting
      await waitFor(() => manager.summary("watch-a")?.status === "active" && manager.summary("watch-b")?.status === "active", 15_000)
      await waitFor(() => delivered.length >= 2, 15_000)
    } finally {
      await manager.close()
    }
  })

  it("recovers when connects stay refused for a window after a restart", async () => {
    const server = new RestartServer()
    harness.transport = () => server.transport()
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

      server.refusing = true
      server.restart()
      await new Promise((resolve) => setTimeout(resolve, 1200))
      server.refusing = false
      await waitFor(() => manager.summary("watch-a")?.status === "active" && manager.summary("watch-b")?.status === "active", 20_000)
      await waitFor(() => delivered.length >= 4, 20_000)
      expect(new Set(delivered).size).toBe(4)
    } finally {
      await manager.close()
    }
  }, 30_000)

  it("keeps the start-retry timer referenced so an idle process still wakes", async () => {
    const server = new RestartServer()
    server.refusing = true
    harness.transport = () => server.transport()
    const session: SessionGateway = {
      list: async () => ({ data: [] }),
      get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
      synthetic: vi.fn(async () => ({ id: "msg_test" })),
    }
    const manager = new WatchManager(parseOptions({
      servers: { fixture: { transport: "http", url: "http://127.0.0.1:1/mcp" } },
      batchMs: 0,
      watches: [{ id: "watch-a", server: "fixture", name: "test.event", arguments: { channel: "a" }, sessionID: "ses_test" }],
    }), "/project", { storage: storage(), session })
    try {
      const started = manager.start()
      await waitFor(() => (manager.watches.get("watch-a")?.startRetryTimer !== undefined))
      const timer = manager.watches.get("watch-a")!.startRetryTimer as unknown as {hasRef?: () => boolean}
      expect(timer.hasRef?.()).not.toBe(false)
      server.refusing = false
      await started
      await waitFor(() => manager.summary("watch-a")?.status === "active", 15_000)
    } finally {
      await manager.close()
    }
  })

  it("drops a mail.addressed for another pin", async () => {
    configureSeatIdentity({ pin: "PinA" })
    try {
      const server = new RestartServer("mail.addressed", { recipient_pin: "PinB" })
      harness.transport = () => server.transport()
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
