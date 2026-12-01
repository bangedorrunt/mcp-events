import { describe, expect, it, vi } from "vitest"
import { parseOptions } from "../src/config.js"
import type { SessionGateway } from "../src/session.js"
import type { MemoryStorage } from "../src/state.js"

const harness = vi.hoisted(() => {
  let release!: () => void
  const gate = new Promise<void>((resolve) => { release = resolve })
  const receiver = {
    start: vi.fn(() => gate),
    close: vi.fn(async () => {}),
  }
  return { receiver, release }
})

vi.mock("../src/transport.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/transport.js")>()
  return { ...actual, createReceiver: vi.fn(async () => harness.receiver) }
})

import { WatchManager } from "../src/manager.js"

async function waitFor(predicate: () => boolean): Promise<void> {
  const deadline = Date.now() + 2000
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error("Timed out waiting for receiver startup")
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
}

describe("WatchManager shutdown", () => {
  it("closes a receiver that finishes starting after shutdown", async () => {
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
      get: async () => { throw new Error("unused") },
      synthetic,
    }
    const options = parseOptions({
      servers: { fixture: { transport: "http", url: "http://127.0.0.1:1/mcp" } },
      webhook: { publicUrl: "https://callback.example.com/hooks", host: "127.0.0.1", port: 0 },
      watches: [{ id: "watch-a", server: "fixture", name: "test.event", arguments: {}, mode: "webhook" }],
    })
    const manager = new WatchManager(options, "/project", { storage, session })

    const starting = (manager as unknown as { ensureReceiver(): Promise<unknown> }).ensureReceiver()
    await waitFor(() => harness.receiver.start.mock.calls.length === 1)
    const closing = manager.close()
    harness.release()
    await Promise.allSettled([starting, closing])

    expect(harness.receiver.close).toHaveBeenCalledOnce()
    expect((manager as unknown as { connections: Map<string, unknown> }).connections.size).toBe(0)
    expect(synthetic).not.toHaveBeenCalled()
  })
})
