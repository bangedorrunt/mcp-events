import { describe, expect, it, vi } from "vitest"
import plugin from "../src/index.js"
import { McpEvents } from "../src/rpc.js"

describe("OpenCode plugin lifecycle", () => {
  it("registers RPC and model tools, then disposes them on cleanup", async () => {
    const tools: Array<{ name: string }> = []
    const dispose = vi.fn(async () => {})
    const toolDispose = vi.fn(async () => {})
    const register = vi.fn(async () => ({ dispose, events: { emit: vi.fn(async () => {}) } }))
    const rpc = Object.assign(
      () => ({ status: async () => ({ watches: [], warnings: [] }) }),
      { register },
    )
    const values = new Map<string, unknown>()
    const ctx = {
      options: { servers: {}, watches: [] },
      location: { directory: "/project" },
      storage: {
        get: async (key: string) => values.get(key),
        set: async (key: string, value: unknown) => { values.set(key, value) },
        remove: async (key: string) => { values.delete(key) },
        scan: async () => ({ entries: [] }),
      },
      session: {
        list: async () => ({ data: [] }),
        get: async () => { throw new Error("missing") },
        synthetic: async () => { throw new Error("unused") },
      },
      tool: {
        transform: async (callback: (editor: { add(tool: { name: string }): void }) => void) => {
          callback({ add: (tool) => tools.push(tool) })
          return { dispose: toolDispose }
        },
      },
      rpc,
    }

    const cleanup = await plugin.setup(ctx as never)

    expect(register).toHaveBeenCalledWith(McpEvents, expect.any(Object))
    expect(tools.map((tool) => tool.name)).toEqual([
      "mcp_events_discover",
      "mcp_events_start",
      "mcp_events_list",
      "mcp_events_update",
      "mcp_events_stop",
      "mcp_events_restart",
    ])

    await cleanup?.()
    expect(dispose).toHaveBeenCalledOnce()
    expect(toolDispose).toHaveBeenCalledOnce()
  })

  it("disposes RPC when tool registration fails during setup", async () => {
    const dispose = vi.fn(async () => {})
    const rpc = Object.assign(
      () => ({ status: async () => ({ watches: [], warnings: [] }) }),
      { register: async () => ({ dispose, events: { emit: vi.fn(async () => {}) } }) },
    )
    const ctx = {
      options: { servers: {}, watches: [] },
      location: { directory: "/project" },
      storage: {
        get: async () => undefined,
        set: async () => {},
        remove: async () => {},
        scan: async () => ({ entries: [] }),
      },
      session: {
        list: async () => ({ data: [] }),
        get: async () => { throw new Error("unused") },
        synthetic: async () => { throw new Error("unused") },
      },
      rpc,
      tool: { transform: async () => { throw new Error("tool registration failed") } },
    }

    await expect(plugin.setup(ctx as never)).rejects.toThrow("tool registration failed")
    expect(dispose).toHaveBeenCalledOnce()
  })
})
