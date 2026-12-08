import { existsSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import plugin from "../src/index.js"

let prevEnv: string | undefined
let projectDir: string

beforeEach(() => {
  prevEnv = process.env.MCP_EVENTS_CONFIG
  delete process.env.MCP_EVENTS_CONFIG
  projectDir = mkdtempSync(join(tmpdir(), "oc-env-config-"))
})

afterEach(async () => {
  if (prevEnv === undefined) delete process.env.MCP_EVENTS_CONFIG
  else process.env.MCP_EVENTS_CONFIG = prevEnv
  rmSync(projectDir, { recursive: true, force: true })
  vi.restoreAllMocks()
})

function fakeCtx(options: unknown) {
  const values = new Map<string, unknown>()
  const tools: Array<{ name: string }> = []
  const rpcRegister = vi.fn(async () => ({ dispose: vi.fn(async () => {}), events: { emit: vi.fn(async () => {}) } }))
  const rpc = Object.assign(
    vi.fn(() => ({ status: async () => ({ watches: [], warnings: [] }) })),
    { register: rpcRegister },
  )
  const toolTransform = vi.fn(async (callback: (editor: { add(tool: { name: string }): void }) => void) => {
    callback({ add: (tool) => tools.push(tool) })
    return { dispose: vi.fn(async () => {}) }
  })
  const ctx = {
    options,
    location: { directory: projectDir },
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
    tool: { transform: toolTransform },
    rpc,
  }
  return { ctx, rpcRegister, toolTransform, tools }
}

describe("OpenCode plugin env config", () => {
  it("loads watches from MCP_EVENTS_CONFIG when inline options carry no config", async () => {
    const configPath = join(projectDir, "mcp-events.json")
    writeFileSync(configPath, JSON.stringify({ servers: {}, watches: [], stateDir: "env-state" }))
    process.env.MCP_EVENTS_CONFIG = configPath
    const { ctx } = fakeCtx({ servers: {}, stateDir: "inline-state" })

    const cleanup = await plugin.setup(ctx as never)

    expect(existsSync(join(projectDir, "env-state", "load-marker.json"))).toBe(true)
    expect(existsSync(join(projectDir, "inline-state", "load-marker.json"))).toBe(false)
    await cleanup?.()
  })

  it("stays quiet with no inline config and no MCP_EVENTS_CONFIG", async () => {
    const log = vi.spyOn(console, "log").mockImplementation(() => {})
    const { ctx, rpcRegister, toolTransform } = fakeCtx({ servers: {} })
    const xdg = process.env.XDG_CONFIG_HOME!

    const cleanup = await plugin.setup(ctx as never)

    expect(typeof cleanup).toBe("function")
    expect(log).not.toHaveBeenCalled()
    expect(rpcRegister).not.toHaveBeenCalled()
    expect(toolTransform).not.toHaveBeenCalled()
    expect(readdirSync(projectDir)).toEqual([])
    expect(readdirSync(xdg)).toEqual([])
    await cleanup?.()
    expect(readdirSync(xdg)).toEqual([])
  })

  it("serves stored watches when no current config names any", async () => {
    const error = vi.spyOn(console, "error").mockImplementation(() => {})
    const { mkdirSync, writeFileSync } = await import("node:fs")
    const { join: joinPath } = await import("node:path")
    mkdirSync(joinPath(projectDir, "s"), { recursive: true })
    writeFileSync(
      joinPath(projectDir, "s", "watches.json"),
      JSON.stringify({ v: 1, watches: [{ id: "old", server: "gone", name: "test.push", arguments: {} }] }),
    )
    const { ctx, rpcRegister } = fakeCtx({ servers: {}, stateDir: "s" })

    const cleanup = await plugin.setup(ctx as never)

    expect(typeof cleanup).toBe("function")
    expect(rpcRegister).toHaveBeenCalled()
    expect(existsSync(join(projectDir, "s", "load-marker.json"))).toBe(true)
    await cleanup?.()
    error.mockRestore()
  })
})
