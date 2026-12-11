import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { beforeEach, afterEach } from "vitest"

let prev: string | undefined
let dir: string | undefined

beforeEach(() => {
  delete process.env.FLYWHEEL_MCP_PIN
  delete process.env.FLYWHEEL_SESSION_ID
  prev = process.env.XDG_CONFIG_HOME
  dir = mkdtempSync(join(tmpdir(), "oc-mcp-xdg-"))
  process.env.XDG_CONFIG_HOME = dir
})

afterEach(async () => {
  if (prev === undefined) delete process.env.XDG_CONFIG_HOME
  else process.env.XDG_CONFIG_HOME = prev
  if (dir) rmSync(dir, { recursive: true, force: true })
  dir = undefined
  try {
    const mod = await import("../src/state.js")
    mod.__resetWatchStoreRegistry?.()
  } catch {}
})
