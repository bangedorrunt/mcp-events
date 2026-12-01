import { mkdtempSync, readFileSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it } from "vitest"
import { readLoadMarker, writeLoadMarker } from "../src/load-marker.js"

describe("plugin load marker", () => {
  it("records the pinned build id and the loading process ids in the seat stateDir", () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-marker-"))
    try {
      expect(readLoadMarker(dir)).toBeUndefined()
      const marker = { package: "opencode-mcp-events", version: "0.1.0", rev: "abc1234" }
      writeLoadMarker(dir, marker)
      const written = JSON.parse(readFileSync(join(dir, "load-marker.json"), "utf8"))
      expect(written).toMatchObject({ v: 1, adapter: "opencode", ...marker, pid: process.pid, ppid: process.ppid })
      expect(typeof written.started_at).toBe("string")
      expect(readLoadMarker(dir)).toEqual(written)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
