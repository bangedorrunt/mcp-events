import { mkdtempSync, readFileSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it } from "vitest"
import { readLoadMarker, writeLoadMarker } from "../src/load-marker.js"

describe("plugin load marker", () => {
  it("records the pinned build id and the loading process ids in the seat stateDir", () => {
    const dir = mkdtempSync(join(tmpdir(), "oc-mcp-marker-"))
    const storeDir = join(dir, "state")
    try {
      expect(readLoadMarker(dir)).toBeUndefined()
      const marker = { package: "opencode-mcp-events", version: "0.1.0", rev: "abc1234" }
      writeLoadMarker(dir, marker)
      const written = JSON.parse(readFileSync(join(storeDir, "load-marker.json"), "utf8"))
      expect(written).toMatchObject({ ...marker, adapter: "opencode", v: 1, pid: process.pid, ppid: process.ppid, stateDir: storeDir })
      expect(typeof written.startedAt).toBe("string")
      expect(readLoadMarker(dir)).toEqual(written)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
