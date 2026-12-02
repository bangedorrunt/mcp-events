import { mkdtempSync, readFileSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it } from "vitest"
import { writeLoadMarker } from "../src/load-marker.js"

describe("agy load marker", () => {
  it("stamps the v1 bridge marker into the seat state dir", () => {
    const dir = mkdtempSync(join(tmpdir(), "agy-marker-"))
    try {
      writeLoadMarker(dir, { package: "agy-mcp-events" })
      const marker = JSON.parse(readFileSync(join(dir, "load-marker.json"), "utf8"))
      expect(marker.v).toBe(1)
      expect(marker.package).toBe("agy-mcp-events")
      expect(marker.adapter).toBe("agy")
      expect(marker.pid).toBe(process.pid)
      expect(marker.ppid).toBe(process.ppid)
      expect(typeof marker.startedAt).toBe("string")
      expect(marker.stateDir).toBe(dir)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
