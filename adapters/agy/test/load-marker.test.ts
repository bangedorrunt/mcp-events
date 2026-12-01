import { mkdtempSync, readFileSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it } from "vitest"
import { writeLoadMarker } from "../src/load-marker.js"

describe("agy load marker", () => {
  it("stamps the live bridge pid and ppid into the seat state dir", () => {
    const dir = mkdtempSync(join(tmpdir(), "agy-marker-"))
    try {
      writeLoadMarker(dir, { package: "agy-mcp-events" })
      const marker = JSON.parse(readFileSync(join(dir, "load-marker.json"), "utf8"))
      expect(marker).toEqual({ package: "agy-mcp-events", pid: process.pid, ppid: process.ppid })
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
