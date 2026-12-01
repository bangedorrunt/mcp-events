import { mkdtempSync, readFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it } from "vitest"
import { V1StateDir } from "../src/v1-state.js"

describe("v1 layout (agy)", () => {
  it("writes layout and canonical files", async () => {
    const dir = mkdtempSync(join(tmpdir(), "mcp-events-agy-"))
    const v1 = new V1StateDir(dir, "agy")
    v1.ensureLayout()
    const layout = JSON.parse(readFileSync(join(dir, "layout.json"), "utf8"))
    expect(layout.v).toBe(1)
    expect(layout.adapter).toBe("agy")
    await v1.mutate(() => {
      v1.writeCursors({ v: 1, cursors: { k: "c1" } })
      v1.writeSeen({ v: 1, max: 8192, ids: ["e1"] })
    })
    expect(JSON.parse(readFileSync(join(dir, "seen.json"), "utf8")).ids).toEqual(["e1"])
  })
})
