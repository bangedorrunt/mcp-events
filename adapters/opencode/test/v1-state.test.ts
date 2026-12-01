import { mkdtempSync, readFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it } from "vitest"
import { V1StateDir } from "../src/v1-state.js"

describe("v1 layout", () => {
  it("writes layout and canonical files", async () => {
    const dir = mkdtempSync(join(tmpdir(), "mcp-events-opencode-"))
    const v1 = new V1StateDir(dir, "opencode")
    v1.ensureLayout()
    const layout = JSON.parse(readFileSync(join(dir, "layout.json"), "utf8"))
    expect(layout.v).toBe(1)
    expect(layout.adapter).toBe("opencode")

    await v1.mutate(() => {
      v1.writeWatches({ v: 1, watches: { k: { id: "w1", server: "s", name: "n", arguments: {}, mode: "poll", sessionDelivery: "queue", status: "active", stopped: false } as any } })
      v1.writeCursors({ v: 1, cursors: { k: "c1" } })
      v1.writeSeen({ v: 1, max: 8192, ids: ["e1"] })
      v1.writePending({ v: 1, items: [], inflight: null })
    })
    expect(JSON.parse(readFileSync(join(dir, "cursors.json"), "utf8")).cursors.k).toBe("c1")
    expect(JSON.parse(readFileSync(join(dir, "seen.json"), "utf8")).ids).toEqual(["e1"])
  })
})
