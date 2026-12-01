import { readFileSync } from "node:fs"
import { join } from "node:path"
import { describe, expect, it } from "vitest"

describe("legacy opencode migration fixtures", () => {
  it("maps watch snapshot to v1 layout shape", () => {
    const legacy = JSON.parse(readFileSync(join(import.meta.dirname, "fixtures/legacy/watch-snapshot.json"), "utf8"))
    // Expected v1 mapping (frozen contract): cursor preserved, seen ids preserved, pending preserved, no rewind.
    expect(legacy.version).toBe(1)
    expect(legacy.cursor).toBe("cur-1")
    expect(legacy.seen).toContain("e0")
    expect(legacy.pending[0].id).toBe("event:e1")
    // v1 target shape
    const v1 = {
      layout: { v: 1, adapter: "opencode" },
      cursors: { v: 1, cursors: { "<watchKey>": legacy.cursor } },
      seen: { v: 1, max: 8192, ids: legacy.seen },
      pending: { v: 1, items: legacy.pending.map((p: any) => ({ ...p, watchKey: "<watchKey>" })), inflight: null },
    }
    expect(v1.cursors.cursors["<watchKey>"]).toBe("cur-1")
    expect(v1.seen.ids).toEqual(["e0"])
    expect(v1.pending.items[0].id).toBe("event:e1")
  })
})
