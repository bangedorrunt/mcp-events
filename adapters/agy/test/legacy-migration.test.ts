import { readFileSync } from "node:fs"
import { join } from "node:path"
import { describe, expect, it } from "vitest"

describe("legacy agy migration fixtures", () => {
  it("maps agy session files to v1 layout shape", () => {
    const cursors = JSON.parse(readFileSync(join(import.meta.dirname, "fixtures/legacy/session.cursors.json"), "utf8"))
    const watches = JSON.parse(readFileSync(join(import.meta.dirname, "fixtures/legacy/session.watches.json"), "utf8"))
    const inbox = JSON.parse(readFileSync(join(import.meta.dirname, "fixtures/legacy/session.json"), "utf8"))
    expect(cursors.version).toBe(1)
    expect(cursors.deliveredIds).toEqual(["e0", "e1"])
    const v1 = {
      layout: { v: 1, adapter: "agy" },
      cursors: { v: 1, cursors: Object.fromEntries(cursors.cursors) },
      seen: { v: 1, max: 8192, ids: cursors.deliveredIds },
      watches: { v: 1, watches: Object.fromEntries(watches.watches.map((w: any) => [w.id ?? "k", w])) },
      pending: { v: 1, items: inbox.items, inflight: null },
    }
    expect(v1.seen.ids).toContain("e1")
    expect(v1.cursors.cursors.k1).toBe("cur-1")
    expect(v1.pending.items[0].id).toBe("event:e1")
  })
})
