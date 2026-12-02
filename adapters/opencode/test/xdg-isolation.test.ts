import { tmpdir } from "node:os"
import { describe, expect, it } from "vitest"

// Guard: the opencode suite must never see a real HOME config dir. The
// setup file points XDG_CONFIG_HOME at a fresh tmp dir per test; if this
// fails, the suite ran without its vitest config (e.g. bare `vitest` from
// the repo root without the workspace file) and would write test watches
// into the real config. Fail loudly instead of leaking silently.
describe("xdg isolation guard", () => {
  it("runs with XDG_CONFIG_HOME pointed at a temp dir", () => {
    const xdg = process.env.XDG_CONFIG_HOME
    expect(xdg).toBeDefined()
    expect(xdg!.startsWith(tmpdir())).toBe(true)
  })
})
