import { mkdtemp, rm } from "node:fs/promises"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { afterEach, describe, expect, it, vi } from "vitest"

const harness = vi.hoisted(() => ({ failDirectoryOpen: false }))
vi.mock("node:fs/promises", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:fs/promises")>()
  return {
    ...actual,
    open: async (path: Parameters<typeof actual.open>[0], flags: Parameters<typeof actual.open>[1], mode?: number) => {
      if (harness.failDirectoryOpen && flags === "r") throw Object.assign(new Error("directory fsync unsupported"), { code: "EPERM" })
      return actual.open(path, flags, mode)
    },
  }
})

import { SecretStore } from "../src/secrets.js"

const roots: string[] = []
afterEach(async () => {
  vi.restoreAllMocks()
  harness.failDirectoryOpen = false
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true })
})

describe("SecretStore", () => {
  it("does not fsync a directory on Windows", async () => {
    const root = await mkdtemp(join(tmpdir(), "mcp-events-secret-"))
    roots.push(root)
    vi.spyOn(process, "platform", "get").mockReturnValue("win32")
    harness.failDirectoryOpen = true
    const store = new SecretStore(root)
    await expect(store.write("identity", { secret: "value" })).resolves.toBeUndefined()
    await expect(store.read("identity")).resolves.toEqual({ secret: "value" })
  })
})
