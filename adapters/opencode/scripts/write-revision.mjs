import { execFileSync } from "node:child_process"
import { existsSync, readFileSync, writeFileSync } from "node:fs"
import { fileURLToPath } from "node:url"
import { dirname, join } from "node:path"

const root = dirname(dirname(fileURLToPath(import.meta.url)))
const pinned = process.env.FLYWHEEL_PLUGIN_REV ?? (existsSync(join(root, "REVISION")) ? readFileSync(join(root, "REVISION"), "utf8").trim() : undefined)
let rev = pinned
if (!rev) {
  try {
    rev = execFileSync("git", ["rev-parse", "--short", "HEAD"], { cwd: root, encoding: "utf8" }).trim()
  } catch {
    rev = "unknown"
  }
}
writeFileSync(join(root, "dist", "REVISION"), `${rev}\n`)
console.log(`opencode-mcp-events: build rev ${rev}`)
