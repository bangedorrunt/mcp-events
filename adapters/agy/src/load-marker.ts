import { existsSync, readFileSync } from "node:fs"
import { fileURLToPath } from "node:url"
import { writeLoadMarkerV1, readLoadMarker as readCoreMarker, type LoadMarker } from "@mcp-events/core"

export type { LoadMarker }

function coreRev(): string {
  try {
    const revPath = fileURLToPath(new URL("./REVISION", import.meta.url))
    if (existsSync(revPath)) return readFileSync(revPath, "utf8").trim() || "unknown"
  } catch {}
  return "unknown"
}

/**
 * Stamp the v1 load marker via core (atomic temp+fsync+rename, 0600). No runtime
 * package.json read: in a bundle import.meta.url is the bundle, so the version
 * would silently become 0.0.0 (see 470e195); the version comes from core's
 * build-time define and rev from our dist/REVISION.
 */
export function writeLoadMarker(directory: string, _marker: { package: string }): void {
  void _marker
  writeLoadMarkerV1({stateDir: directory, adapter: "agy", rev: coreRev()})
}

export function readLoadMarker(directory: string): LoadMarker | undefined {
  return readCoreMarker(directory)
}
