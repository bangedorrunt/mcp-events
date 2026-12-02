import { existsSync, readFileSync } from "node:fs"
import { fileURLToPath } from "node:url"
import { writeLoadMarker as writeCoreMarker, readLoadMarker as readCoreMarker, coreVersion, type LoadMarker } from "@mcp-events/core"

export type { LoadMarker }

declare const __MCP_EVENTS_VERSION__: string | undefined;

function coreRev(): string {
  try {
    const revPath = fileURLToPath(new URL("./REVISION", import.meta.url))
    if (existsSync(revPath)) return readFileSync(revPath, "utf8").trim() || "unknown"
  } catch {}
  return "unknown"
}

function adapterVersion(): string {
  return typeof __MCP_EVENTS_VERSION__ !== "undefined" && __MCP_EVENTS_VERSION__
    ? __MCP_EVENTS_VERSION__
    : coreVersion()
}

export function writeLoadMarker(storeDir: string, marker: { package: string; version?: string; rev?: string }): void {
  // Store contract: the configured dir IS the store; the one marker lives directly in it.
  writeCoreMarker(storeDir, {
    package: marker.package,
    adapter: "opencode",
    version: marker.version ?? adapterVersion(),
    rev: marker.rev ?? coreRev(),
  })
}

export function readLoadMarker(storeDir: string): LoadMarker | undefined {
  return readCoreMarker(storeDir)
}
