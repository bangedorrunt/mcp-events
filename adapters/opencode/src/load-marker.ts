import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs"
import { join } from "node:path"

export interface LoadMarker {
  v?: 1
  adapter?: "opencode"
  package: string
  version: string
  rev?: string | null
  pid: number
  ppid: number | null
  started_at?: string
}

const MARKER = "load-marker.json"

export function writeLoadMarker(directory: string, marker: Omit<LoadMarker, "pid" | "ppid" | "v" | "adapter" | "started_at">): void {
  mkdirSync(directory, { recursive: true, mode: 0o700 })
  const stamped: LoadMarker = {
    v: 1,
    adapter: "opencode",
    ...marker,
    pid: process.pid,
    ppid: process.ppid,
    started_at: new Date().toISOString(),
  }
  const path = join(directory, MARKER)
  const tmp = `${path}.${process.pid}.tmp`
  writeFileSync(tmp, `${JSON.stringify(stamped)}\n`, { mode: 0o600 })
  renameSync(tmp, path)
}

export function readLoadMarker(directory: string): LoadMarker | undefined {
  try {
    return JSON.parse(readFileSync(join(directory, MARKER), "utf8")) as LoadMarker
  } catch {
    return undefined
  }
}
