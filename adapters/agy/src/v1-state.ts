import { createHash, randomUUID } from "node:crypto"
import { closeSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs"
import { dirname, join } from "node:path"

export type AdapterId = "pi" | "opencode" | "claude" | "agy"

const LAYOUT_VERSION = 1
const DEFAULT_SEEN_MAX = 8192
const LOCK_TIMEOUT_MS = 5000
const LOCK_STALE_MS = 30_000
const LOCK_POLL_MS = 25

type Json = null | boolean | number | string | Json[] | { [k: string]: Json }

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v)
}

function ensureDir(dir: string): void {
  mkdirSync(dir, { recursive: true, mode: 0o700 })
}

function fsyncDir(dir: string): void {
  if (process.platform === "win32") return
  try {
    const fd = openSync(dir, "r")
    try { fsyncSync(fd) } finally { closeSync(fd) }
  } catch {
    // best-effort on platforms/filesystems that do not support dir fsync
  }
}

export function writeJsonAtomic(path: string, value: unknown): void {
  ensureDir(dirname(path))
  const tmp = `${path}.${process.pid}.${randomUUID()}.tmp`
  let fd: number | undefined
  try {
    fd = openSync(tmp, "w", 0o600)
    writeFileSync(fd, `${JSON.stringify(value)}\n`, "utf8")
    fsyncSync(fd)
  } finally {
    if (fd !== undefined) try { closeSync(fd) } catch {}
  }
  renameSync(tmp, path)
  fsyncDir(dirname(path))
}

export function readJson(path: string): unknown | undefined {
  try {
    const text = readFileSync(path, "utf8")
    return JSON.parse(text) as unknown
  } catch (err) {
    if (isRecord(err) && err.code === "ENOENT") return undefined
    throw err
  }
}

async function sleepMs(ms: number): Promise<void> {
  await new Promise((r) => setTimeout(r, ms))
}

export async function acquireLock(lockPath: string, timeoutMs = LOCK_TIMEOUT_MS, staleMs = LOCK_STALE_MS): Promise<() => void> {
  ensureDir(dirname(lockPath))
  const start = Date.now()
  while (true) {
    try {
      const fd = openSync(lockPath, "wx", 0o600)
      const payload = { pid: process.pid, ts: Date.now() }
      try { writeFileSync(fd, `${JSON.stringify(payload)}\n`, "utf8"); fsyncSync(fd) } finally { closeSync(fd) }
      return () => { try { unlinkSync(lockPath) } catch {} }
    } catch (err) {
      if (!(isRecord(err) && err.code === "EEXIST")) throw err
      let stale = false
      try {
        const raw = readJson(lockPath)
        if (isRecord(raw) && typeof raw.pid === "number" && typeof raw.ts === "number") {
          const age = Date.now() - raw.ts
          let alive = true
          try { process.kill(raw.pid, 0) } catch { alive = false }
          stale = !alive || age > staleMs
        } else {
          stale = true
        }
      } catch {
        stale = true
      }
      if (stale) {
        try { unlinkSync(lockPath) } catch {}
        continue
      }
      if (Date.now() - start > timeoutMs) throw new Error(`lock timeout: ${lockPath}`)
      await sleepMs(LOCK_POLL_MS)
    }
  }
}

export async function withLock<T>(lockPath: string, fn: () => T | Promise<T>): Promise<T> {
  const release = await acquireLock(lockPath)
  try { return await fn() } finally { release() }
}

export interface V1Layout {
  v: 1
  adapter: AdapterId
  created_at: string
  migrated_from?: { adapter: AdapterId; files: string[]; seen_incomplete: boolean }
}

export interface V1LoadMarker {
  v: 1
  adapter: AdapterId
  package: string
  version: string
  rev?: string | null
  pid: number
  ppid: number | null
  started_at: string
}

export interface V1WatchRecord {
  id: string
  server: string
  name: string
  arguments: Record<string, unknown>
  mode: "poll" | "push" | "webhook"
  autoMode?: boolean
  configured?: boolean
  modeConfigured?: boolean
  sessionID?: string
  sessionDelivery: "queue" | "steer"
  payload?: "hint" | "full"
  ttlMs?: number | null
  maxAgeMs?: number
  maxEvents?: number
  status: "starting" | "active" | "retrying" | "stopped" | "failed"
  stopped: boolean
  lastError?: string | null
  created_at?: string
  updated_at?: string
  [k: string]: unknown
}

export interface V1WatchesFile { v: 1; watches: Record<string, V1WatchRecord> }
export interface V1CursorsFile { v: 1; cursors: Record<string, string | null> }
export interface V1SeenFile { v: 1; max: number; ids: string[] }
export interface V1PendingItem {
  id: string
  watchKey: string
  observation: unknown
  accepted_at: string
}
export interface V1PendingFile { v: 1; items: V1PendingItem[]; inflight: unknown | null }

export function watchKey(server: string, name: string, args: unknown): string {
  const canon = JSON.stringify(args ?? {})
  return createHash("sha256").update(`${server}\0${name}\0${canon}`).digest("hex")
}

export class V1StateDir {
  readonly root: string
  readonly layoutPath: string
  readonly markerPath: string
  readonly watchesPath: string
  readonly cursorsPath: string
  readonly seenPath: string
  readonly pendingPath: string
  readonly lockPath: string
  constructor(root: string, readonly adapter: AdapterId) {
    this.root = root
    this.layoutPath = join(root, "layout.json")
    this.markerPath = join(root, "load-marker.json")
    this.watchesPath = join(root, "watches.json")
    this.cursorsPath = join(root, "cursors.json")
    this.seenPath = join(root, "seen.json")
    this.pendingPath = join(root, "pending.json")
    this.lockPath = join(root, "locks", "state.lock")
  }

  ensureLayout(): void {
    ensureDir(this.root)
    ensureDir(join(this.root, "locks"))
    const existing = readJson(this.layoutPath)
    if (isRecord(existing) && existing.v === LAYOUT_VERSION) return
    const layout: V1Layout = { v: 1, adapter: this.adapter, created_at: new Date().toISOString() }
    writeJsonAtomic(this.layoutPath, layout)
  }

  readWatches(): V1WatchesFile {
    const raw = readJson(this.watchesPath)
    if (isRecord(raw) && raw.v === 1 && isRecord(raw.watches)) return raw as unknown as V1WatchesFile
    return { v: 1, watches: {} }
  }
  writeWatches(f: V1WatchesFile): void { writeJsonAtomic(this.watchesPath, f) }

  readCursors(): V1CursorsFile {
    const raw = readJson(this.cursorsPath)
    if (isRecord(raw) && raw.v === 1 && isRecord(raw.cursors)) return raw as unknown as V1CursorsFile
    return { v: 1, cursors: {} }
  }
  writeCursors(f: V1CursorsFile): void { writeJsonAtomic(this.cursorsPath, f) }

  readSeen(): V1SeenFile {
    const raw = readJson(this.seenPath)
    if (isRecord(raw) && raw.v === 1 && Array.isArray(raw.ids)) {
      return { v: 1, max: typeof raw.max === "number" ? raw.max : DEFAULT_SEEN_MAX, ids: raw.ids.filter((x): x is string => typeof x === "string") }
    }
    return { v: 1, max: DEFAULT_SEEN_MAX, ids: [] }
  }
  writeSeen(f: V1SeenFile): void { writeJsonAtomic(this.seenPath, f) }

  readPending(): V1PendingFile {
    const raw = readJson(this.pendingPath)
    if (isRecord(raw) && raw.v === 1 && Array.isArray(raw.items)) return raw as unknown as V1PendingFile
    return { v: 1, items: [], inflight: null }
  }
  writePending(f: V1PendingFile): void { writeJsonAtomic(this.pendingPath, f) }

  writeLoadMarker(marker: Omit<V1LoadMarker, "v" | "adapter" | "pid" | "ppid" | "started_at"> & { started_at?: string }): void {
    const stamped: V1LoadMarker = {
      v: 1,
      adapter: this.adapter,
      package: marker.package,
      version: marker.version,
      ...(marker.rev !== undefined ? { rev: marker.rev } : {}),
      pid: process.pid,
      ppid: process.ppid,
      started_at: marker.started_at ?? new Date().toISOString(),
    }
    writeJsonAtomic(this.markerPath, stamped)
  }

  async mutate<T>(fn: () => T | Promise<T>): Promise<T> {
    this.ensureLayout()
    return withLock(this.lockPath, fn)
  }
}
