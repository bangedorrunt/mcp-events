import {existsSync, readdirSync, readFileSync, renameSync, statSync} from 'node:fs';
import {join} from 'node:path';
import type { AdapterId, CursorsFileV1, MigrationFileV1, PendingFileV1, PendingItemV1, SeenFileV1, WatchRecordV1, WatchesFileV1, WebhooksFileV1 } from '../state/types.js';
import {readJsonFile, statePaths, storeDirForSeat, writeJsonFileAtomic, ensureStateDir} from '../state/fs.js';
import {scopedEventPendingId, scopedGapPendingId} from '../state/store.js';
import {acquireStateLock} from '../state/lock.js';
import {createSeenSet} from '../state/seen.js';
import type { LegacyReader, LegacyStateSnapshot, MigrationResult } from './types.js';

export interface MigrateOptions {
  /** Seat dir. The store lives at <seatDir>/state/ (storeDirForSeat); legacy
   * flat files sitting directly in the seat are adopted into it first. */
  seatDir: string;
  adapter: AdapterId;
  readers?: readonly LegacyReader[];
  now?: () => Date;
}

function isoNow(now?: () => Date) { return (now ?? (() => new Date()))().toISOString(); }

function readJson(path: string): unknown | undefined {
  try { return JSON.parse(readFileSync(path, 'utf8')); } catch { return undefined; }
}

function asString(v: unknown): string | undefined { return typeof v === 'string' ? v : undefined; }
function asObj(v: unknown): Record<string, any> | undefined { return v && typeof v === 'object' && !Array.isArray(v) ? v as any : undefined; }
function asArr(v: unknown): any[] | undefined { return Array.isArray(v) ? v : undefined; }

function normalizeCursorEntry(v: unknown): {cursor: string|null; seq: number} {
  if (v === null || typeof v === 'string') return {cursor: v, seq: 0};
  if (v && typeof v === 'object' && !Array.isArray(v)) {
    const o = v as any;
    return {cursor: o.cursor === null || typeof o.cursor === 'string' ? o.cursor : null, seq: typeof o.seq === 'number' ? o.seq : 0};
  }
  return {cursor: null, seq: 0};
}
function normalizeCursors(entries: unknown): CursorsFileV1 {
  // supports v1 array [[key,cursor],...] or record
  if (Array.isArray(entries)) {
    const cursors: Record<string, {cursor: string|null; seq: number}> = {};
    for (const e of entries) {
      if (Array.isArray(e) && typeof e[0] === 'string') cursors[e[0]] = normalizeCursorEntry(e[1]);
    }
    return {v: 1, cursors};
  }
  if (entries && typeof entries === 'object') {
    const cursors: Record<string, {cursor: string|null; seq: number}> = {};
    for (const [k, v] of Object.entries(entries as any)) {
      if (typeof k === 'string') cursors[k] = normalizeCursorEntry(v);
    }
    return {v: 1, cursors};
  }
  return {v: 1, cursors: {}};
}

function normalizeSeen(ids: unknown, max = 8192): SeenFileV1 {
  const arr = Array.isArray(ids) ? ids.filter(x => typeof x === 'string') as string[] : [];
  return createSeenSet(max, arr).toJSON();
}

function normalizeWatches(raw: unknown): WatchesFileV1 | undefined {
  const obj = asObj(raw);
  if (!obj) return undefined;
  const arr = asArr(obj.watches);
  if (!arr) return undefined;
  const watches: WatchRecordV1[] = [];
  for (const w of arr) {
    const o = asObj(w);
    if (!o || typeof o.id !== 'string') continue;
    const rec: WatchRecordV1 = {
      id: o.id,
      server: asString(o.server) ?? 'unknown',
      name: asString(o.name) ?? 'unknown',
      arguments: (asObj(o.arguments) ?? {}) as any,
      mode: (['poll','push','webhook'].includes(o.mode) ? o.mode : 'push') as any,
      phase: (['active','catching-up','stopped','expired','failed'].includes(o.phase) ? o.phase : 'active') as any,
      status: (['starting','active','retrying','stopped','failed'].includes(o.status) ? o.status : 'active') as any,
    };
    if (typeof o.sessionID === 'string') rec.sessionID = o.sessionID;
    watches.push(rec);
  }
  const out: WatchesFileV1 = {v: 1, watches};
  if (asObj(obj.overrides)) out.overrides = obj.overrides as any;
  return out;
}

function normalizePending(raw: unknown): PendingFileV1 | undefined {
  const obj = asObj(raw);
  if (!obj) return undefined;
  const arr = asArr(obj.items);
  if (!arr) return undefined;
  const items: PendingItemV1[] = [];
  for (const it of arr) {
    const o = asObj(it);
    if (!o) continue;
    const obs = asObj(o.observation);
    if (!obs) continue;
    // Pending ids are re-scoped by watchKey on migration: legacy bare ids
    // cannot disambiguate two watches holding the same event id.
    const watchKey = asString(o.watch) ?? asString(o.watchKey) ?? 'unknown';
    if (obs.type === 'event') {
      const ev = asObj(obs.event);
      if (!ev || typeof ev.eventId !== 'string') continue;
      items.push({
        id: scopedEventPendingId(watchKey, ev.eventId),
        watchKey,
        observation: {type: 'event', event: {
          eventId: ev.eventId,
          name: asString(ev.name) ?? 'unknown',
          timestamp: asString(ev.timestamp) ?? new Date(0).toISOString(),
          data: (asObj(ev.data) ?? {}) as any,
          ...(ev.cursor === null || typeof ev.cursor === 'string' ? {cursor: ev.cursor} : {}),
        }},
        enqueuedAt: asString(o.enqueuedAt) ?? new Date(0).toISOString(),
      });
    } else if (obs.type === 'gap') {
      const cursor = obs.cursor === null || typeof obs.cursor === 'string' ? obs.cursor : null;
      items.push({
        id: scopedGapPendingId(watchKey, cursor),
        watchKey,
        observation: {type: 'gap', cursor},
        enqueuedAt: asString(o.enqueuedAt) ?? new Date(0).toISOString(),
      });
    }
  }
  return {v: 1, items};
}

export function readPiLegacy(stateDir: string): LegacyStateSnapshot | undefined {
  // pi: *.cursors.json with {version:1,cursors:[...],deliveredIds?:[]}, watches.json, inbox.json
  const files = existsSync(stateDir) ? readdirSync(stateDir) : [];
  const cursorFile = files.find(f => f === 'cursors.json' || f.endsWith('.cursors.json'));
  const watchesFile = files.find(f => f === 'watches.json' || f.endsWith('.watches.json'));
  const inboxFile = files.find(f => f === 'inbox.json' || f === 'flywheel-events.json');
  if (!cursorFile && !watchesFile && !inboxFile) return undefined;
  const detected: string[] = [];
  let cursors: CursorsFileV1 | undefined;
  let seen: SeenFileV1 | undefined;
  let seenIncomplete = false;
  if (cursorFile) {
    const raw = asObj(readJson(join(stateDir, cursorFile)));
    if (raw && raw.version === 1 && Array.isArray(raw.cursors)) {
      detected.push(cursorFile);
      cursors = normalizeCursors(raw.cursors);
      if (Array.isArray(raw.deliveredIds)) seen = normalizeSeen(raw.deliveredIds);
      else { seenIncomplete = true; seen = normalizeSeen([]); }
    }
  }
  let watches: WatchesFileV1 | undefined;
  if (watchesFile) {
    const raw = readJson(join(stateDir, watchesFile));
    const w = normalizeWatches(raw);
    if (w) { detected.push(watchesFile); watches = w; }
  }
  let pending: PendingFileV1 | undefined;
  if (inboxFile) {
    const raw = readJson(join(stateDir, inboxFile));
    const p = normalizePending(raw);
    if (p) { detected.push(inboxFile); pending = p; }
  }
  if (detected.length === 0) return undefined;
  if (!seen) { seen = normalizeSeen([]); seenIncomplete = true; }
  const out: LegacyStateSnapshot = {adapter: 'pi', detectedFiles: detected, seenIncomplete, notes: []};
  if (watches) out.watches = watches;
  if (cursors) out.cursors = cursors;
  if (seen) out.seen = seen;
  if (pending) out.pending = pending;
  if (seenIncomplete) out.notes.push('cursor-only legacy: seen_incomplete=true');
  return out;
}

export function readClaudeLegacy(stateDir: string): LegacyStateSnapshot | undefined {
  // claude: .watches.json/.cursors.json legacy files; missing seen => seen_incomplete=true
  const files = existsSync(stateDir) ? readdirSync(stateDir) : [];
  const cursorFile = files.find(f => f === 'cursors.json' || f === '.cursors.json' || f.endsWith('.cursors.json'));
  const watchesFile = files.find(f => f === 'watches.json' || f === '.watches.json' || f.endsWith('.watches.json'));
  if (!cursorFile && !watchesFile) return undefined;
  const detected: string[] = [];
  let cursors: CursorsFileV1 | undefined;
  if (cursorFile) {
    const raw = asObj(readJson(join(stateDir, cursorFile)));
    if (raw && (raw.version === 1 || raw.v === 1)) {
      const c = raw.cursors ?? raw.checkpoints;
      if (c !== undefined) { detected.push(cursorFile); cursors = normalizeCursors(c); }
    }
  }
  let watches: WatchesFileV1 | undefined;
  if (watchesFile) {
    const raw = readJson(join(stateDir, watchesFile));
    const w = normalizeWatches(raw);
    if (w) { detected.push(watchesFile); watches = w; }
  }
  if (detected.length === 0) return undefined;
  const out: LegacyStateSnapshot = {adapter: 'claude', detectedFiles: detected, seenIncomplete: true, seen: normalizeSeen([]), notes: ['claude legacy: no durable seen ids; seen_incomplete=true']};
  if (watches) out.watches = watches;
  if (cursors) out.cursors = cursors;
  return out;
}

function agyCanonical(v: unknown): string {
  if (v === null || typeof v !== 'object') return JSON.stringify(v);
  if (Array.isArray(v)) return '[' + v.map(agyCanonical).join(',') + ']';
  const o = v as Record<string, unknown>;
  const keys = Object.keys(o).sort();
  return '{' + keys.map(k => JSON.stringify(k) + ':' + agyCanonical(o[k])).join(',') + '}';
}

type AgySet = {
  base: string;
  files: string[];
  watches?: WatchesFileV1;
  cursors?: CursorsFileV1;
  deliveredIds: string[];
  hasDeliveredIds: boolean;
  webhooks?: WebhooksFileV1;
  pending?: PendingFileV1;
  subscriptionSig?: string;
  progress: number;
  mtimeMs: number;
};

function scoreAgySet(stateDir: string, baseName: string): AgySet | null {
  const base = join(stateDir, baseName);
  const paths = [base, `${base}.watches.json`, `${base}.cursors.json`, `${base}.webhooks.json`];
  const files: string[] = [];
  let mtimeMs = 0;
  for (const p of paths) {
    try { const st = statSync(p); mtimeMs = Math.max(mtimeMs, st.mtimeMs); files.push(p.split('/').pop()!); } catch {}
  }
  if (files.length === 0) return null;

  let watches: WatchesFileV1 | undefined;
  let subscriptionSig: string | undefined;
  const watchesPath = `${base}.watches.json`;
  const wRaw = readJson(watchesPath);
  const w = normalizeWatches(wRaw);
  if (w) {
    watches = w;
    const ids = w.watches.map(x => agyCanonical([x.server, x.name, x.arguments, x.mode])).sort();
    subscriptionSig = ids.length ? JSON.stringify(ids) : undefined;
  }

  let cursors: CursorsFileV1 | undefined;
  let deliveredIds: string[] = [];
  let hasDeliveredIds = false;
  let progress = 0;
  const cRaw = asObj(readJson(`${base}.cursors.json`));
  if (cRaw && (cRaw.version === 1 || cRaw.v === 1) && cRaw.cursors !== undefined) {
    cursors = normalizeCursors(cRaw.cursors);
    if (Array.isArray(cRaw.deliveredIds)) { deliveredIds = cRaw.deliveredIds.filter((x: any) => typeof x === 'string'); hasDeliveredIds = true; }
    for (const entry of Object.values(cursors.cursors)) {
      const n = Number(entry.cursor);
      if (Number.isFinite(n)) progress = Math.max(progress, n);
    }
  }

  let webhooks: WebhooksFileV1 | undefined;
  const whRaw = asObj(readJson(`${base}.webhooks.json`));
  if (whRaw && (whRaw.version === 1 || whRaw.v === 1) && Array.isArray(whRaw.identities)) {
    webhooks = {v: 1, identities: whRaw.identities.filter((x: any) => x && typeof x.key === 'string' && typeof x.secret === 'string').map((x: any) => ({key: x.key, secret: x.secret}))};
  }

  // agy inbox/main state file: base path itself or *.inbox.json. SessionState uses main file; be conservative.
  let pending: PendingFileV1 | undefined;
  for (const inboxName of [baseName, `${baseName}.inbox.json`]) {
    const iRaw = asObj(readJson(join(stateDir, inboxName)));
    if (iRaw && (iRaw.version === 1 || iRaw.v === 1) && Array.isArray(iRaw.items)) {
      const items: PendingItemV1[] = [];
      for (const it of iRaw.items) {
        const o = asObj(it); const obs = asObj(o?.observation);
        if (!o || !obs) continue;
        if (obs.type === 'event') {
          const ev = asObj(obs.event); if (!ev || typeof ev.eventId !== 'string') continue;
          const wk = asString(o.watch) ?? 'unknown';
          items.push({id: scopedEventPendingId(wk, ev.eventId), watchKey: wk, observation: {type:'event', event:{eventId:ev.eventId, name: asString(ev.name)??'unknown', timestamp: asString(ev.timestamp)??new Date(0).toISOString(), data:(asObj(ev.data)??{}) as any, ...(ev.cursor===null||typeof ev.cursor==='string'?{cursor:ev.cursor}:{})}}, enqueuedAt: new Date(0).toISOString()});
        }
      }
      if (items.length) { pending = {v:1, items}; files.push(inboxName); }
      break;
    }
  }

  if (!subscriptionSig && progress === 0 && !hasDeliveredIds && !watches && !webhooks && !pending) return null;
  return {base: baseName, files, ...(watches ? {watches} : {}), ...(cursors ? {cursors} : {}), deliveredIds, hasDeliveredIds, ...(webhooks ? {webhooks} : {}), ...(pending ? {pending} : {}), ...(subscriptionSig ? {subscriptionSig} : {}), progress, mtimeMs};
}

export function readAgyLegacy(stateDir: string): LegacyStateSnapshot | undefined {
  const files = existsSync(stateDir) ? readdirSync(stateDir) : [];
  const baseNames = new Set<string>();
  for (const f of files) {
    for (const suf of ['.cursors.json', '.watches.json', '.webhooks.json']) {
      if (f.endsWith(suf)) baseNames.add(f.slice(0, -suf.length));
    }
  }
  // Lone legacy inbox with no .cursors/.watches/.webhooks siblings: an agy
  // seat that queued events but never wrote a cursor. Seat base names are
  // content hashes (64 hex + .json), so only those qualify — never v1
  // filenames. The full filename is the base: sibling files would be
  // <base>.cursors.json etc., and scoreAgySet reads <base> itself as inbox.
  for (const f of files) {
    const m = /^[0-9a-f]{64}\.json$/.exec(f);
    if (m && !baseNames.has(m[0])) baseNames.add(m[0]);
  }
  if (baseNames.size === 0) return undefined;

  const sets = [...baseNames].map(b => scoreAgySet(stateDir, b)).filter((s): s is AgySet => s !== null);
  if (sets.length === 0) return undefined;

  // Pick winner by agy scoreStateCandidate rule: matching subscription signature, then most progress, then newest mtime.
  // If multiple different sigs, no single agy winner; pick best by progress/mtime for cursor conflicts.
  const sigs = new Set(sets.map(s => s.subscriptionSig).filter(Boolean) as string[]);
  let candidates = sets;
  if (sigs.size === 1) candidates = sets.filter(s => s.subscriptionSig === [...sigs][0]);
  candidates.sort((a, b) => b.progress - a.progress || b.mtimeMs - a.mtimeMs);
  const winner = candidates[0] ?? sets.slice().sort((a,b)=>b.progress-a.progress||b.mtimeMs-a.mtimeMs)[0]!;

  const detected = [...new Set(sets.flatMap(s => s.files))];
  const allSeen = new Set<string>();
  let anyHasDelivered = false;
  for (const s of sets) { if (s.hasDeliveredIds) { anyHasDelivered = true; for (const id of s.deliveredIds) allSeen.add(id); } }
  const seenIncomplete = !anyHasDelivered;

  const out: LegacyStateSnapshot = {adapter: 'agy', detectedFiles: detected, seenIncomplete, notes: []};
  if (winner.watches) out.watches = winner.watches;
  if (winner.cursors) out.cursors = winner.cursors;
  out.seen = normalizeSeen([...allSeen]);
  if (winner.pending) out.pending = winner.pending;
  if (winner.webhooks) out.webhooks = winner.webhooks;
  if (seenIncomplete) out.notes.push('agy legacy: no deliveredIds found; seen_incomplete=true');
  if (sets.length > 1) out.notes.push(`agy legacy: merged ${sets.length} sets; winner=${winner.base}`);
  return out;
}

export function readOpencodeLegacy(stateDir: string): LegacyStateSnapshot | undefined {
  // opencode: <watchStateKey>.watch.json snapshot files
  const files = existsSync(stateDir) ? readdirSync(stateDir) : [];
  const watchFiles = files.filter(f => f.endsWith('.watch.json'));
  if (watchFiles.length === 0) return undefined;
  const detected: string[] = [];
  const cursors: Record<string, {cursor: string|null; seq: number}> = {};
  const watches: WatchRecordV1[] = [];
  const items: PendingItemV1[] = [];
  const seenIds: string[] = [];
  for (const f of watchFiles) {
    const raw = asObj(readJson(join(stateDir, f)));
    if (!raw || raw.version !== 1) continue;
    detected.push(f);
    const def = asObj(raw.definition);
    const watchKey = f.replace(/\.watch\.json$/, '');
    if (def && typeof def.id === 'string') {
      watches.push({
        id: def.id,
        server: asString(def.server) ?? 'unknown',
        name: asString(def.name) ?? 'unknown',
        arguments: (asObj(def.arguments) ?? {}) as any,
        mode: (['poll','push','webhook'].includes(def.mode) ? def.mode : 'push') as any,
        phase: raw.stopped ? 'stopped' : 'active',
        status: (['starting','active','retrying','stopped','failed'].includes(raw.status) ? raw.status : 'active') as any,
        ...(typeof raw.sessionID === 'string' ? {sessionID: raw.sessionID} : {}),
      });
    }
    if (raw.cursor === null || typeof raw.cursor === 'string') cursors[watchKey] = {cursor: raw.cursor, seq: 0};
    if (Array.isArray(raw.seen)) for (const id of raw.seen) if (typeof id === 'string') seenIds.push(id);
    if (Array.isArray(raw.pending)) {
      for (const it of raw.pending) {
        const o = asObj(it); const obs = asObj(o?.observation);
        if (!o || !obs) continue;
        if (obs.type === 'event') {
          const ev = asObj(obs.event); if (!ev || typeof ev.eventId !== 'string') continue;
          items.push({id: scopedEventPendingId(watchKey, ev.eventId), watchKey, observation:{type:'event', event:{eventId:ev.eventId, name: asString(ev.name)??'unknown', timestamp: asString(ev.timestamp)??new Date(0).toISOString(), data:(asObj(ev.data)??{}) as any, ...(ev.cursor===null||typeof ev.cursor==='string'?{cursor:ev.cursor}:{})}}, enqueuedAt: new Date(0).toISOString()});
        } else if (obs.type === 'gap') {
          const cursor = obs.cursor === null || typeof obs.cursor === 'string' ? obs.cursor : null;
          items.push({id: scopedGapPendingId(watchKey, cursor), watchKey, observation:{type:'gap', cursor}, enqueuedAt: new Date(0).toISOString()});
        }
      }
    }
  }
  if (detected.length === 0) return undefined;
  const out: LegacyStateSnapshot = {adapter:'opencode', detectedFiles: detected, seenIncomplete: false, notes: []};
  if (watches.length) out.watches = {v:1, watches};
  out.cursors = {v:1, cursors};
  out.seen = normalizeSeen(seenIds);
  if (items.length) out.pending = {v:1, items};
  return out;
}

export function builtinLegacyReaders(): readonly LegacyReader[] {
  return [
    {adapter: 'pi', detectAndRead: readPiLegacy},
    {adapter: 'claude', detectAndRead: readClaudeLegacy},
    {adapter: 'opencode', detectAndRead: readOpencodeLegacy},
    {adapter: 'agy', detectAndRead: readAgyLegacy},
  ];
}

/** v1 store files that may sit flat in a pre-layout seat dir. Legacy compat
 * files stay where they are: readers scan the seat root, so nothing legacy
 * needs to move and originals are never touched. */
const ADOPTABLE_V1_FILES = new Set([
  'layout.json', 'watches.json', 'cursors.json', 'seen.json', 'pending.json',
  'webhooks.json', 'migration.json', 'load-marker.json',
]);

/**
 * Move a flat pre-layout v1 seat into state/ (no clobber, nothing deleted).
 * Only v1 filenames move, and legacy-shaped files stay put: pi/claude/agy
 * legacy files reuse names like watches.json/cursors.json with a top-level
 * `version` field, so those stay for the compat readers below. Anything else
 * at a v1 name (valid v1, corrupt JSON, unknown shape) moves into the store,
 * where load either succeeds or fails loudly instead of silently starting
 * fresh beside it. Crash-safe: rename is atomic per file; a rerun finishes
 * the remainder. Returns true when layout.json moved (its stateDir field is
 * then corrected by the caller).
 */
function adoptFlatSeatFiles(seatDir: string, storeDir: string): boolean {
  let names: string[];
  try { names = readdirSync(seatDir); } catch { return false; }
  let movedLayout = false;
  for (const name of names) {
    if (name === 'state' || name === 'locks') continue;
    if (!ADOPTABLE_V1_FILES.has(name)) continue;
    let st;
    try { st = statSync(join(seatDir, name)); } catch { continue; }
    if (!st.isFile()) continue;
    try {
      const raw = JSON.parse(readFileSync(join(seatDir, name), 'utf8'));
      // Legacy compat inputs stay for the readers below; only v1 (or
      // unreadable) files move. Legacy shapes all carry a top-level version.
      if (raw && typeof raw === 'object' && !Array.isArray(raw) && 'version' in raw) continue;
    } catch { /* unparseable: move it so the store fails loudly on it */ }
    const dest = join(storeDir, name);
    try {
      if (existsSync(dest)) continue;
      renameSync(join(seatDir, name), dest);
      if (name === 'layout.json') movedLayout = true;
    } catch { /* best effort; a rerun finishes the remainder */ }
  }
  return movedLayout;
}

/**
 * A flat layout.json adopted into state/ still names its old seat-root path.
 * Correct just that field (atomic rewrite) so the descriptor matches the store
 * it lives in; everything else stays byte-identical.
 */
function correctAdoptedLayoutStateDir(layoutPath: string, storeDir: string): void {
  const raw = asObj(readJson(layoutPath));
  if (!raw || raw.stateDir === storeDir) return;
  try {
    writeJsonFileAtomic(layoutPath, {...raw, stateDir: storeDir});
  } catch { /* best effort; initialize still loads the moved layout */ }
}

/** Detect legacy state, write v1 layout atomically under lock. Idempotent if layout.json.v==1. Never rewinds cursor. */
export async function migrateLegacyState(options: MigrateOptions): Promise<MigrationResult> {
  const {seatDir, adapter} = options;
  const now = options.now ?? (() => new Date());
  const stateDir = storeDirForSeat(seatDir);
  const paths = statePaths(stateDir);
  ensureStateDir(stateDir);

  // Share the store lock (with stale-takeover): a SIGKILLed holder leaves the
  // file behind, and a naive O_EXCL spin here would fail every future
  // initialize with StateLockTimeout instead of taking over.
  const handle = await acquireStateLock(paths.lock, {timeoutMs: 5000});
  try {
    const existingLayout = readJson(paths.layout);
    if (asObj(existingLayout)?.v === 1) return {migrated: false, layoutWritten: false};

    // Adopt a flat pre-layout seat: v1 files sitting directly in the seat root
    // move into state/ (no clobber, legacy inputs stay put for the readers).
    const adoptedLayout = adoptFlatSeatFiles(seatDir, stateDir);
    if (asObj(readJson(paths.layout))?.v === 1) {
      if (adoptedLayout) correctAdoptedLayoutStateDir(paths.layout, stateDir);
      return {migrated: false, layoutWritten: false};
    }

    const readers = options.readers ?? builtinLegacyReaders();
    // prefer adapter-specific reader, then others. Readers scan the seat root:
    // that is where legacy files live; adopted v1 files are already in state/.
    const ordered = [...readers.filter(r => r.adapter === adapter), ...readers.filter(r => r.adapter !== adapter)];
    let snapshot: LegacyStateSnapshot | undefined;
    for (const r of ordered) {
      const s = r.detectAndRead(seatDir);
      if (s) { snapshot = s; break; }
    }
    if (!snapshot) {
      // no legacy, just ensure layout will be created by initialize; return not migrated
      return {migrated: false, layoutWritten: false};
    }
    // Write v1 files. Never rewind cursor.
    if (snapshot.watches) writeJsonFileAtomic(paths.watches, snapshot.watches);
    if (snapshot.cursors) writeJsonFileAtomic(paths.cursors, snapshot.cursors);
    if (snapshot.seen) writeJsonFileAtomic(paths.seen, snapshot.seen);
    if (snapshot.pending) writeJsonFileAtomic(paths.pending, snapshot.pending);
    if (snapshot.webhooks) writeJsonFileAtomic(paths.webhooks, snapshot.webhooks);

    const migration: MigrationFileV1 = {
      v: 1,
      adapter: snapshot.adapter,
      migratedAt: isoNow(now),
      from: snapshot.detectedFiles,
      seenIncomplete: snapshot.seenIncomplete,
      ...(snapshot.notes.length ? {notes: snapshot.notes} : {}),
    };
    writeJsonFileAtomic(paths.migration, migration);
    const layout = {
      v: 1,
      adapter,
      stateDir,
      createdAt: isoNow(now),
      migratedFrom: {adapter: snapshot.adapter, detectedFiles: snapshot.detectedFiles, migratedAt: migration.migratedAt},
    };
    writeJsonFileAtomic(paths.layout, layout);
    return {migrated: true, layoutWritten: true, migration, snapshot};
  } finally {
    handle.release();
  }
}
