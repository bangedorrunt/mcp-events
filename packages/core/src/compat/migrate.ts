import {existsSync, readdirSync, readFileSync} from 'node:fs';
import {join} from 'node:path';
import type { AdapterId, CursorsFileV1, MigrationFileV1, PendingFileV1, PendingItemV1, SeenFileV1, WatchRecordV1, WatchesFileV1, WebhooksFileV1 } from '../state/types.js';
import {readJsonFile, statePaths, writeJsonFileAtomic, ensureStateDir} from '../state/fs.js';
import {createSeenSet} from '../state/seen.js';
import type { LegacyReader, LegacyStateSnapshot, MigrationResult } from './types.js';

export interface MigrateOptions {
  stateDir: string;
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
    if (obs.type === 'event') {
      const ev = asObj(obs.event);
      if (!ev || typeof ev.eventId !== 'string') continue;
      items.push({
        id: asString(o.id) ?? `event:${ev.eventId}`,
        watchKey: asString(o.watch) ?? asString(o.watchKey) ?? 'unknown',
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
        id: asString(o.id) ?? `gap:${cursor ?? 'none'}`,
        watchKey: asString(o.watch) ?? asString(o.watchKey) ?? 'unknown',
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

export function readAgyLegacy(stateDir: string): LegacyStateSnapshot | undefined {
  // agy: .cursors.json with cursors+deliveredIds[]; session-state files
  const files = existsSync(stateDir) ? readdirSync(stateDir) : [];
  const detected: string[] = [];
  let cursors: CursorsFileV1 | undefined;
  let seen: SeenFileV1 | undefined;
  let seenIncomplete = false;
  let watches: WatchesFileV1 | undefined;
  let pending: PendingFileV1 | undefined;
  let webhooks: WebhooksFileV1 | undefined;

  const cursorFile = files.find(f => f.endsWith('.cursors.json') || f === 'cursors.json');
  if (cursorFile) {
    const raw = asObj(readJson(join(stateDir, cursorFile)));
    if (raw && (raw.version === 1 || raw.v === 1) && raw.cursors !== undefined) {
      detected.push(cursorFile);
      cursors = normalizeCursors(raw.cursors);
      if (Array.isArray(raw.deliveredIds)) seen = normalizeSeen(raw.deliveredIds);
      else { seenIncomplete = true; }
    }
  }
  const watchesFile = files.find(f => f.endsWith('.watches.json') || f === 'watches.json');
  if (watchesFile) {
    const raw = readJson(join(stateDir, watchesFile));
    const w = normalizeWatches(raw);
    if (w) { detected.push(watchesFile); watches = w; }
  }
  const webhooksFile = files.find(f => f.endsWith('.webhooks.json') || f === 'webhooks.json');
  if (webhooksFile) {
    const raw = asObj(readJson(join(stateDir, webhooksFile)));
    if (raw && (raw.version === 1 || raw.v === 1) && Array.isArray(raw.identities)) {
      detected.push(webhooksFile);
      webhooks = {v: 1, identities: raw.identities.filter((x: any) => x && typeof x.key === 'string' && typeof x.secret === 'string').map((x: any) => ({key: x.key, secret: x.secret}))};
    }
  }
  // inbox/session-state file: agy uses path as inbox file; detect *.inbox.json or state.json patterns? be conservative
  const inboxFile = files.find(f => f === 'inbox.json' || f.endsWith('.inbox.json'));
  if (inboxFile) {
    const raw = asObj(readJson(join(stateDir, inboxFile)));
    if (raw && (raw.version === 1 || raw.v === 1) && Array.isArray(raw.items)) {
      detected.push(inboxFile);
      const items: PendingItemV1[] = [];
      for (const it of raw.items) {
        const o = asObj(it); const obs = asObj(o?.observation);
        if (!o || !obs) continue;
        if (obs.type === 'event') {
          const ev = asObj(obs.event); if (!ev || typeof ev.eventId !== 'string') continue;
          items.push({id: `event:${ev.eventId}`, watchKey: asString(o.watch) ?? 'unknown', observation: {type:'event', event:{eventId:ev.eventId, name: asString(ev.name)??'unknown', timestamp: asString(ev.timestamp)??new Date(0).toISOString(), data:(asObj(ev.data)??{}) as any, ...(ev.cursor===null||typeof ev.cursor==='string'?{cursor:ev.cursor}:{})}}, enqueuedAt: new Date(0).toISOString()});
        }
      }
      if (items.length) pending = {v:1, items};
    }
  }

  if (detected.length === 0) return undefined;
  if (!seen) { seen = normalizeSeen([]); if (cursors) seenIncomplete = true; }
  const out: LegacyStateSnapshot = {adapter:'agy', detectedFiles: detected, seenIncomplete, notes: []};
  if (watches) out.watches = watches;
  if (cursors) out.cursors = cursors;
  if (seen) out.seen = seen;
  if (pending) out.pending = pending;
  if (webhooks) out.webhooks = webhooks;
  if (seenIncomplete) out.notes.push('agy legacy cursor-only: seen_incomplete=true');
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
          items.push({id: asString(o.id) ?? `event:${ev.eventId}`, watchKey, observation:{type:'event', event:{eventId:ev.eventId, name: asString(ev.name)??'unknown', timestamp: asString(ev.timestamp)??new Date(0).toISOString(), data:(asObj(ev.data)??{}) as any, ...(ev.cursor===null||typeof ev.cursor==='string'?{cursor:ev.cursor}:{})}}, enqueuedAt: new Date(0).toISOString()});
        } else if (obs.type === 'gap') {
          const cursor = obs.cursor === null || typeof obs.cursor === 'string' ? obs.cursor : null;
          items.push({id: asString(o.id) ?? `gap:${cursor ?? 'none'}`, watchKey, observation:{type:'gap', cursor}, enqueuedAt: new Date(0).toISOString()});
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

/** Detect legacy state, write v1 layout atomically under lock. Idempotent if layout.json.v==1. Never rewinds cursor. */
export async function migrateLegacyState(options: MigrateOptions): Promise<MigrationResult> {
  const {stateDir, adapter} = options;
  const now = options.now ?? (() => new Date());
  const paths = statePaths(stateDir);
  ensureStateDir(stateDir);

  // simple lock using O_EXCL spin - migration is infrequent; avoid Atomics.wait
  const lockPath = paths.lock;
  const {openSync, closeSync, writeSync, unlinkSync, mkdirSync: ms} = await import('node:fs');
  ms(join(stateDir, 'locks'), {recursive: true});
  const deadline = Date.now() + 5000;
  let fd: number | undefined;
  while (fd === undefined) {
    try { fd = openSync(lockPath, 'wx', 0o644); writeSync(fd, JSON.stringify({pid: process.pid, ts: Date.now(), purpose: 'migration'}) + '\n'); closeSync(fd); }
    catch (e: any) {
      if (e?.code !== 'EEXIST') throw e;
      if (Date.now() > deadline) throw new Error('StateLockTimeout: migration lock');
      await new Promise(r => setTimeout(r, 25));
      fd = undefined;
    }
  }
  try {
    const existingLayout = readJson(paths.layout);
    if (asObj(existingLayout)?.v === 1) return {migrated: false, layoutWritten: false};

    const readers = options.readers ?? builtinLegacyReaders();
    // prefer adapter-specific reader, then others
    const ordered = [...readers.filter(r => r.adapter === adapter), ...readers.filter(r => r.adapter !== adapter)];
    let snapshot: LegacyStateSnapshot | undefined;
    for (const r of ordered) {
      const s = r.detectAndRead(stateDir);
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
    try { unlinkSync(lockPath); } catch {}
  }
}
