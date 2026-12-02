import {mkdtempSync, mkdirSync, rmSync, writeFileSync, readFileSync, existsSync, cpSync, utimesSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join, dirname} from 'node:path';
import {fileURLToPath} from 'node:url';
import {afterEach, describe, expect, it} from 'vitest';
import {openStateStore} from '../../src/index.js';
import {migrateLegacyState, readPiLegacy, readClaudeLegacy, readAgyLegacy, readOpencodeLegacy, statePaths, storeDirForSeat} from '../../src/internals.js';

const dirs: string[] = [];
function tempDir() { const d = mkdtempSync(join(tmpdir(), 'mcp-events-mig-')); dirs.push(d); return d; }
afterEach(() => { for (const d of dirs.splice(0)) rmSync(d, {recursive: true, force: true}); });

describe('legacy migration readers', () => {
  it('reads pi legacy cursors/watches/inbox', async () => {
    const dir = tempDir();
    writeFileSync(join(dir, 'cursors.json'), JSON.stringify({version:1,cursors:[['wk1','c100']],deliveredIds:['e1','e2']}));
    writeFileSync(join(dir, 'watches.json'), JSON.stringify({version:1,watches:[{id:'w1',server:'s',name:'n',arguments:{},mode:'push',phase:'active'}],overrides:{}}));
    writeFileSync(join(dir, 'inbox.json'), JSON.stringify({version:1,items:[{server:'s',watch:'w1',observation:{type:'event',event:{eventId:'e3',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{x:1},cursor:'c101'}}}]}));
    const snap = readPiLegacy(dir);
    expect(snap?.adapter).toBe('pi');
    expect(snap?.seenIncomplete).toBe(false);
    expect(snap?.seen?.ids).toEqual(['e1','e2']);
    expect(snap?.cursors?.cursors.wk1?.cursor).toBe('c100');
    expect(snap?.watches?.watches[0]!.id).toBe('w1');
    expect(snap?.pending?.items[0]!.id).toBe('event:["w1","e3"]');
  });

  it('reads claude legacy without deliveredIds as seenIncomplete', () => {
    const dir = tempDir();
    writeFileSync(join(dir, 'cursors.json'), JSON.stringify({version:1,cursors:[['wk1','c42']]}));
    writeFileSync(join(dir, 'watches.json'), JSON.stringify({version:1,watches:[{id:'cw1',server:'s',name:'n',arguments:{},mode:'push',phase:'active'}],overrides:{}}));
    const snap = readClaudeLegacy(dir);
    expect(snap?.adapter).toBe('claude');
    expect(snap?.seenIncomplete).toBe(true);
    expect(snap?.cursors?.cursors.wk1?.cursor).toBe('c42');
  });

  it('reads agy legacy cursors+deliveredIds+watches+webhooks', () => {
    const dir = tempDir();
    writeFileSync(join(dir, 'state.cursors.json'), JSON.stringify({version:1,cursors:[['wk1','c1']],deliveredIds:['e1']}));
    writeFileSync(join(dir, 'state.watches.json'), JSON.stringify({version:1,watches:[{id:'aw1',server:'s',name:'n',arguments:{},mode:'poll',phase:'active'}],overrides:{}}));
    writeFileSync(join(dir, 'state.webhooks.json'), JSON.stringify({version:1,identities:[{key:'k1',secret:'s1'}]}));
    const snap = readAgyLegacy(dir);
    expect(snap?.adapter).toBe('agy');
    expect(snap?.seenIncomplete).toBe(false);
    expect(snap?.seen?.ids).toEqual(['e1']);
    expect(snap?.webhooks?.identities[0]!.key).toBe('k1');
  });

  it('reads opencode watch.json snapshots', () => {
    const dir = tempDir();
    writeFileSync(join(dir, 'abc123.watch.json'), JSON.stringify({
      version:1, directory:'/p', definition:{id:'ow1',server:'s',name:'n',arguments:{},mode:'poll',sessionDelivery:'queue',maxEvents:100},
      cursor:'c9', pending:[{id:'event:e1',observation:{type:'event',event:{eventId:'e1',name:'n',timestamp:'2026-01-01T00:00:00Z',data:{},cursor:'c9'}}}],
      inflight: undefined, seen:['e1'], stopped:false, status:'active',
    }));
    const snap = readOpencodeLegacy(dir);
    expect(snap?.adapter).toBe('opencode');
    expect(snap?.seenIncomplete).toBe(false);
    expect(snap?.cursors?.cursors['abc123']?.cursor).toBe('c9');
    expect(snap?.seen?.ids).toEqual(['e1']);
    expect(snap?.pending?.items[0]!.id).toBe('event:["abc123","e1"]');
    expect(snap?.watches?.watches[0]!.id).toBe('ow1');
  });
});

describe('migrateLegacyState', () => {
  it('writes v1 layout and migration.json, idempotent', async () => {
    const dir = tempDir();
    writeFileSync(join(dir, 'cursors.json'), JSON.stringify({version:1,cursors:[['wk1','c100']],deliveredIds:['e1']}));
    writeFileSync(join(dir, 'watches.json'), JSON.stringify({version:1,watches:[{id:'w1',server:'s',name:'n',arguments:{},mode:'push',phase:'active'}],overrides:{}}));
    const r1 = await migrateLegacyState({seatDir: dir, adapter: 'pi'});
    expect(r1.migrated).toBe(true);
    expect(r1.layoutWritten).toBe(true);
    expect(existsSync(join(storeDirForSeat(dir), 'layout.json'))).toBe(true);
    expect(existsSync(join(storeDirForSeat(dir), 'migration.json'))).toBe(true);
    const layout = JSON.parse(readFileSync(join(storeDirForSeat(dir), 'layout.json'), 'utf8'));
    expect(layout.v).toBe(1);
    expect(layout.adapter).toBe('pi');
    const mig = JSON.parse(readFileSync(join(storeDirForSeat(dir), 'migration.json'), 'utf8'));
    expect(mig.seenIncomplete).toBe(false);

    const r2 = await migrateLegacyState({seatDir: dir, adapter: 'pi'});
    expect(r2.migrated).toBe(false);

    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    expect(store.hasDelivered('e1', 'wk1')).toBe(true);
    expect(store.getCursor('wk1')).toBe('c100');
  });

  it('migrates opencode watch.json fixtures', async () => {
    const dir = tempDir();
    const fx = join(dirname(fileURLToPath(import.meta.url)), '../fixtures/legacy/opencode');
    cpSync(fx, dir, {recursive: true});
    const r = await migrateLegacyState({seatDir: dir, adapter: 'opencode'});
    expect(r.migrated).toBe(true);
    expect(r.snapshot?.seenIncomplete).toBe(false);
    const store = openStateStore({seatDir: dir, adapter: 'opencode'});
    await store.initialize();
    expect(store.hasDelivered('e-op-1', 'abc123')).toBe(true);
    expect(store.getCursor('abc123')).toBe('cur-9');
    expect(store.readPending().items[0]?.id).toBe('event:["abc123","e-op-1"]');
  });

  it('migrates agy legacy fixtures (cursors+watches+webhooks)', async () => {
    const dir = tempDir();
    const fx = join(dirname(fileURLToPath(import.meta.url)), '../fixtures/legacy/agy');
    cpSync(fx, dir, {recursive: true});
    const r = await migrateLegacyState({seatDir: dir, adapter: 'agy'});
    expect(r.migrated).toBe(true);
    const store = openStateStore({seatDir: dir, adapter: 'agy'});
    await store.initialize();
    expect(store.hasDelivered('e-agy-1', 'wk_agy_1')).toBe(true);
    expect(store.hasDelivered('e-agy-2', 'wk_agy_1')).toBe(true);
    expect(store.getCursor('wk_agy_1')).toBe('cur-a');
    expect(store.readWebhooks()?.identities[0]?.key).toBe('wk_agy_1');
  });

  it('agy: multiple sets - union seen, winner cursor by score (subscription sig, progress, mtime)', async () => {
    const dir = tempDir();
    const watch = {version:1,watches:[{id:'w1',server:'s',name:'n',arguments:{a:1},mode:'poll',phase:'active'}],overrides:{}};
    // old set: lower progress, has e-old
    writeFileSync(join(dir,'old.cursors.json'), JSON.stringify({version:1,cursors:[['wk','10']],deliveredIds:['e-old']}));
    writeFileSync(join(dir,'old.watches.json'), JSON.stringify(watch));
    // new set: higher progress, has e-new, conflicting cursor
    writeFileSync(join(dir,'new.cursors.json'), JSON.stringify({version:1,cursors:[['wk','20']],deliveredIds:['e-new']}));
    writeFileSync(join(dir,'new.watches.json'), JSON.stringify(watch));
    // make new mtime newer too
    const t = new Date(); const oldT = new Date(t.getTime()-10_000);
    utimesSync(join(dir,'old.cursors.json'), oldT, oldT); utimesSync(join(dir,'old.watches.json'), oldT, oldT);
    utimesSync(join(dir,'new.cursors.json'), t, t); utimesSync(join(dir,'new.watches.json'), t, t);
    const r = await migrateLegacyState({seatDir: dir, adapter: 'agy'});
    expect(r.migrated).toBe(true);
    const store = openStateStore({seatDir: dir, adapter: 'agy'});
    await store.initialize();
    expect(store.hasDelivered('e-old', 'wk')).toBe(true); // union
    expect(store.hasDelivered('e-new', 'wk')).toBe(true); // union
    expect(store.getCursor('wk')).toBe('20'); // winner by progress
  });

  it('agy: legacy files left in place after migration', async () => {
    const dir = tempDir();
    writeFileSync(join(dir,'s1.cursors.json'), JSON.stringify({version:1,cursors:[['wk','1']],deliveredIds:['e1']}));
    writeFileSync(join(dir,'s1.watches.json'), JSON.stringify({version:1,watches:[],overrides:{}}));
    await migrateLegacyState({seatDir: dir, adapter: 'agy'});
    expect(existsSync(join(dir,'s1.cursors.json'))).toBe(true);
    expect(existsSync(join(dir,'s1.watches.json'))).toBe(true);
  });

  it('agy: crash mid-migration (no layout.json) finishes on next start without rewinding or losing seen', async () => {
    const dir = tempDir();
    writeFileSync(join(dir,'s1.cursors.json'), JSON.stringify({version:1,cursors:[['wk','5']],deliveredIds:['e1']}));
    writeFileSync(join(dir,'s1.watches.json'), JSON.stringify({version:1,watches:[],overrides:{}}));
    // simulate partial v1 write: seen exists, layout missing
    writeFileSync(join(dir,'seen.json'), JSON.stringify({v:1,max:8192,ids:['e1']}));
    writeFileSync(join(dir,'cursors.json'), JSON.stringify({v:1,cursors:{wk:{cursor:'5',seq:0}}}));
    expect(existsSync(join(dir,'layout.json'))).toBe(false);
    const r = await migrateLegacyState({seatDir: dir, adapter: 'agy'});
    expect(r.migrated).toBe(true);
    const store = openStateStore({seatDir: dir, adapter: 'agy'});
    await store.initialize();
    expect(store.hasDelivered('e1', 'wk')).toBe(true);
    expect(store.getCursor('wk')).toBe('5');
  });

  it('agy: running migration twice is a no-op', async () => {
    const dir = tempDir();
    writeFileSync(join(dir,'s1.cursors.json'), JSON.stringify({version:1,cursors:[['wk','1']],deliveredIds:['e1']}));
    writeFileSync(join(dir,'s1.watches.json'), JSON.stringify({version:1,watches:[],overrides:{}}));
    const r1 = await migrateLegacyState({seatDir: dir, adapter: 'agy'});
    const r2 = await migrateLegacyState({seatDir: dir, adapter: 'agy'});
    expect(r1.migrated).toBe(true);
    expect(r2.migrated).toBe(false);
  });

  it('opencode: legacy files left in place after migration', async () => {
    const dir = tempDir();
    writeFileSync(join(dir,'k1.watch.json'), JSON.stringify({version:1,directory:'/p',definition:{id:'w1',server:'s',name:'n',arguments:{},mode:'poll'},cursor:'c1',pending:[],seen:['e1'],stopped:false,status:'active'}));
    await migrateLegacyState({seatDir: dir, adapter: 'opencode'});
    expect(existsSync(join(dir,'k1.watch.json'))).toBe(true);
  });

  it('opencode: crash mid-migration (no layout.json) finishes on next start without rewinding or losing seen', async () => {
    const dir = tempDir();
    writeFileSync(join(dir,'k1.watch.json'), JSON.stringify({version:1,directory:'/p',definition:{id:'w1',server:'s',name:'n',arguments:{},mode:'poll'},cursor:'c1',pending:[],seen:['e1'],stopped:false,status:'active'}));
    // partial v1 write, no layout
    writeFileSync(join(dir,'seen.json'), JSON.stringify({v:1,max:8192,ids:['e1']}));
    const r = await migrateLegacyState({seatDir: dir, adapter: 'opencode'});
    expect(r.migrated).toBe(true);
    const store = openStateStore({seatDir: dir, adapter: 'opencode'});
    await store.initialize();
    expect(store.hasDelivered('e1', 'k1')).toBe(true);
    expect(store.getCursor('k1')).toBe('c1');
  });

  it('opencode: running migration twice is a no-op', async () => {
    const dir = tempDir();
    writeFileSync(join(dir,'k1.watch.json'), JSON.stringify({version:1,directory:'/p',definition:{id:'w1',server:'s',name:'n',arguments:{},mode:'poll'},cursor:'c1',pending:[],seen:['e1'],stopped:false,status:'active'}));
    const r1 = await migrateLegacyState({seatDir: dir, adapter: 'opencode'});
    const r2 = await migrateLegacyState({seatDir: dir, adapter: 'opencode'});
    expect(r1.migrated).toBe(true);
    expect(r2.migrated).toBe(false);
  });
});

describe('migration lock shares the store lock', () => {
  it('initialize takes over a stale lock file left by a killed holder', async () => {
    const dir = tempDir();
    const store = openStateStore({seatDir: dir, adapter: 'pi'});
    await store.initialize();
    await store.storeBeforeAck({
      watchKey: 'w1', seenEventId: 'e1', cursor: 'c1',
      observation: {type: 'event', event: {eventId: 'e1', name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}},
    });
    // Simulate SIGKILL mid-hold: a lock file whose owner pid is dead.
    const paths = statePaths(storeDirForSeat(dir));
    mkdirSync(join(storeDirForSeat(dir), 'locks'), {recursive: true});
    writeFileSync(paths.lock, JSON.stringify({pid: 99999999, ts: Date.now() - 60_000, token: 'dead-holder'}) + '\n');
    // A fresh process starting up must take over, not fail with StateLockTimeout.
    const restarted = openStateStore({seatDir: dir, adapter: 'pi'});
    await restarted.initialize();
    expect(restarted.hasDelivered('e1', 'w1')).toBe(true);
    expect(restarted.getCursor('w1')).toBe('c1');
    const r = await restarted.storeBeforeAck({
      watchKey: 'w1', seenEventId: 'e2', cursor: 'c2',
      observation: {type: 'event', event: {eventId: 'e2', name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}},
    });
    expect(r.accepted).toBe(true);
  });
});

describe('agy lone legacy inbox', () => {
  const loneFx = join(dirname(fileURLToPath(import.meta.url)), '../fixtures/legacy/agy-lone');

  it('migrates a lone <base>.json inbox with no cursor/watch siblings', async () => {
    const dir = tempDir();
    cpSync(loneFx, dir, {recursive: true});
    const r = await migrateLegacyState({seatDir: dir, adapter: 'agy'});
    expect(r.migrated).toBe(true);
    expect(r.snapshot?.seenIncomplete).toBe(true);
    const store = openStateStore({seatDir: dir, adapter: 'agy'});
    await store.initialize();
    const ids = store.readPending().items.map(i => i.id).sort();
    expect(ids).toEqual(['event:["w1","e-lone-1"]', 'event:["w1","e-lone-2"]']);
    // No cursor to rewind: fresh store has no cursor for the watch.
    expect(store.getCursor('w1')).toBe(null);
  });

  it('lone pending items do not repeat: replay is duplicate, second migrate is a no-op', async () => {
    const dir = tempDir();
    cpSync(loneFx, dir, {recursive: true});
    await migrateLegacyState({seatDir: dir, adapter: 'agy'});
    const store = openStateStore({seatDir: dir, adapter: 'agy'});
    await store.initialize();
    const r = await store.storeBeforeAck({
      watchKey: 'w1', seenEventId: 'e-lone-1',
      observation: {type: 'event', event: {eventId: 'e-lone-1', name: 'example.changed', timestamp: '2026-01-01T00:00:00Z', data: {}}},
    });
    expect(r.duplicate).toBe(true);
    const r2 = await migrateLegacyState({seatDir: dir, adapter: 'agy'});
    expect(r2.migrated).toBe(false);
    expect(store.readPending().items).toHaveLength(2);
  });
});

describe('flat seat adoption into state/', () => {
  it('moves a flat pre-layout v1 store into state/ without loss', async () => {
    const dir = tempDir();
    const watches = {v: 1, watches: [{id: 'w1', server: 's', name: 'n', arguments: {}, mode: 'push', phase: 'active', status: 'active'}]};
    const cursors = {v: 1, cursors: {w1: {cursor: 'c9', seq: 4}}};
    const seen = {v: 1, max: 8192, ids: ['["w1","e1"]']};
    const pending = {v: 1, nextSeq: 5, items: [{id: 'event:["w1","e1"]', watchKey: 'w1', seq: 4, cursor: 'c9', observation: {type: 'event', event: {eventId: 'e1', name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {}}}, enqueuedAt: '2026-01-01T00:00:00Z'}]};
    writeFileSync(join(dir, 'layout.json'), JSON.stringify({v: 1, adapter: 'opencode', stateDir: dir, createdAt: '2026-01-01T00:00:00Z'}) + '\n');
    writeFileSync(join(dir, 'watches.json'), JSON.stringify(watches) + '\n');
    writeFileSync(join(dir, 'cursors.json'), JSON.stringify(cursors) + '\n');
    writeFileSync(join(dir, 'seen.json'), JSON.stringify(seen) + '\n');
    writeFileSync(join(dir, 'pending.json'), JSON.stringify(pending) + '\n');
    // legacy + unrelated files stay put
    writeFileSync(join(dir, 'k1.watch.json'), JSON.stringify({version: 1}) + '\n');
    writeFileSync(join(dir, 'kv.json'), JSON.stringify({}) + '\n');

    const store = openStateStore({seatDir: dir, adapter: 'opencode'});
    await store.initialize();
    for (const f of ['layout.json', 'watches.json', 'cursors.json', 'seen.json', 'pending.json']) {
      expect(existsSync(join(dir, 'state', f)), f).toBe(true);
      expect(existsSync(join(dir, f)), f).toBe(false);
    }
    expect(existsSync(join(dir, 'k1.watch.json'))).toBe(true);
    expect(existsSync(join(dir, 'kv.json'))).toBe(true);
    expect(store.getCursor('w1')).toBe('c9');
    expect(store.hasDelivered('e1', 'w1')).toBe(true);
    expect(store.readPending().items.map(i => i.id)).toEqual(['event:["w1","e1"]']);
    // adopted layout points at its new home
    expect(store.readLayout()?.stateDir).toBe(join(dir, 'state'));
  });
});
