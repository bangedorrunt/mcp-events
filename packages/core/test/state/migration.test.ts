import {mkdtempSync, mkdirSync, rmSync, writeFileSync, readFileSync, existsSync, cpSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join, dirname} from 'node:path';
import {fileURLToPath} from 'node:url';
import {afterEach, describe, expect, it} from 'vitest';
import {migrateLegacyState, readPiLegacy, readClaudeLegacy, readAgyLegacy, readOpencodeLegacy, openStateStore, statePaths} from '../../src/index.js';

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
    expect(snap?.watches?.watches[0].id).toBe('w1');
    expect(snap?.pending?.items[0].id).toBe('event:e3');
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
    expect(snap?.webhooks?.identities[0].key).toBe('k1');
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
    expect(snap?.pending?.items[0].id).toBe('event:e1');
    expect(snap?.watches?.watches[0].id).toBe('ow1');
  });
});

describe('migrateLegacyState', () => {
  it('writes v1 layout and migration.json, idempotent', async () => {
    const dir = tempDir();
    writeFileSync(join(dir, 'cursors.json'), JSON.stringify({version:1,cursors:[['wk1','c100']],deliveredIds:['e1']}));
    writeFileSync(join(dir, 'watches.json'), JSON.stringify({version:1,watches:[{id:'w1',server:'s',name:'n',arguments:{},mode:'push',phase:'active'}],overrides:{}}));
    const r1 = await migrateLegacyState({stateDir: dir, adapter: 'pi'});
    expect(r1.migrated).toBe(true);
    expect(r1.layoutWritten).toBe(true);
    expect(existsSync(join(dir, 'layout.json'))).toBe(true);
    expect(existsSync(join(dir, 'migration.json'))).toBe(true);
    const layout = JSON.parse(readFileSync(join(dir, 'layout.json'), 'utf8'));
    expect(layout.v).toBe(1);
    expect(layout.adapter).toBe('pi');
    const mig = JSON.parse(readFileSync(join(dir, 'migration.json'), 'utf8'));
    expect(mig.seenIncomplete).toBe(false);

    const r2 = await migrateLegacyState({stateDir: dir, adapter: 'pi'});
    expect(r2.migrated).toBe(false);

    const store = openStateStore({stateDir: dir, adapter: 'pi'});
    await store.initialize();
    expect(store.hasDelivered('e1')).toBe(true);
    expect(store.getCursor('wk1')).toBe('c100');
  });

  it('migrates opencode watch.json fixtures', async () => {
    const dir = tempDir();
    const fx = join(dirname(fileURLToPath(import.meta.url)), '../fixtures/legacy/opencode');
    cpSync(fx, dir, {recursive: true});
    const r = await migrateLegacyState({stateDir: dir, adapter: 'opencode'});
    expect(r.migrated).toBe(true);
    expect(r.snapshot?.seenIncomplete).toBe(false);
    const store = openStateStore({stateDir: dir, adapter: 'opencode'});
    await store.initialize();
    expect(store.hasDelivered('e-op-1')).toBe(true);
    expect(store.getCursor('abc123')).toBe('cur-9');
    expect(store.readPending().items[0]?.id).toBe('event:e-op-1');
  });

  it('migrates agy legacy fixtures (cursors+watches+webhooks)', async () => {
    const dir = tempDir();
    const fx = join(dirname(fileURLToPath(import.meta.url)), '../fixtures/legacy/agy');
    cpSync(fx, dir, {recursive: true});
    const r = await migrateLegacyState({stateDir: dir, adapter: 'agy'});
    expect(r.migrated).toBe(true);
    const store = openStateStore({stateDir: dir, adapter: 'agy'});
    await store.initialize();
    expect(store.hasDelivered('e-agy-1')).toBe(true);
    expect(store.hasDelivered('e-agy-2')).toBe(true);
    expect(store.getCursor('wk_agy_1')).toBe('cur-a');
    expect(store.readWebhooks()?.identities[0]?.key).toBe('wk_agy_1');
  });
});
