import {mkdtempSync, rmSync, readFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join, basename} from 'node:path';
import {describe, expect, it, afterEach} from 'vitest';
import {SessionState, type SessionIdentity} from '../src/session-state.js';

const dirs: string[] = [];
function tempDir(prefix: string) {
  const d = mkdtempSync(join(tmpdir(), prefix));
  dirs.push(d);
  return d;
}
afterEach(() => { for (const d of dirs.splice(0)) rmSync(d, {recursive: true, force: true}); });

const pi: SessionIdentity = {plugin: 'pi-mcp-events', adapter: 'pi', rev: () => 'rev-pi'};
const claude: SessionIdentity = {plugin: 'claude-mcp-events', adapter: 'claude', rev: () => 'rev-claude'};

function readMarker(dir: string) {
  return JSON.parse(readFileSync(join(dir, 'load-marker.json'), 'utf8'));
}

describe('session facade (bd-alfv0 step 6)', () => {
  it('stamps one store marker from the injected pi identity', async () => {
    const dir = tempDir('core-session-pi-');
    const state = new SessionState(dir, {identity: pi});
    await state.initialize();
    const marker = readMarker(dir);
    expect(marker.v).toBe(1);
    expect(marker.package).toBe('pi-mcp-events');
    expect(marker.adapter).toBe('pi');
    expect(marker.rev).toBe('rev-pi');
    expect(marker.stateDir).toBe(dir);
  });

  it('stamps one store marker from the injected claude identity', async () => {
    const dir = tempDir('core-session-claude-');
    const state = new SessionState(dir, {identity: claude});
    await state.initialize();
    const marker = readMarker(dir);
    expect(marker.package).toBe('claude-mcp-events');
    expect(marker.adapter).toBe('claude');
    expect(marker.rev).toBe('rev-claude');
  });

  it('scopes the memory fallback tmp dir per adapter identity', async () => {
    const piState = new SessionState(undefined, {identity: pi});
    await piState.initialize();
    expect(basename(piState.storeHandle?.storeDir ?? '')).toMatch(/^pi-mcp-state-/);
    const claudeState = new SessionState(undefined, {identity: claude});
    await claudeState.initialize();
    expect(basename(claudeState.storeHandle?.storeDir ?? '')).toMatch(/^claude-mcp-state-/);
  });

  it('round-trips watches and cursors through the same v1 store for either identity', async () => {
    for (const identity of [pi, claude]) {
      const dir = tempDir('core-session-store-');
      const state = new SessionState(dir, {identity});
      await state.saveWatch({id: 'w1', server: 's', name: 'n', arguments: {}, mode: 'poll', phase: 'active'} as any);
      await state.setCursor('w1', 'c9');
      expect(state.getCursor('w1')).toBe('c9');
      expect(state.watches.map(w => w.id)).toEqual(['w1']);
      const reopened = new SessionState(dir, {identity});
      await reopened.initialize();
      expect(reopened.getCursor('w1')).toBe('c9');
    }
  });
});
