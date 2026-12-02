import {mkdtempSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {describe, expect, it} from 'vitest';
import {scopedEventSeenKey} from '@mcp-events/core';
import {SessionState} from '../src/core/session-state.js';

const evt = (eventId: string) => ({
  type: 'event',
  event: {eventId, name: 'example.changed', timestamp: '2026-10-29T12:00:00Z', data: {value: 1}, cursor: eventId},
}) as any;

describe('claude inbox per-subscription dedupe', () => {
  it('two watches with the same eventId both deliver', async () => {
    const state = new SessionState();
    await state.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    await state.accept({server: 's', watch: 'wk2', observation: evt('e1')});
    expect(state.snapshot().map(item => item.watch).sort()).toEqual(['wk1', 'wk2']);
  });

  it('same-watch replay still dedupes', async () => {
    const state = new SessionState();
    await state.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    await state.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    expect(state.snapshot()).toHaveLength(1);
  });

  it('a bare legacy seen id suppresses any watch until it ages out', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'claude-scoped-seen-'));
    writeFileSync(join(dir, 'seen.json'), JSON.stringify({v: 1, ids: ['e9']}));
    const state = new SessionState(dir);
    await state.accept({server: 's', watch: 'wk1', observation: evt('e9')});
    expect(state.snapshot()).toHaveLength(0);
  });

  it('a scoped seen id suppresses only its own watch', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'claude-scoped-seen-'));
    writeFileSync(join(dir, 'seen.json'), JSON.stringify({v: 1, ids: [scopedEventSeenKey('wk1', 'e9')]}));
    const state = new SessionState(dir);
    await state.accept({server: 's', watch: 'wk1', observation: evt('e9')});
    await state.accept({server: 's', watch: 'wk2', observation: evt('e9')});
    expect(state.snapshot().map(item => item.watch)).toEqual(['wk2']);
  });
});
