import {mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {ConsumerError} from '@mcp-events/core';
import {SessionState} from '../src/core/session-state.js';

const openCtl = vi.hoisted(() => ({boom: false}));
vi.mock('@mcp-events/core', async (importOriginal) => {
  const mod = await importOriginal<typeof import('@mcp-events/core')>();
  return {...mod, openStateStore: (...args: any[]) => {
    if (openCtl.boom) throw new TypeError('boom');
    return (mod.openStateStore as any)(...args);
  }};
});

const evt = (eventId: string) => ({
  type: 'event',
  event: {eventId, name: 'example.changed', timestamp: '2026-10-29T12:00:00Z', data: {value: 1}, cursor: eventId},
}) as any;

const dirs: string[] = [];
afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, {recursive: true, force: true});
  vi.restoreAllMocks();
});
function tempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), 'claude-session-errors-'));
  dirs.push(dir);
  return dir;
}

describe('claude inbox error contract', () => {
  it('a full inbox throws a retryable ConsumerError, not a fatal limit error (P6)', async () => {
    const state = new SessionState(undefined, {inbox: {maxItems: 1}});
    await state.accept({server: 's', watch: 'wk1', observation: evt('e1')});
    const err = await state.accept({server: 's', watch: 'wk1', observation: evt('e2')}).catch(e => e);
    expect(err).toBeInstanceOf(ConsumerError);
    expect(err.retryable).toBe(true);
  });

  it('a defect during open is rethrown, not degraded away (P7)', async () => {
    openCtl.boom = true;
    try {
      const state = new SessionState(tempDir());
      await expect(state.initialize()).rejects.toThrow(TypeError);
      expect(state.mode).not.toBe('degraded');
    } finally {
      openCtl.boom = false;
    }
  });
});
