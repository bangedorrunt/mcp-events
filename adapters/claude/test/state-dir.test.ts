import {join, resolve} from 'node:path';
import {describe, expect, it} from 'vitest';
import {resolveSessionStateDir} from '../src/state-dir.js';

describe('resolveSessionStateDir', () => {
  it('passes the configured stateDir through with no per-session dir', () => {
    const configPath = '/proj/.claude/mcp-events.json';
    // Every session of one seat resolves identically: one store per seat.
    expect(resolveSessionStateDir('state', configPath, '/default')).toBe(
      resolve('/proj/.claude', 'state'),
    );
    expect(resolveSessionStateDir('state', configPath, '/default')).toBe(
      resolveSessionStateDir('state', configPath, '/other-default'),
    );
  });

  it('resolves a nested configured dir against the config file', () => {
    expect(resolveSessionStateDir('data/ev', '/p/.claude/mcp-events.json', '/d')).toBe(
      join('/p/.claude', 'data', 'ev'),
    );
  });

  it('falls back to the default dir when unset', () => {
    expect(resolveSessionStateDir(undefined, '/p/.claude/mcp-events.json', '/d')).toBe('/d');
    expect(resolveSessionStateDir('', '/p/.claude/mcp-events.json', '/d')).toBe('/d');
  });
});
