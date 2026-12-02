import {join, resolve} from 'node:path';
import {describe, expect, it} from 'vitest';
import {resolveSessionStateDir} from '../src/state-dir.js';

describe('resolveSessionStateDir', () => {
  it('passes the configured stateDir through with no per-session dir', () => {
    const configPath = '/proj/.pi/mcp-events.json';
    // Every session of one seat resolves identically: one store per seat.
    expect(resolveSessionStateDir('state', configPath, '/default')).toBe(
      resolve('/proj/.pi', 'state'),
    );
    expect(resolveSessionStateDir('state', configPath, '/default')).toBe(
      resolveSessionStateDir('state', configPath, '/other-default'),
    );
  });

  it('resolves a nested configured dir against the config file', () => {
    expect(resolveSessionStateDir('data/ev', '/p/.pi/mcp-events.json', '/d')).toBe(
      join('/p/.pi', 'data', 'ev'),
    );
  });

  it('falls back to the default dir when unset', () => {
    expect(resolveSessionStateDir(undefined, '/p/.pi/mcp-events.json', '/d')).toBe('/d');
    expect(resolveSessionStateDir('', '/p/.pi/mcp-events.json', '/d')).toBe('/d');
  });
});
