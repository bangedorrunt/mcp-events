import {mkdtempSync, readFileSync, rmSync, statSync, writeFileSync} from 'node:fs';
import {homedir, tmpdir} from 'node:os';
import {join} from 'node:path';
import {describe, expect, it} from 'vitest';
import {pluginStateDirectory, readLoadMarker, writeLoadMarker} from '../src/load-marker.js';

describe('claude bridge load marker', () => {
  it('stamps the bridge pid and ppid into the seat state dir', () => {
    const dir = mkdtempSync(join(tmpdir(), 'claude-mcp-marker-'));
    try {
      expect(readLoadMarker(dir)).toBeUndefined();
      const marker = {package: 'claude-mcp-events', version: '0.1.0', rev: 'ce9b1549'};
      writeLoadMarker(dir, marker);
      const written = JSON.parse(readFileSync(join(dir, 'load-marker.json'), 'utf8'));
      expect(written).toEqual({...marker, pid: process.pid, ppid: process.ppid});
      expect(readLoadMarker(dir)).toEqual(written);
      expect(statSync(join(dir, 'load-marker.json')).mode & 0o777).toBe(0o600);
    } finally {
      rmSync(dir, {recursive: true, force: true});
    }
  });

  it('lands beside the cursors file when the bridge lacks the seat env', () => {
    const dir = mkdtempSync(join(tmpdir(), 'claude-mcp-dir-'));
    try {
      // Real seat: MCP_EVENTS_CONFIG points at this file, MCP_EVENTS_STATE_DIR
      // is not inherited by the bridge, and config.stateDir is the seat state
      // dir where SessionState writes <hash>.json.cursors.json.
      const configPath = join(dir, 'mcp-events.json');
      const seatState = join(dir, 'state');
      writeFileSync(configPath, JSON.stringify({stateDir: seatState}));
      const envRoot = join(homedir(), '.claude', 'plugins', 'data', 'mcp-events-inline', 'state');
      expect(pluginStateDirectory(configPath, envRoot)).toBe(seatState);

      writeFileSync(configPath, JSON.stringify({}));
      expect(pluginStateDirectory(configPath, envRoot)).toBe(envRoot);
    } finally {
      rmSync(dir, {recursive: true, force: true});
    }
  });
});
