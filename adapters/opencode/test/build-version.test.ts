import {readFileSync} from 'node:fs';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {describe, expect, it} from 'vitest';

const root = fileURLToPath(new URL('..', import.meta.url));
const version = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8')).version as string;

describe('built bundle version', () => {
  it('embeds adapter version, not 0.0.0-dev fallback', () => {
    for (const file of ['dist/index.js', 'dist/tui.js', 'dist/rpc.js']) {
      const built = readFileSync(join(root, file), 'utf8');
      expect(built).not.toContain('__MCP_EVENTS_VERSION__');
      expect(built).not.toMatch(/version:\s*["']0\.0\.0-dev["']/);
      if (built.includes('pi-mcp-events')) expect(built).toContain(JSON.stringify(version));
    }
  });
});
