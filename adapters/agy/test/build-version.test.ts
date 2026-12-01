import {readFileSync} from 'node:fs';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {describe, expect, it} from 'vitest';

const root = fileURLToPath(new URL('..', import.meta.url));
const version = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8')).version as string;

describe('built bundle version', () => {
  it('embeds adapter version, not 0.0.0-dev fallback', () => {
    const bridge = readFileSync(join(root, 'plugins/mcp-events/dist/bridge.mjs'), 'utf8');
    expect(bridge).not.toContain('__MCP_EVENTS_VERSION__');
    expect(bridge).toContain(JSON.stringify(version));
    expect(bridge).not.toMatch(/version:\s*["']0\.0\.0-dev["']/);
  });
});
