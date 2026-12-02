import {assertCoreFresh} from '../../../scripts/assert-core-fresh.mjs';
assertCoreFresh();

import {readFile} from 'node:fs/promises';
import {build} from 'esbuild';

const pkg = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8'));

await build({
  entryPoints: ['src/main.ts'],
  outfile: 'plugins/mcp-events/dist/bridge.mjs',
  bundle: true,
  platform: 'node',
  format: 'esm',
  target: 'node24',
  legalComments: 'eof',
  banner: {js: "import {createRequire as __createRequire} from 'node:module'; const require = __createRequire(import.meta.url);"},
  define: {
    __MCP_EVENTS_VERSION__: JSON.stringify(pkg.version),
    __CLAUDE_MCP_EVENTS_VERSION__: JSON.stringify(pkg.version),
  },
  logLevel: 'info',
});

// Layout probe for the install gate: the real resolver + SessionState as an
// importable bundle (bridge.mjs is a side-effectful stdio entry and exports
// nothing). Rebuilt alongside the bridge from the same sources.
await build({
  entryPoints: ['src/state-probe.ts'],
  outfile: 'plugins/mcp-events/dist/state-probe.mjs',
  bundle: true,
  platform: 'node',
  format: 'esm',
  target: 'node24',
  legalComments: 'eof',
  banner: {js: "import {createRequire as __createRequire} from 'node:module'; const require = __createRequire(import.meta.url);"},
  define: {
    __MCP_EVENTS_VERSION__: JSON.stringify(pkg.version),
    __CLAUDE_MCP_EVENTS_VERSION__: JSON.stringify(pkg.version),
  },
  logLevel: 'info',
});
