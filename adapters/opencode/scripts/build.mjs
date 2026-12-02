import {assertCoreFresh} from '../../../scripts/assert-core-fresh.mjs';
assertCoreFresh();

import {mkdir, readFile, rm} from 'node:fs/promises';
import {build} from 'esbuild';

const pkg = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8'));

const entrypoints = [
  {in: 'src/index.ts', out: 'dist/index.js'},
  {in: 'src/tui.ts', out: 'dist/tui.js'},
  {in: 'src/rpc.ts', out: 'dist/rpc.js'},
  // Testable built export (single bundle, single module state) for e2e.
  {in: 'src/testing.ts', out: 'dist/testing.js'},
];

const banner = {
  js: "import {createRequire as __createRequire} from 'node:module'; const require = __createRequire(import.meta.url);",
};

await mkdir('dist', {recursive: true});

await Promise.all(entrypoints.map(async ({in: entry, out}) => {
  await build({
    entryPoints: [entry],
    outfile: out,
    bundle: true,
    platform: 'node',
    format: 'esm',
    target: 'node22',
    legalComments: 'eof',
    banner,
    external: ['@opencode-ai/plugin', '@opencode/plugin'],
    define: {
      __MCP_EVENTS_VERSION__: JSON.stringify(pkg.version),
    },
    logLevel: 'info',
  });
  process.stdout.write(`[build] ${out}\n`);
}));
