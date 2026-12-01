import {assertCoreFresh} from '../../../scripts/assert-core-fresh.mjs';
assertCoreFresh();

import {mkdir, readFile} from 'node:fs/promises';
import {build} from 'esbuild';

const pkg = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8'));

await mkdir('dist', {recursive: true});

await build({
  entryPoints: ['src/extension.ts'],
  outfile: 'dist/extension.js',
  bundle: true,
  platform: 'node',
  format: 'esm',
  target: 'node24',
  legalComments: 'eof',
  banner: {js: "import {createRequire as __createRequire} from 'node:module'; const require = __createRequire(import.meta.url);"},
  define: {
    __MCP_EVENTS_VERSION__: JSON.stringify(pkg.version),
  },
  // pi host provides these at runtime
  external: [
    '@earendil-works/pi-coding-agent',
    '@earendil-works/pi-ai',
    '@earendil-works/pi-tui',
    '@sinclair/typebox',
  ],
  logLevel: 'info',
});
