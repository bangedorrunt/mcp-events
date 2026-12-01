import {chmod, mkdir, stat} from 'node:fs/promises';
import {build} from 'esbuild';

const entrypoints = [
  {in: 'src/bridge.ts', out: 'plugins/mcp-events/dist/bridge.mjs'},
  {in: 'src/hook.ts', out: 'plugins/mcp-events/dist/hook.mjs'},
  {in: 'src/relay.ts', out: 'plugins/mcp-events/dist/relay.mjs'},
  {in: 'src/statusline.ts', out: 'plugins/mcp-events/dist/statusline.mjs'},
];

const banner = {
  js: "import {createRequire as __createRequire} from 'node:module'; const require = __createRequire(import.meta.url);",
};

await mkdir('plugins/mcp-events/dist', {recursive: true});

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
    logLevel: 'info',
  });
  await chmod(out, 0o755);
  const info = await stat(out);
  process.stdout.write(`[build] ${out}: ${(info.size / 1024).toFixed(1)} KiB\n`);
}));
