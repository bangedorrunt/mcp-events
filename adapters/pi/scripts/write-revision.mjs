import {execFileSync} from 'node:child_process';
import {existsSync, readFileSync, writeFileSync} from 'node:fs';
import {dirname, join} from 'node:path';
import {fileURLToPath} from 'node:url';

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const pinned = process.env.FLYWHEEL_PLUGIN_REV ?? (existsSync(join(root, 'REVISION')) ? readFileSync(join(root, 'REVISION'), 'utf8').trim() : undefined);
let rev = pinned;
if (!rev) {
  try {
    rev = execFileSync('git', ['rev-parse', '--short', 'HEAD'], {cwd: root, encoding: 'utf8'}).trim();
  } catch {
    rev = 'unknown';
  }
}
const dist = join(root, 'dist');
writeFileSync(join(dist, 'REVISION'), `${rev}\n`);

// REVISION only; version define is handled by esbuild bundle in build.mjs.


console.log(`pi-mcp-events: build rev ${rev}`);
