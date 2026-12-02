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
// Bundles live in plugins/mcp-events/dist, so the marker reader looks for
// ./REVISION next to its own module (bundled or src).
const dist = join(root, 'plugins', 'mcp-events', 'dist');
writeFileSync(join(dist, 'REVISION'), `${rev}\n`);

console.log(`agy-mcp-events: build rev ${rev}`);
