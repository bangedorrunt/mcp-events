import {execFileSync} from 'node:child_process';
import {existsSync, readFileSync, readdirSync, statSync, writeFileSync} from 'node:fs';
import {dirname, join} from 'node:path';
import {fileURLToPath} from 'node:url';

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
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

// tsc doesn't support defines; inject __MCP_EVENTS_VERSION__ so core clientInfo
// reports the adapter version instead of 0.0.0-dev.
const versionLiteral = JSON.stringify(pkg.version);
function walk(dir) {
  for (const entry of readdirSync(dir)) {
    const p = join(dir, entry);
    const st = statSync(p);
    if (st.isDirectory()) walk(p);
    else if (p.endsWith('.js')) {
      const s = readFileSync(p, 'utf8');
      if (s.includes('__MCP_EVENTS_VERSION__')) {
        writeFileSync(p, s.replaceAll('__MCP_EVENTS_VERSION__', versionLiteral));
      }
    }
  }
}
if (existsSync(dist)) walk(dist);
// tsc build keeps @mcp-events/core external; inject version into core dist too.
const coreDist = join(root, '..', '..', 'packages', 'core', 'dist');
if (existsSync(coreDist)) walk(coreDist);

console.log(`pi-mcp-events: build rev ${rev}`);
