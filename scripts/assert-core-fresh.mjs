import {readdirSync, statSync} from 'node:fs';
import {join, resolve} from 'node:path';
import {fileURLToPath} from 'node:url';

function newestMtime(dir) {
  let newest = 0;
  const walk = (d) => {
    for (const entry of readdirSync(d, {withFileTypes: true})) {
      const p = join(d, entry.name);
      if (entry.isDirectory()) { walk(p); continue; }
      if (!entry.isFile()) continue;
      const mt = statSync(p).mtimeMs;
      if (mt > newest) newest = mt;
    }
  };
  walk(dir);
  return newest;
}

export function assertCoreFresh(coreDir = resolve(fileURLToPath(new URL('..', import.meta.url)), 'packages/core')) {
  const src = join(coreDir, 'src');
  const dist = join(coreDir, 'dist');
  let srcMtime = 0;
  let distMtime = 0;
  try { srcMtime = newestMtime(src); }
  catch (e) { throw new Error(`@mcp-events/core src missing at ${src}: ${e.message}`); }
  try { distMtime = newestMtime(dist); }
  catch (e) { throw new Error(`@mcp-events/core dist missing at ${dist}. Run: npm run -w @mcp-events/core build`); }
  if (distMtime === 0) throw new Error(`@mcp-events/core dist is empty at ${dist}. Run: npm run -w @mcp-events/core build`);
  if (srcMtime > distMtime) {
    throw new Error(`Stale @mcp-events/core: newest src mtime ${new Date(srcMtime).toISOString()} > newest dist mtime ${new Date(distMtime).toISOString()}. Run: npm run -w @mcp-events/core build`);
  }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  assertCoreFresh();
  process.stdout.write('[build] @mcp-events/core dist is fresh\n');
}
