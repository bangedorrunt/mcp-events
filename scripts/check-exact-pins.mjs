#!/usr/bin/env node
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { join } from 'node:path';

const root = new URL('..', import.meta.url).pathname;
const errors = [];
const range = /[\^~*xX]|>=|<=|>|<|\|\|| - |latest|next|canary|workspace:\^|workspace:~/;

function walk(dir) {
  for (const entry of readdirSync(dir)) {
    if (entry === 'node_modules' || entry === '.git' || entry === 'dist') continue;
    const p = join(dir, entry);
    const st = statSync(p);
    if (st.isDirectory()) walk(p);
    else if (entry === 'package.json') check(p);
  }
}

function check(path) {
  const pkg = JSON.parse(readFileSync(path, 'utf8'));
  for (const field of ['dependencies', 'devDependencies', 'optionalDependencies', 'peerDependencies']) {
    const deps = pkg[field];
    if (!deps) continue;
    for (const [name, version] of Object.entries(deps)) {
      if (typeof version !== 'string') continue;
      if (version.startsWith('workspace:')) {
        if (version !== 'workspace:*' && range.test(version)) errors.push(`${path}: ${field}.${name}=${version}`);
        continue;
      }
      if (version.startsWith('file:') || version.startsWith('link:')) continue;
      if (range.test(version) || !/^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/.test(version)) {
        errors.push(`${path}: ${field}.${name}=${version}`);
      }
    }
  }
}

walk(root);
if (errors.length) {
  console.error('Non-exact dependency pins found:');
  for (const e of errors) console.error(`  ${e}`);
  process.exit(1);
}
console.log('ok: exact pins');
