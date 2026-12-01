import {execFileSync} from 'node:child_process';
import {readFileSync} from 'node:fs';
import {join} from 'node:path';
import {describe, expect, it} from 'vitest';

describe('pi build version define', () => {
  it('built bundle reports adapter version, not 0.0.0-dev', () => {
    const root = join(import.meta.dirname, '..');
    execFileSync(process.execPath, ['scripts/build.mjs'], {cwd: root, stdio: 'pipe'});
    const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
    const bundle = readFileSync(join(root, 'dist/extension.js'), 'utf8');
    expect(bundle).toMatch(new RegExp(`mcpEventsVersion\\s*=\\s*"${pkg.version.replace(/\./g, '\\.')}"`));
    expect(bundle).toMatch(/clientInfo\s*=\s*\{\s*name:\s*"pi-mcp-events",\s*version:\s*mcpEventsVersion\s*\}/);
  });
});
