import {execFileSync} from 'node:child_process';
import {readFileSync} from 'node:fs';
import {join} from 'node:path';
import {describe, expect, it} from 'vitest';

describe('pi build version define', () => {
  it('built dist reports adapter version, not 0.0.0-dev', () => {
    const root = join(import.meta.dirname, '..');
    execFileSync(process.execPath, ['scripts/write-revision.mjs'], {
      cwd: root,
      stdio: 'pipe',
    });
    execFileSync('npm', ['run', '-s', 'build'], {cwd: root, stdio: 'pipe'});
    const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
    // core dist is patched by build; verify clientInfo version in core protocol
    const coreProtocol = readFileSync(join(root, '..', '..', 'packages', 'core', 'dist', 'protocol.js'), 'utf8');
    expect(coreProtocol).toContain(JSON.stringify(pkg.version));
    expect(coreProtocol).toMatch(/clientInfo\s*=\s*\{[^}]*version:\s*mcpEventsVersion/);
    // first branch resolves to pkg.version, not 0.0.0-dev
    expect(coreProtocol).not.toMatch(/const mcpEventsVersion\s*=\s*(?:typeof\s*)?["']0\.0\.0-dev["']/);
  });
});
