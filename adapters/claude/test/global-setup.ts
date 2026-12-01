import {execFileSync} from 'node:child_process';
import {fileURLToPath} from 'node:url';

export default function setup() {
  execFileSync(process.execPath, ['scripts/build.mjs'], {cwd: fileURLToPath(new URL('..', import.meta.url)), stdio: 'ignore'});
}
