import {mkdirSync, renameSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';

export interface LoadMarker {
  v: 1;
  adapter: 'agy';
  package: string;
  version: string;
  rev?: string | null;
  pid: number;
  ppid: number | null;
  started_at: string;
}

const MARKER = 'load-marker.json';

export function writeLoadMarker(
  directory: string,
  marker: {package: string; version?: string; rev?: string | null},
): void {
  mkdirSync(directory, {recursive: true, mode: 0o700});
  const stamped: LoadMarker = {
    v: 1,
    adapter: 'agy',
    package: marker.package,
    version: marker.version ?? '0.0.0',
    ...(marker.rev !== undefined ? {rev: marker.rev} : {}),
    pid: process.pid,
    ppid: process.ppid,
    started_at: new Date().toISOString(),
  };
  const path = join(directory, MARKER);
  const tmp = `${path}.${process.pid}.tmp`;
  writeFileSync(tmp, `${JSON.stringify(stamped)}\n`, {mode: 0o600});
  renameSync(tmp, path);
}
