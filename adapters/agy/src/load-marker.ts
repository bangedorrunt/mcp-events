import {mkdirSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';

export interface LoadMarker {
  package: string;
  pid: number;
  ppid: number;
}

const MARKER = 'load-marker.json';

export function writeLoadMarker(directory: string, marker: Omit<LoadMarker, 'pid' | 'ppid'>): void {
  mkdirSync(directory, {recursive: true, mode: 0o700});
  const stamped: LoadMarker = {...marker, pid: process.pid, ppid: process.ppid};
  writeFileSync(join(directory, MARKER), `${JSON.stringify(stamped)}\n`, {mode: 0o600});
}
