import {dirname, resolve} from 'node:path';

/**
 * Resolve the dir the adapter hands to its SessionState. Under the unified
 * layout the configured stateDir IS the store: it passes through unchanged,
 * with no per-session hash dir. (A seat shared by sessions shares one store;
 * the file lock serializes writes and delivery claims are owner-fenced, so
 * sequential resume and concurrent sessions stay safe; each event is then
 * delivered once per seat rather than once per session.)
 */
export function resolveSessionStateDir(
  configStateDir: string | undefined,
  configPath: string,
  defaultDir: string,
): string {
  if (configStateDir !== undefined && configStateDir !== '') {
    return resolve(dirname(configPath), configStateDir);
  }
  return defaultDir;
}
