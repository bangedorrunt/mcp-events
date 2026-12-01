// Portions adapted from @sanity-labs/pi-mcp-events (https://github.com/sanity-labs/pi-mcp-events), MIT License.
import {readFileSync} from 'node:fs';
import {dirname, resolve} from 'node:path';
import {parseConfig, type EventsConfig} from './core/index.js';

type RawServer = {transport?: string; tokenFile?: unknown; headers?: Record<string, unknown>};

// Expand tokenFile before the upstream strict schema sees the unknown key.
export function readLocalConfig(configPath: string): EventsConfig {
  const raw = JSON.parse(readFileSync(configPath, 'utf8')) as {servers?: Record<string, RawServer>} & Record<string, unknown>;
  const base = dirname(configPath);
  const servers: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(raw.servers ?? {})) {
    const server = value as RawServer;
    if (server?.transport !== 'http' || server.tokenFile === undefined) {
      servers[name] = value;
      continue;
    }
    const {tokenFile, headers, ...rest} = server;
    if (typeof tokenFile !== 'string' || !tokenFile.trim()) {
      throw new Error(`MCP Events server "${name}": tokenFile must be a nonempty path`);
    }
    const token = readFileSync(resolve(base, tokenFile), 'utf8').trim();
    if (!token) throw new Error(`MCP Events server "${name}": tokenFile is empty`);
    servers[name] = {...rest, headers: {...headers, Authorization: `Bearer ${token}`}};
  }
  return parseConfig({...raw, servers});
}
