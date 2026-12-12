import {appendFileSync, closeSync, mkdirSync, openSync} from 'node:fs';
import {join, resolve, sep} from 'node:path';

export type DeliveryLogRow = {
  ts: string;
  watch: string;
  name: string;
  event_id: string;
  cursor: string | null;
  mail_id?: string | null;
  rungDir?: string | undefined;
};

// The flywheel wake-rung dir for a seat state dir in the standard layout
// (`<state>/mcp-events/<project>/<pin>/state`), or undefined elsewhere.
export function rungDirForStateDir(stateDir: string): string | undefined {
  const parts = resolve(stateDir).split(sep);
  if (parts.length >= 4 && parts[parts.length - 4] === 'mcp-events' && parts[parts.length - 1] === 'state') {
    return join(...parts.slice(0, parts.length - 4), 'wake-rung');
  }
  return undefined;
}

function claimRung(rungDir: string, id: string): void {
  const safe = id.replace(/[^A-Za-z0-9_-]/g, '_').slice(0, 120) || 'empty';
  try {
    mkdirSync(rungDir, {recursive: true});
    closeSync(openSync(join(rungDir, `${safe}.rung`), 'wx'));
  } catch { /* already claimed: the one-marker rule keeps the first claimer */ }
}

export function recordDelivery(row: DeliveryLogRow): void {
  if (row.rungDir) {
    claimRung(row.rungDir, row.event_id);
    if (row.mail_id) claimRung(row.rungDir, row.mail_id);
  }
  const path = process.env.MCP_EVENTS_DELIVERY_LOG;
  if (!path) return;
  const {rungDir: _rungDir, mail_id, ...rest} = row;
  const logRow = mail_id ? {...rest, mail_id} : rest;
  appendFileSync(path, `${JSON.stringify(logRow)}\n`);
}
