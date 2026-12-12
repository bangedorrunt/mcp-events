/*
 * Ported from pi-mcp-events (https://github.com/sanity-io/pi-mcp-events)
 * Copyright (c) 2026 Sanity AS
 * SPDX-License-Identifier: MIT
 */
import {appendFileSync, closeSync, mkdirSync, openSync} from 'node:fs';
import {join, resolve, sep} from 'node:path';

/** Opt-in per-delivery journal: ids and cursor only, never event data. */
export type DeliveryLogRow = {
  ts: string;
  watch: string;
  name: string;
  event_id: string;
  cursor: string | null;
  /** The delivered mail's id when the event carried one (bd-2a5wn). */
  mail_id?: string | null;
  /** Flywheel wake-rung dir: claim markers for this delivery (bd-2a5wn). */
  rungDir?: string | undefined;
};

/**
 * The flywheel wake-rung dir for a seat state dir in the standard layout
 * (`<state>/mcp-events/<project>/<pin>/state`), or undefined elsewhere.
 */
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

/**
 * Append one row for an event accepted into the session. The caller must call
 * this BEFORE the cursor checkpoint: a crash then leaves at most the last
 * pre-checkpoint row repeated, which is what the restart proof counts.
 * The rung claim runs even without a log path: it is the ack the doorbell
 * expiry reads to stay silent for a plugin-delivered mail.
 */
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
