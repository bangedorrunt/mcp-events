/*
 * Ported from pi-mcp-events (https://github.com/sanity-io/pi-mcp-events)
 * Copyright (c) 2026 Sanity AS
 * SPDX-License-Identifier: MIT
 */
import {appendFileSync} from 'node:fs';

/** Opt-in per-delivery journal: ids and cursor only, never event data. */
export type DeliveryLogRow = {
  ts: string;
  watch: string;
  name: string;
  event_id: string;
  cursor: string | null;
  /** The delivered mail's id when the event carried one (bd-2a5wn). */
  mail_id?: string | null;
};

/**
 * Append one row for an event accepted into the session. The caller must call
 * this BEFORE the cursor checkpoint: a crash then leaves at most the last
 * pre-checkpoint row repeated, which is what the restart proof counts.
 */
export function recordDelivery(row: DeliveryLogRow): void {
  const path = process.env.MCP_EVENTS_DELIVERY_LOG;
  if (!path) return;
  const {mail_id, ...rest} = row;
  const logRow = mail_id ? {...rest, mail_id} : rest;
  appendFileSync(path, `${JSON.stringify(logRow)}\n`);
}
