import {appendFileSync} from 'node:fs';

export type DeliveryLogRow = {
  ts: string;
  watch: string;
  name: string;
  event_id: string;
  cursor: string | null;
  mail_id?: string | null;
};

export function recordDelivery(row: DeliveryLogRow): void {
  const path = process.env.MCP_EVENTS_DELIVERY_LOG;
  if (!path) return;
  const {mail_id, ...rest} = row;
  const logRow = mail_id ? {...rest, mail_id} : rest;
  appendFileSync(path, `${JSON.stringify(logRow)}\n`);
}
