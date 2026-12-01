import {appendFileSync} from 'node:fs';

export type DeliveryLogRow = {
  ts: string;
  watch: string;
  name: string;
  event_id: string;
  cursor: string | null;
};

export function recordDelivery(row: DeliveryLogRow): void {
  const path = process.env.MCP_EVENTS_DELIVERY_LOG;
  if (!path) return;
  appendFileSync(path, `${JSON.stringify(row)}\n`);
}
