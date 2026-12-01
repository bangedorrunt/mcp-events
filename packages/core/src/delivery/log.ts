export interface DeliveryLogEntry {
  ts: string;
  adapter?: string;
  watchKey?: string;
  eventId?: string;
  phase: "accepted" | "stored" | "acked" | "delivered" | "dropped" | "error";
  detail?: Record<string, unknown>;
}

export interface DeliveryLog {
  path: string | undefined;
  append(entry: DeliveryLogEntry): void;
}

/** Create delivery log writer. No-op when path is undefined. Preserves MCP_EVENTS_DELIVERY_LOG semantics. */
export function openDeliveryLog(_path: string | undefined): DeliveryLog {
  throw new Error("NotImplemented: openDeliveryLog");
}
