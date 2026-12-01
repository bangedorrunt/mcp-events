import type {AdapterId} from '@mcp-events/core';

export type ConformanceShim = {
  adapter: AdapterId;
  /** Record a delivery log row using the adapter's canonical delivery-log behavior. */
  recordDelivery: (row: {
    ts: string;
    watch: string;
    name: string;
    event_id: string;
    cursor: string | null;
  }) => void;
};
