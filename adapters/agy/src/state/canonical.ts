import {canonical, normalizeTimestampOffset} from '@mcp-events/core';

export {canonical};

export function eventTime(timestamp: string): number {
  return Date.parse(normalizeTimestampOffset(timestamp));
}
