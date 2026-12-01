import {canonical, normalizeTimestampOffset} from '../core/protocol.js';

export {canonical};

export function eventTime(timestamp: string): number {
  return Date.parse(normalizeTimestampOffset(timestamp));
}
