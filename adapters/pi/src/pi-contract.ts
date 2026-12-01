import type {InboxItem} from './session-state.js';

export const OBSERVATION_EVENT = 'mcp-events:observation';
export const MESSAGE_TYPE = 'mcp-events';
export const STATUS_MESSAGE_TYPE = 'mcp-events-status';
export type PiEventBatch = {events: readonly InboxItem[]; batchId: string};
