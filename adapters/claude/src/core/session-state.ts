import {
  SessionState as CoreSessionState,
  type CheckpointOptions,
  type InboxItem,
  type InboxOptions,
  type PersistenceWarning,
  type SessionIdentity,
  type SessionStateOptions as CoreSessionStateOptions,
  type WatchDefinition,
} from '@mcp-events/core';
import {coreRev} from '../load-marker.js';

const IDENTITY: SessionIdentity = {plugin: 'claude-mcp-events', adapter: 'claude', rev: coreRev};

export type {InboxItem, InboxOptions, CheckpointOptions, PersistenceWarning, WatchDefinition};
export type SessionStateOptions = Omit<CoreSessionStateOptions, 'identity'>;

/** Claude session state: the core session facade with claude identity baked in. */
export class SessionState extends CoreSessionState {
  constructor(seatDir?: string, options: SessionStateOptions = {}) {
    super(seatDir, {...options, identity: IDENTITY});
  }
}
