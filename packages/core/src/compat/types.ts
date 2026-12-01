import type { AdapterId, CursorsFileV1, MigrationFileV1, PendingFileV1, SeenFileV1, WatchesFileV1, WebhooksFileV1 } from "../state/types.js";

export interface LegacyStateSnapshot {
  adapter: AdapterId;
  detectedFiles: string[];
  watches?: WatchesFileV1;
  cursors?: CursorsFileV1;
  seen?: SeenFileV1;
  pending?: PendingFileV1;
  webhooks?: WebhooksFileV1;
  seenIncomplete: boolean;
  notes: string[];
}

export interface MigrationResult {
  migrated: boolean;
  layoutWritten: boolean;
  migration?: MigrationFileV1;
  snapshot?: LegacyStateSnapshot;
}

export interface LegacyReader {
  adapter: AdapterId;
  /** Return snapshot when legacy layout is detected; undefined otherwise. Read-only. */
  detectAndRead(stateDir: string): LegacyStateSnapshot | undefined;
}
