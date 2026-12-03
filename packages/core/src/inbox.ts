/*
 * Ported from pi-mcp-events (https://github.com/sanity-io/pi-mcp-events)
 * Copyright (c) 2026 Sanity AS
 * SPDX-License-Identifier: MIT
 *
 * Session data shapes. The file-backed Inbox/Checkpoints classes were
 * removed with the step-6 facade (bd-alfv0): delivery runs through the
 * fold on the v1 store, so nothing constructs these anymore.
 */
import type {Observation} from './client.js';

export type InboxItem = {server: string; watch: string; observation: Observation};
export type InboxOptions = {maxItems?: number; maxBytes?: number};
export type CheckpointOptions = {maxEntries?: number; maxBytes?: number};
