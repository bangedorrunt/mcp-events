/*
 * Ported from pi-mcp-events (https://github.com/sanity-io/pi-mcp-events)
 * Copyright (c) 2026 Sanity AS
 * SPDX-License-Identifier: MIT
 */
import {z} from 'zod';
import {webhookIdentitySchema} from './webhook-identities.js';
import {deliveryMode} from './protocol.js';

export const watchOptionsSchema = z.object({
  name: z.string().min(1), arguments: z.record(z.string(), z.unknown()),
  mode: deliveryMode, ttlMs: z.number().int().positive().nullable().optional(), cursor: z.string().nullable().optional(),
  webhookIdentity: webhookIdentitySchema.optional(),
  rotateSecretOnRefresh: z.boolean().optional(),
  onWebhookSecretRotated: z.custom<(identity: {routeId: string; secret: string}) => Promise<void> | void>().optional(),
  maxAgeMs: z.number().int().nonnegative().optional(), maxEvents: z.number().int().positive().default(50),
});
export const clientSettingsSchema = z.object({
  webhookRefreshMs: z.number().int().positive().default(5 * 60_000),
  webhookUnsubscribeTimeoutMs: z.number().int().positive().max(2 ** 31 - 1).default(5000),
  catalogAckTimeoutMs: z.number().int().positive().default(30_000),
  heartbeatMs: z.number().int().positive().max(Number.MAX_SAFE_INTEGER / 3).default(30_000),
  pollFloorMs: z.number().int().positive().default(1000),
  retryMs: z.number().int().positive().max(30_000).default(1000),
  maxRetries: z.number().int().nonnegative().default(10),
  maxSubscriptions: z.number().int().positive().default(32),
  maxCatalogEntries: z.number().int().positive().default(1000),
  maxCatalogPages: z.number().int().positive().default(100),
  maxPollBytes: z.number().int().positive().default(256 * 1024),
  maxResponseBytes: z.number().int().positive().default(1024 * 1024),
  maxTrackedEventIds: z.number().int().positive().default(4096),
  /** Jitter source for the push reconnect pause (core review C12). Defaults
   * to Math.random; inject a stub in tests for deterministic timing. */
  randomSource: z.custom<() => number>(value => typeof value === 'function').optional(),
  // Bounded restart replay (SEP-3415 gives maxAgeMs for exactly this): a watch
  // resumed with a saved cursor replays from the cursor but no older than now
  // minus resumeMaxAgeMs, and the server flags skipped backlog as truncated
  // (which the client reports as one gap observation). Without a bound, a seat
  // offline for a day replays an unbounded backlog until a byte/item cap
  // throws mid-replay. 24 h covers any routine interruption (restarts,
  // overnight) while keeping resume a catch-up, not a dump; pass maxAgeMs on
  // the watch for a wider or narrower window.
  resumeMaxAgeMs: z.number().int().nonnegative().default(24 * 60 * 60_000),
  /** Whether this adapter can put an event in front of its session unasked.
   * One that can only be read on request (Claude without the channel
   * route) opens push streams with `push: false`, so a server that wakes
   * seats itself (toron) types its note instead of waiting on this one. */
  push: z.boolean().default(true),
});
