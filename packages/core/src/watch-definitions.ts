/*
 * Ported from pi-mcp-events (https://github.com/sanity-io/pi-mcp-events)
 * Copyright (c) 2026 Sanity AS
 * SPDX-License-Identifier: MIT
 */
import {z} from 'zod';
import {deliveryMode} from './protocol.js';

export const watchDefinition = z.strictObject({
  id: z.string().min(1), server: z.string().min(1), name: z.string().min(1),
  arguments: z.record(z.string(), z.json()), mode: deliveryMode,
  replaces: z.string().min(1).optional(),
  configuredId: z.string().min(1).optional(),
  maxEvents: z.number().int().positive().optional(),
  maxAgeMs: z.number().int().nonnegative().optional(),
  ttlMs: z.number().int().positive().nullable().optional(),
  expiresAt: z.number().int().nonnegative().max(8.64e15).optional(),
  phase: z.enum(['active', 'catching-up', 'stopped', 'expired']),
  warning: z.string().optional(),
}).refine(value => value.replaces !== value.id, 'A watch cannot replace itself');
export type WatchDefinition = z.infer<typeof watchDefinition>;
