import { existsSync, readFileSync } from "node:fs"
import { join } from "node:path"
import { z } from "zod"
import { canonical } from "@mcp-events/core"

const jsonObject = z.record(z.string(), z.json())
const environmentValue = z.union([
  z.string(),
  z.strictObject({ env: z.string().min(1), prefix: z.string().optional() }),
])
const environmentValues = z.record(z.string().min(1), environmentValue)
const deliveryMode = z.enum(["poll", "push", "webhook"])
const payloadMode = z.enum(["hint", "full"])

const httpServer = z.strictObject({
  transport: z.literal("http"),
  url: z.url({ protocol: /^https?$/ }).refine((value) => {
    if (!URL.canParse(value)) return false
    const url = new URL(value)
    return !url.username && !url.password && !url.hash
  }, "HTTP server URL must not contain credentials or a fragment"),
  headers: environmentValues.optional(),
  tokenFile: z.string().min(1).optional(),
})

const stdioServer = z.strictObject({
  transport: z.literal("stdio"),
  command: z.string().min(1),
  args: z.array(z.string()).optional(),
  cwd: z.string().min(1).optional(),
  env: environmentValues.optional(),
})

const server = z.discriminatedUnion("transport", [httpServer, stdioServer])

const watch = z.strictObject({
  id: z.string().min(1).max(128),
  server: z.string().min(1),
  name: z.string().min(1),
  arguments: jsonObject.default({}),
  mode: deliveryMode.optional(),
  sessionID: z.string().min(1).optional(),
  sessionDelivery: z.enum(["queue", "steer"]).default("queue"),
  payload: payloadMode.optional(),
  ttlMs: z.number().int().positive().nullable().optional(),
  maxAgeMs: z.number().int().nonnegative().optional(),
  maxEvents: z.number().int().positive().default(50),
})

const client = z.strictObject({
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
})

const webhook = z.strictObject({
  publicUrl: z.url(),
  host: z.string().min(1).default("127.0.0.1"),
  port: z.number().int().min(0).max(65535),
  keyFile: z.string().min(1).optional(),
  certFile: z.string().min(1).optional(),
  maxBodyBytes: z.number().int().positive().default(256 * 1024),
  maxPendingDeliveries: z.number().int().positive().default(16),
  maxRegistrations: z.number().int().positive().default(32),
  maxTrackedDeliveries: z.number().int().positive().default(4096),
  deduplicationTtlMs: z.number().int().positive().default(15 * 60_000),
  requestTimeoutMs: z.number().int().positive().max(2 ** 31 - 1).default(10_000),
})

const options = z.strictObject({
  servers: z.record(z.string().min(1), server),
  watches: z.array(watch).default([]),
  client: client.prefault({}),
  webhook: webhook.optional(),
  stateDir: z.string().min(1).optional(),
  payload: payloadMode.default("hint"),
  deliveryTimeoutMs: z.number().int().positive().max(2 ** 31 - 1).default(30_000),
  maxDeliveryRetries: z.number().int().nonnegative().default(10),
  batchMs: z.number().int().nonnegative().max(30_000).default(100),
  maxPendingItems: z.number().int().positive().default(100),
  maxPendingBytes: z.number().int().positive().default(256 * 1024),
  maxSeenEventIds: z.number().int().positive().default(4096),
})

export type Options = z.output<typeof options>
export type ServerConfig = z.output<typeof server>
export type WatchConfig = z.output<typeof watch>
export type ClientConfig = z.output<typeof client>
export type WebhookConfig = z.output<typeof webhook>
export type DeliveryMode = z.infer<typeof deliveryMode>
export type PayloadMode = z.infer<typeof payloadMode>

export class OptionsError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = "OptionsError"
  }
}

export function parseOptions(input: unknown): Options {
  const parsed = options.safeParse(input)
  if (!parsed.success) {
    throw new OptionsError(`Invalid OpenCode MCP Events options: ${parsed.error.message}`)
  }
  const value = parsed.data
  const ids = new Set<string>()
  const subscriptions = new Set<string>()
  const perServer = new Map<string, number>()

  for (const item of value.watches) {
    if (ids.has(item.id)) throw new OptionsError(`Duplicate watch ID: ${item.id}`)
    if (!Object.hasOwn(value.servers, item.server)) {
      throw new OptionsError(`Watch "${item.id}" refers to unknown server "${item.server}"`)
    }
    const key = canonical([item.server, item.name, item.arguments, item.mode ?? "auto"])
    if (subscriptions.has(key)) throw new OptionsError(`Duplicate configured subscription: ${item.id}`)
    if (item.mode === "webhook" && !value.webhook) {
      throw new OptionsError(`Watch "${item.id}" requires webhook receiver options`)
    }
    const count = (perServer.get(item.server) ?? 0) + 1
    if (count > value.client.maxSubscriptions) {
      throw new OptionsError(`Server "${item.server}" exceeds maxSubscriptions`)
    }
    ids.add(item.id)
    subscriptions.add(key)
    perServer.set(item.server, count)
  }

  if (value.webhook) {
    const url = new URL(value.webhook.publicUrl)
    if (url.protocol !== "https:" || url.username || url.password || url.search || url.hash) {
      throw new OptionsError("webhook.publicUrl must use HTTPS without credentials, query, or fragment")
    }
    if (Boolean(value.webhook.keyFile) !== Boolean(value.webhook.certFile)) {
      throw new OptionsError("Webhook TLS requires both keyFile and certFile")
    }
    if (!value.webhook.keyFile && !["127.0.0.1", "::1"].includes(value.webhook.host)) {
      throw new OptionsError("A webhook receiver without TLS must bind to loopback behind an HTTPS proxy")
    }
  }

  return value
}

/// Where the plugin options come from. Inline options win when present (they
/// carry a config); otherwise the JSON file named by MCP_EVENTS_CONFIG is
/// used exactly as inline options; otherwise there is no config and the
/// plugin stays quiet.
export function optionsSource(input: unknown): "inline" | "env" | "none" {
  if (typeof input === "object" && input !== null && "watches" in input) return "inline"
  if (process.env.MCP_EVENTS_CONFIG?.trim()) return "env"
  return "none"
}

export function readEnvOptions(): unknown {
  const path = process.env.MCP_EVENTS_CONFIG?.trim() ?? ""
  try {
    return JSON.parse(readFileSync(path, "utf8"))
  } catch (error) {
    throw new OptionsError(`Invalid MCP Events config in MCP_EVENTS_CONFIG=${path}`, { cause: error })
  }
}

/// True when the store dir already holds watches from an earlier configured
/// session. A setup with no current config must still serve those (reload
/// survival); quiet applies only when there is nothing stored to do. Read-only:
/// a missing or unreadable file means no stored work.
export function hasStoredWatches(storeDir: string): boolean {
  try {
    if (!existsSync(storeDir)) return false
    const parsed: unknown = JSON.parse(readFileSync(join(storeDir, "watches.json"), "utf8"))
    return (
      typeof parsed === "object" &&
      parsed !== null &&
      Array.isArray((parsed as { watches?: unknown }).watches) &&
      (parsed as { watches: unknown[] }).watches.length > 0
    )
  } catch {
    return false
  }
}
