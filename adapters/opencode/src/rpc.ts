import type { Plugin } from "@opencode/plugin"
import type { Rpc } from "@opencode/plugin/rpc"
import { failureDiagnostic } from "./diagnostics.js"
import type { WatchInput, WatchManager, WatchSummary } from "./manager.js"
import type { JsonValue } from "./state.js"

const string = { type: "string" } as const
const deliveryMode = { type: "string", enum: ["poll", "push", "webhook"] } as const
const watchStatus = { type: "string", enum: ["starting", "active", "retrying", "stopped", "failed"] } as const
const invalidError = {
  type: "object",
  properties: { message: { type: "string" } },
  required: ["message"],
  additionalProperties: false,
} as const

const watchSummarySchema = {
  type: "object",
  properties: {
    id: string,
    server: string,
    name: string,
    mode: deliveryMode,
    status: watchStatus,
    cursor: { anyOf: [{ type: "string" }, { type: "null" }] },
    pending: { type: "integer", minimum: 0 },
    sessionID: string,
    diagnostic: string,
  },
  required: ["id", "server", "name", "mode", "status", "cursor", "pending"],
  additionalProperties: false,
} as const

const watchInputSchema = {
  type: "object",
  properties: {
    server: string,
    name: string,
    arguments: { type: "object", additionalProperties: true },
    mode: deliveryMode,
    sessionID: string,
    sessionDelivery: { type: "string", enum: ["queue", "steer"] },
    payload: { type: "string", enum: ["hint", "full"] },
    ttlMs: { anyOf: [{ type: "integer", minimum: 1 }, { type: "null" }] },
    maxAgeMs: { type: "integer", minimum: 0 },
    maxEvents: { type: "integer", minimum: 1 },
  },
  required: ["server", "name"],
  additionalProperties: false,
} as const

const descriptorSchema = {
  type: "object",
  properties: {
    name: string,
    description: string,
    delivery: { type: "array", items: deliveryMode, minItems: 1 },
    inputSchema: { anyOf: [{ type: "boolean" }, { type: "object", additionalProperties: true }] },
    payloadSchema: { anyOf: [{ type: "boolean" }, { type: "object", additionalProperties: true }] },
    _meta: { type: "object", additionalProperties: true },
  },
  required: ["name", "delivery", "inputSchema", "payloadSchema"],
  additionalProperties: false,
} as const

const discoverResultSchema = {
  type: "object",
  properties: {
    server: string,
    events: { type: "array", items: descriptorSchema },
    unavailable: { type: "array", items: string },
    error: string,
  },
  required: ["server"],
  additionalProperties: false,
} as const

function defineRpc<const Definition extends Rpc.Definition>(definition: Definition): Definition {
  for (const method of Object.values(definition.methods)) {
    for (const name of Object.keys(method.errors ?? {})) {
      if (name.startsWith("rpc.")) throw new Error(`RPC error names starting with "rpc." are reserved: ${name}`)
    }
  }
  return definition
}

const definition = defineRpc({
  id: "mcp-events",
  methods: {
    status: {
      input: { type: "object", additionalProperties: false },
      output: {
        type: "object",
        properties: {
          watches: { type: "array", items: watchSummarySchema },
          warnings: { type: "array", items: string },
        },
        required: ["watches", "warnings"],
        additionalProperties: false,
      },
    },
    start: { input: watchInputSchema, output: watchSummarySchema, errors: { invalid: invalidError } },
    stop: {
      input: {
        type: "object",
        properties: { id: string },
        required: ["id"],
        additionalProperties: false,
      },
      output: watchSummarySchema,
      errors: { invalid: invalidError },
    },
    restart: {
      input: {
        type: "object",
        properties: { id: string },
        required: ["id"],
        additionalProperties: false,
      },
      output: watchSummarySchema,
      errors: { invalid: invalidError },
    },
    update: {
      input: {
        type: "object",
        properties: {
          id: string,
          sessionDelivery: { type: "string", enum: ["queue", "steer"] },
          payload: { type: "string", enum: ["hint", "full"] },
          maxEvents: { type: "integer", minimum: 1 },
          maxAgeMs: { type: "integer", minimum: 0 },
          ttlMs: { anyOf: [{ type: "integer", minimum: 1 }, { type: "null" }] },
        },
        required: ["id"],
        additionalProperties: false,
      },
      output: watchSummarySchema,
      errors: { invalid: invalidError },
    },
    discover: {
      input: {
        type: "object",
        properties: { server: string },
        additionalProperties: false,
      },
      output: { type: "array", items: discoverResultSchema },
    },
  },
  events: {
    changed: { schema: watchSummarySchema },
  },
})

export const McpEvents = definition

import type { EventDescriptor } from "@mcp-events/core"
export type DiscoverResult = { server: string; events?: EventDescriptor[]; unavailable?: string[]; error?: string }

export interface McpEventsClient {
  status(input: Record<string, never>): Promise<{ watches: WatchSummary[]; warnings: string[] }>
  start(input: WatchInput): Promise<WatchSummary>
  stop(input: { id: string }): Promise<WatchSummary>
  restart(input: { id: string }): Promise<WatchSummary>
  update(input: { id: string; sessionDelivery?: "queue" | "steer"; payload?: "hint" | "full"; maxEvents?: number; maxAgeMs?: number; ttlMs?: number | null }): Promise<WatchSummary>
  discover(input?: { server?: string }): Promise<DiscoverResult[]>
  events: {
    on(name: "changed", handler: (event: { data: WatchSummary }) => void): () => void
  }
}

export interface McpEventsRegistration {
  dispose(): Promise<void>
  events: {
    emit(name: "changed", data: WatchSummary): Promise<void>
  }
}

export type WatchSummaryValue = WatchSummary

function watchInput(value: unknown): WatchInput {
  const input = value as {
    server: string
    name: string
    arguments?: Record<string, JsonValue>
    mode?: WatchInput["mode"]
    sessionID?: string
    sessionDelivery?: WatchInput["sessionDelivery"]
    payload?: WatchInput["payload"]
    ttlMs?: number | null
    maxAgeMs?: number
    maxEvents?: number
  }
  return {
    server: input.server,
    name: input.name,
    arguments: input.arguments ?? {},
    ...(input.mode === undefined ? {} : { mode: input.mode }),
    ...(input.sessionID === undefined ? {} : { sessionID: input.sessionID }),
    ...(input.sessionDelivery === undefined ? {} : { sessionDelivery: input.sessionDelivery }),
    ...(input.payload === undefined ? {} : { payload: input.payload }),
    ...(input.ttlMs === undefined ? {} : { ttlMs: input.ttlMs }),
    ...(input.maxAgeMs === undefined ? {} : { maxAgeMs: input.maxAgeMs }),
    ...(input.maxEvents === undefined ? {} : { maxEvents: input.maxEvents }),
  }
}

export async function registerRpc(ctx: Plugin.Context, manager: WatchManager): Promise<McpEventsRegistration> {
  return ctx.rpc.register(definition, {
    status: async () => ({ watches: manager.list(), warnings: manager.warnings }),
    start: async (input, context) => {
      try {
        return await manager.create(watchInput(input), context.signal)
      } catch (error) {
        return context.error("invalid", failureDiagnostic(error), { message: failureDiagnostic(error) })
      }
    },
    stop: async (input, context) => {
      try {
        return await manager.stop((input as { id: string }).id, true, context.signal)
      } catch (error) {
        return context.error("invalid", failureDiagnostic(error), { message: failureDiagnostic(error) })
      }
    },
    restart: async (input, context) => {
      try {
        return await manager.restart((input as { id: string }).id, context.signal)
      } catch (error) {
        return context.error("invalid", failureDiagnostic(error), { message: failureDiagnostic(error) })
      }
    },
    update: async (input, context) => {
      try {
        const value = input as {
          id: string
          sessionDelivery?: "queue" | "steer"
          payload?: "hint" | "full"
          maxEvents?: number
          maxAgeMs?: number
          ttlMs?: number | null
        }
        return await manager.update(value.id, {
          ...(value.sessionDelivery === undefined ? {} : { sessionDelivery: value.sessionDelivery }),
          ...(value.payload === undefined ? {} : { payload: value.payload }),
          ...(value.maxEvents === undefined ? {} : { maxEvents: value.maxEvents }),
          ...(value.maxAgeMs === undefined ? {} : { maxAgeMs: value.maxAgeMs }),
          ...(value.ttlMs === undefined ? {} : { ttlMs: value.ttlMs }),
        }, context.signal)
      } catch (error) {
        return context.error("invalid", failureDiagnostic(error), { message: failureDiagnostic(error) })
      }
    },
    discover: async (input, context) => manager.discover((input as { server?: string } | undefined)?.server, context.signal),
  })
}
