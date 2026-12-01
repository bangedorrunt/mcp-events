import type { Plugin } from "@opencode/plugin"
import { failureDiagnostic } from "./diagnostics.js"
import type { WatchManager } from "./manager.js"
import type { JsonValue } from "./state.js"

const object = {
  type: "object",
  additionalProperties: false,
} as const

function content(value: unknown) {
  return { content: JSON.stringify(value, null, 2) }
}

function failed(error: unknown): never {
  throw new Error(failureDiagnostic(error))
}

export async function registerTools(ctx: Plugin.Context, manager: WatchManager) {
  return ctx.tool.transform((editor) => {
    editor.add({
      name: "mcp_events_discover",
      description: "List MCP event types and delivery modes offered by a configured server.",
      input: {
        ...object,
        properties: { server: { type: "string", description: "Configured server name. Omit to inspect all servers." } },
      },
      options: { codemode: false },
      execute: async (input, context) => {
        try {
          return content(await manager.discover((input as { server?: string }).server, context.signal))
        } catch (error) {
          return failed(error)
        }
      },
    })

    editor.add({
      name: "mcp_events_start",
      description: "Start an MCP event watch for this OpenCode session. Events queue without interrupting active work.",
      input: {
        ...object,
        properties: {
          server: { type: "string", description: "Configured server name." },
          name: { type: "string", description: "Event name from mcp_events_discover." },
          arguments: { type: "object", additionalProperties: true, description: "Subscription arguments matching inputSchema." },
          mode: { type: "string", enum: ["poll", "push", "webhook"], description: "Delivery mode. Omit to choose the first supported mode." },
          sessionDelivery: { type: "string", enum: ["queue", "steer"], description: "OpenCode delivery mode. Defaults to queue." },
          payload: { type: "string", enum: ["hint", "full"], description: "Payload detail. Defaults to hint." },
          ttlMs: { anyOf: [{ type: "integer", minimum: 1 }, { type: "null" }], description: "Webhook TTL suggestion." },
          maxAgeMs: { type: "integer", minimum: 0, description: "Maximum replay age." },
          maxEvents: { type: "integer", minimum: 1, description: "Maximum events per poll page." },
        },
        required: ["server", "name"],
      },
      options: { codemode: false },
      execute: async (input, context) => {
        try {
          const value = input as {
            server: string
            name: string
            arguments?: Record<string, JsonValue>
            mode?: "poll" | "push" | "webhook"
            sessionDelivery?: "queue" | "steer"
            payload?: "hint" | "full"
            ttlMs?: number | null
            maxAgeMs?: number
            maxEvents?: number
          }
          return content(await manager.create({
            server: value.server,
            name: value.name,
            arguments: value.arguments ?? {},
            sessionID: context.sessionID,
            ...(value.mode === undefined ? {} : { mode: value.mode }),
            ...(value.sessionDelivery === undefined ? {} : { sessionDelivery: value.sessionDelivery }),
            ...(value.payload === undefined ? {} : { payload: value.payload }),
            ...(value.ttlMs === undefined ? {} : { ttlMs: value.ttlMs }),
            ...(value.maxAgeMs === undefined ? {} : { maxAgeMs: value.maxAgeMs }),
            ...(value.maxEvents === undefined ? {} : { maxEvents: value.maxEvents }),
          }, context.signal))
        } catch (error) {
          return failed(error)
        }
      },
    })

    editor.add({
      name: "mcp_events_list",
      description: "List MCP event watches, cursors, pending batches, and diagnostics.",
      input: object,
      options: { codemode: false },
      execute: async () => content({ watches: manager.list(), warnings: manager.warnings }),
    })

    editor.add({
      name: "mcp_events_update",
      description: "Change an MCP event watch's OpenCode delivery or payload settings.",
      input: {
        ...object,
        properties: {
          id: { type: "string", description: "Watch ID from mcp_events_list." },
          sessionDelivery: { type: "string", enum: ["queue", "steer"] },
          payload: { type: "string", enum: ["hint", "full"] },
          maxEvents: { type: "integer", minimum: 1 },
          maxAgeMs: { type: "integer", minimum: 0 },
          ttlMs: { anyOf: [{ type: "integer", minimum: 1 }, { type: "null" }] },
        },
        required: ["id"],
      },
      options: { codemode: false },
      execute: async (input, context) => {
        try {
          const value = input as {
            id: string
            sessionDelivery?: "queue" | "steer"
            payload?: "hint" | "full"
            maxEvents?: number
            maxAgeMs?: number
            ttlMs?: number | null
          }
          return content(await manager.update(value.id, {
            ...(value.sessionDelivery === undefined ? {} : { sessionDelivery: value.sessionDelivery }),
            ...(value.payload === undefined ? {} : { payload: value.payload }),
            ...(value.maxEvents === undefined ? {} : { maxEvents: value.maxEvents }),
            ...(value.maxAgeMs === undefined ? {} : { maxAgeMs: value.maxAgeMs }),
            ...(value.ttlMs === undefined ? {} : { ttlMs: value.ttlMs }),
          }, context.signal))
        } catch (error) {
          return failed(error)
        }
      },
    })

    editor.add({
      name: "mcp_events_stop",
      description: "Stop an MCP event watch. Events already accepted stay queued for delivery.",
      input: { ...object, properties: { id: { type: "string" } }, required: ["id"] },
      options: { codemode: false },
      execute: async (input, context) => {
        try {
          return content(await manager.stop((input as { id: string }).id, true, context.signal))
        } catch (error) {
          return failed(error)
        }
      },
    })

    editor.add({
      name: "mcp_events_restart",
      description: "Restart a stopped or failed MCP event watch from its saved cursor.",
      input: { ...object, properties: { id: { type: "string" } }, required: ["id"] },
      options: { codemode: false },
      execute: async (input, context) => {
        try {
          return content(await manager.restart((input as { id: string }).id, context.signal))
        } catch (error) {
          return failed(error)
        }
      },
    })
  })
}
