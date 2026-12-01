import type { Plugin } from "@opencode/plugin/tui"
import { McpEvents, type McpEventsClient, type WatchSummaryValue } from "./rpc.js"

function statusText(watches: readonly WatchSummaryValue[], warnings: readonly string[]): string {
  const lines = watches.map((watch) =>
    `${watch.id}: ${watch.status} — ${watch.server} / ${watch.name} (${watch.mode}); ${watch.pending} pending${watch.diagnostic ? `; ${watch.diagnostic}` : ""}`,
  )
  return [`MCP Events: ${watches.length} watch(es)`, ...lines, ...warnings].join("\n")
}

const plugin: Plugin.Definition = {
  id: "mcp-events.tui",
  setup(ctx) {
    const rpc = ctx.client.rpc(McpEvents) as unknown as McpEventsClient
    const unsubscribe = rpc.events.on("changed", (event) => {
      const watch = event.data as WatchSummaryValue
      ctx.ui.toast.show({
        title: "MCP Events",
        message: `${watch.id}: ${watch.status}`,
        variant: watch.status === "failed" ? "error" : watch.status === "retrying" ? "warning" : "info",
        duration: 3000,
      })
    })

    ctx.keymap.layer(() => ({
      mode: "global",
      priority: 10,
      commands: [
        {
          id: "mcp-events.status",
          title: "Show MCP event watches",
          group: "MCP Events",
          palette: true,
          slash: { name: "mcp-events", aliases: ["status", "list"], arguments: true },
          run: async (input?: string) => {
            try {
              const [action = "status", ...rest] = (input ?? "").trim().split(/\s+/)
              const id = rest.join(" ").trim()
              if (action === "stop" || action === "restart") {
                if (!id) throw new Error(`Usage: /mcp-events ${action} <watch-id>`)
                const watch = (action === "stop" ? await rpc.stop({ id }) : await rpc.restart({ id })) as WatchSummaryValue
                ctx.ui.toast.show({ title: "MCP Events", message: `${watch.id}: ${watch.status}`, variant: "success" })
                return
              }
              if (action === "start") {
                await ctx.ui.dialog.alert?.({
                  title: "Start an MCP event watch",
                  message: "Ask the model to call mcp_events_start, or add a default watch in opencode.jsonc.",
                })
                return
              }
              const status = await rpc.status({}) as { watches: WatchSummaryValue[]; warnings: string[] }
              await ctx.ui.dialog.alert?.({ title: "MCP Events", message: statusText(status.watches, status.warnings) })
            } catch (error) {
              ctx.ui.toast.show({
                title: "MCP Events",
                message: error instanceof Error ? error.message : "MCP Events request failed",
                variant: "error",
              })
            }
          },
        },
      ],
    }))

    return unsubscribe
  },
}

export default plugin
