declare const __MCP_EVENTS_VERSION__: string | undefined;
import { readFileSync } from "node:fs"
import type { Plugin } from "@opencode/plugin"
import { parseOptions, optionsSource, readEnvOptions, hasStoredWatches } from "./config.js"
import { writeLoadMarker } from "./load-marker.js"
import { failureDiagnostic } from "./diagnostics.js"
import { defaultStateDir, WatchManager } from "./manager.js"
import { McpEvents, registerRpc, type McpEventsClient } from "./rpc.js"
import { configureSeatIdentity, inboxDeliveryWatch, type SessionGateway } from "./session.js"
import { setLoadMarker } from "./state.js"
import { registerTools } from "./tools.js"

const plugin: Plugin.Plugin = {
  id: "mcp-events",
  async setup(ctx) {
    const source = optionsSource(ctx.options)
    if (source === "none") {
      const inlineStateDir =
        typeof ctx.options === "object" &&
        ctx.options !== null &&
        "stateDir" in ctx.options &&
        typeof (ctx.options as { stateDir?: unknown }).stateDir === "string"
          ? (ctx.options as { stateDir: string }).stateDir
          : undefined
      if (!hasStoredWatches(defaultStateDir(ctx.location.directory, inlineStateDir))) {
        return async () => {}
      }
    }
    const rawOptions = source === "env" ? readEnvOptions() : ctx.options
    const configMissing =
      typeof rawOptions !== "object" || rawOptions === null || !("watches" in rawOptions)
    const options = parseOptions(rawOptions)
    let rev = "unknown"
    try {
      rev = readFileSync(new URL("./REVISION", import.meta.url), "utf8").trim() || "unknown"
    } catch {
      rev = "unknown"
    }
    const version =
      typeof __MCP_EVENTS_VERSION__ !== "undefined" && __MCP_EVENTS_VERSION__
        ? __MCP_EVENTS_VERSION__
        : "0.0.0-dev"
    const marker = { package: "opencode-mcp-events", version, rev }
    setLoadMarker(marker)
    writeLoadMarker(defaultStateDir(ctx.location.directory, options.stateDir), marker)
    console.log(`[mcp-events] loaded ${marker.package}@${marker.version} (${rev})`)
    configureSeatIdentity({
      sessionID: process.env.FLYWHEEL_SESSION_ID,
      pin: process.env.FLYWHEEL_MCP_PIN,
    })
    const runtime: {
      registration?: Awaited<ReturnType<typeof registerRpc>>
      tools?: Awaited<ReturnType<typeof registerTools>>
    } = {}
    const session: SessionGateway = {
      list: ctx.session.list.bind(ctx.session),
      get: ctx.session.get.bind(ctx.session),
      synthetic: ctx.session.synthetic.bind(ctx.session),
      waitDelivered: (input) => inboxDeliveryWatch(ctx.event, input.sessionID, input.signal),
    }
    const manager = new WatchManager(
      options,
      ctx.location.directory,
      { storage: ctx.storage, session },
      (watch) => runtime.registration?.events.emit("changed", watch),
      configMissing,
    )

    try {
      runtime.registration = await registerRpc(ctx, manager)
      await (ctx.rpc(McpEvents) as unknown as McpEventsClient).status({})
      runtime.tools = await registerTools(ctx, manager)
      void manager.start().catch((error) => {
        console.error(`[mcp-events] watch startup failed: ${failureDiagnostic(error)}`)
      })
    } catch (error) {
      await Promise.allSettled([runtime.tools?.dispose(), runtime.registration?.dispose(), manager.close()])
      throw error
    }

    return async () => {
      await Promise.allSettled([runtime.registration?.dispose(), runtime.tools?.dispose(), manager.close()])
    }
  },
}

export default plugin
