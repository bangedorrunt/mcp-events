# agy-mcp-events

An Antigravity plugin that implements [MCP Events](https://modelcontextprotocol.io/extensions/events/overview) ([SEP-3415](https://modelcontextprotocol.io/seps/3415-events-extension), `io.modelcontextprotocol/events`, MCP revision `2026-07-28`).

Antigravity's built-in MCP client does not subscribe to MCP Events directly. This plugin runs a local MCP bridge that watches external servers over push streams, polling, or signed webhooks and delivers batched events into active sessions.

Adapted from [`pi-mcp-events`](https://github.com/sanity-labs/pi-mcp-events) (MIT) with hardened protocol guards and multi-session webhook port sharing.

## Architecture

```text
Upstream MCP Events Servers (Streamable HTTP · Stdio · Signed Webhooks)
                                  │
                                  ▼
┌────────────────────────────────────────────────────────────────────┐
│  Bundled Node MCP Bridge (`plugins/mcp-events/dist/bridge.mjs`)    │
│  - SEP-3415 client (push, poll, webhook, subscriptions/listen)     │
│  - Per-conversation state keyed by root conversation ID            │
│  - Atomic 0700/0600 inbox, cursors, webhook secrets, watches       │
│  - Local Unix socket IPC + status.json in ${PLUGIN_DATA}           │
└───────────────┬────────────────────────────────┬───────────────────┘
                │                                │
                ▼                                ▼
  MCP Tools (`mcp_config.json`)         Hooks (`hooks.json` -> `dist/hook.mjs`)
  - `wait_events` (`background:always`) - `SessionStart` / `PreInvocation`
  - `discover_events`, `start_watch`,   - `PostInvocation` / `Stop`
    `list_watches`, `update_watch`,     - Drains unclaimed batches mid-turn
    `stop_watch`, `restart_watch`,
    `read_events`, `reload_config`
                │
                ▼
  Optional Extensions
  - Idle Push Relay (`sidecars/relay/sidecar.json` -> `dist/relay.mjs`)
    checks `RUN_STATE_IDLE` and sends via `agentapi send-message`
  - CLI Status Line (`dist/statusline.mjs`) reads `status.json`
```

## Spec Conformance (SEP-3415)

- **Protocol revision**: MCP `2026-07-28` (`io.modelcontextprotocol/events`), fail-closed capability check.
- **Delivery modes**: `events/stream` (push with 3x granted-heartbeat liveness and reconnect), `events/poll` (bounded pages, `pollFloorMs`, stall detection), and `events/subscribe` / `events/unsubscribe` (Standard Webhooks `v1,` HMAC-SHA256 verification, challenge handshake, `503` pre-bind race handling, `410 Gone` tombstones, lease renewal, dual-secret verification, and `WebhookHub` multi-session port sharing).
- **Catalog and headers**: Paginated `events/list`, live `subscriptions/listen` (`eventsListChanged`), Streamable HTTP `Mcp-Name` (with base64 sentinel) and `Mcp-Param-*` (`x-mcp-header`), plus one-shot `HeaderMismatch` (`-32020`) catalog recovery.
- **Validation**: JSON Schema Draft-07, 2019-09, 2020-12, and boolean schemas via Ajv with pre-compile limits (1 MiB, depth 128, 10,000 nodes, no `$async`, local `#` refs only), per-event `catalogIssues` isolation, and one-shot stale-catalog refresh on payload mismatch.
- **Lifecycle**: Time-bound watches (`durationMs` / `expiresAt`) with bounded post-expiry catch-up, atomic `update_watch` replacement, session-scoped configured-watch overrides, and graceful degraded in-memory persistence if disk I/O fails.

## Install

Build the plugin bundles and install the plugin directory:

```sh
npm install
npm run build
agy plugin install ./plugins/mcp-events
```

You can also place `plugins/mcp-events` inside a workspace's `.agents/plugins/mcp-events` folder.

## Configuration

The bridge reads the first existing config file in this order:

1. `MCP_EVENTS_CONFIG` environment variable
2. `<workspace>/.agents/mcp-events.json`
3. `~/.gemini/config/mcp-events.json`

Relative paths (`stateDir`, `cwd`, `tokenFile`, `keyFile`, `certFile`) resolve from the config file's directory. Unknown keys fail validation.

```json
{
  "servers": {
    "weather": {
      "transport": "http",
      "url": "http://127.0.0.1:3015/mcp",
      "headers": {
        "Authorization": { "env": "WEATHER_TOKEN", "prefix": "Bearer " }
      }
    },
    "local": {
      "transport": "stdio",
      "command": "node",
      "args": ["./server.mjs", "--transport", "stdio"],
      "cwd": "."
    }
  },
  "watches": [
    {
      "id": "harbor-alerts",
      "server": "weather",
      "name": "weather.alert",
      "mode": "push",
      "arguments": { "stationId": "harbor" }
    }
  ],
  "webhook": {
    "publicUrl": "https://callback.example.com/hooks",
    "host": "127.0.0.1",
    "port": 18081
  },
  "client": {
    "heartbeatMs": 30000,
    "maxRetries": 10
  },
  "payload": "full"
}
```

See ready-to-use configs in `examples/`:

- `examples/weather.mcp-events.json` — Streamable HTTP push watch
- `examples/stdio.mcp-events.json` — Local stdio poll watch
- `examples/webhook.mcp-events.json` — Signed webhook watch with `tokenFile` bearer auth

### Config Fields

- `servers` (required): Map of named servers using `http` (`url`, optional `headers`, optional `tokenFile` read per request for token rotation) or `stdio` (`command`, `args`, `cwd`, `env`). Header and env entries accept a literal string or `{"env": "VAR", "prefix": "..."}`.
- `watches`: Default watches that start in new conversations. Edits and stops made in chat override them for that conversation only.
- `webhook`: Required for `webhook` mode. `publicUrl` must be `https://` without userinfo, query, or fragment. Bind loopback (`127.0.0.1` / `::1`) behind an HTTPS proxy, or set both `keyFile` and `certFile` for direct TLS. Multiple sessions share one configured port through `WebhookHub` with automatic failover.
- `client`: Optional limits and timers (`heartbeatMs`, `pollFloorMs`, `retryMs`, `maxRetries`, `maxSubscriptions`, `maxCatalogEntries`, `maxCatalogPages`, `maxPollBytes`, `maxResponseBytes`, `maxTrackedEventIds`, `webhookRefreshMs`, `webhookUnsubscribeTimeoutMs`, `catalogAckTimeoutMs`).
- `payload`: `"full"` (default, escaped JSON) or `"hint"` (metadata only). Can be overridden per watch.
- `stateDir`: Optional state directory override. Defaults to `${PLUGIN_DATA}`.

## Tools

| Tool | What it does |
| --- | --- |
| `discover_events` | Connect to one or all configured servers and list events, delivery modes, and schemas. |
| `start_watch` | Start a watch with `server`, `name`, `arguments`, and optional `mode`, `durationMs`, `expiresAt`, or `payload`. |
| `list_watches` | Show persistence status, watches, lifetimes, pending counts, warnings, and diagnostics. |
| `update_watch` | Edit a watch by `id`. Expiry-only edits run in place; other edits start the replacement before stopping the old watch. |
| `stop_watch` | Stop one watch by `id`, or omit `id` to stop all watches and close upstream connections and the webhook receiver. Already-accepted events stay queued for delivery. |
| `restart_watch` | Restart a stopped or failed watch by `id` from its saved cursor. |
| `read_events` | Drain up to 100 pending events now without taking a batch already offered to another delivery path. |
| `wait_events` | Run in the background (`background: "always"`, `timeoutSeconds: -1`) and return when the next event batch arrives. |
| `reload_config` | Re-read config from disk and reconcile server connections and default watches. |

## `/mcp-events` Command

The plugin ships a `mcp-events` skill exposing `/mcp-events`:

- `/mcp-events` or `/mcp-events status` — Show watch status, pending counts, and diagnostics.
- `/mcp-events discover [server]` — Discover events and schemas.
- `/mcp-events watch` — Start or update a watch.
- `/mcp-events wait` — Arm a background wait task for the next batch.
- `/mcp-events start <id>` — Restart a stopped or failed watch.
- `/mcp-events stop [id]` — Stop one watch, or all watches.
- `/mcp-events reload` — Reload configuration.

## Delivery Modes

All delivery paths pull from one per-conversation batch queue (`pending -> claimed -> acked`, max 1,000 queued items / 4 MiB inbox, max 100 items / 256 KiB per batch). Operational status notices never wake the model.

1. **Background reactive wakeup (`wait_events`)**: Default cross-surface wakeup for Antigravity CLI, App, IDE, and ACP. Calling `wait_events` parks a background task that wakes the session immediately when events arrive. While armed, it holds queued follow-up turns; stop the watch or cancel the wait task to release it.
2. **Lifecycle hook drain (`hooks.json`)**: `dist/hook.mjs` talks to the bridge over a `0600` Unix socket in `${PLUGIN_DATA}`. `SessionStart`, `PreInvocation`, `PostInvocation`, and `Stop` drain unclaimed batches into `injectSteps` (with a bounded `Stop` continuation check) and fail open in under 5 seconds if the bridge is down.
3. **Optional idle push relay (`dist/relay.mjs`)**: Wakes idle conversations with `agentapi send-message` only when no `wait_events` call is parked and `ConversationService/GetConversation` reports `RUN_STATE_IDLE`. When `--data-dir`, `PLUGIN_DATA`, and `MCP_EVENTS_DATA_DIR` are unset, it auto-discovers the active bridge through `~/.gemini/config/mcp-events/runtime.json`.
   - **Antigravity App sidecar**: Enable `mcp-events/relay` in `~/.gemini/config/config.json`:
     ```json
     {
       "sidecars": {
         "mcp-events/relay": { "enabled": true }
       }
     }
     ```
   - **Antigravity CLI daemon**: Run `node <plugin-root>/dist/relay.mjs` (or pass `--data-dir <plugin-data>`) as a conversation-scoped daemon when you want idle push wakeups without an open wait task.
4. **Optional CLI status line (`dist/statusline.mjs`)**: Auto-discovers the live bridge via `~/.gemini/config/mcp-events/runtime.json` (or `--data-dir` / `PLUGIN_DATA`), reads `status.json` in a few milliseconds, and prints a compact watch summary for Antigravity CLI's `statusLine` setting.

## Security and Prompt-Injection Defenses

- **Untrusted-data framing**: Batches arrive inside `<mcp-events>` tags with an untrusted-data preamble and always-on instructions in `plugins/mcp-events/rules/AGENTS.md`.
- **Tag-breakout escaping**: JSON payloads escape `<`, `>`, `&`, `\u2028`, and `\u2029` so payload text cannot close `<mcp-events>`.
- **Hint-only mode**: Set `"payload": "hint"` globally or per watch to send event names, IDs, and timestamps without raw JSON payloads.
- **Secret isolation**: State files and webhook secrets write atomically into `0700` directories with `0600` file permissions. Diagnostics map errors to fixed text and never leak URLs, tokens, or response bodies.
- **Schema and transport limits**: Remote JSON Schemas undergo size, depth, node-count, `$async`, and external-`$ref` checks before compilation. HTTP and SSE streams enforce strict byte and frame caps.

## Development and Validation

```sh
npm install
npm run build       # bundles bridge.mjs, hook.mjs, relay.mjs, statusline.mjs into plugins/mcp-events/dist/
npm run typecheck   # tsc --noEmit
npm test            # vitest run
npm run validate    # typecheck -> build -> test -> agy plugin validate --strict
```

To validate the plugin directory directly:

```sh
agy plugin validate --strict --json ./plugins/mcp-events
```

## License

MIT. Includes code adapted from `@sanity-labs/pi-mcp-events` (MIT); see `LICENSE` and `NOTICE`.
