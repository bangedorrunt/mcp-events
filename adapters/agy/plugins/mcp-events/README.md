# MCP Events

Subscribe to [MCP Events](https://modelcontextprotocol.io/extensions/events/overview) ([SEP-3415](https://modelcontextprotocol.io/seps/3415-events-extension), `io.modelcontextprotocol/events`, MCP revision `2026-07-28`) in Antigravity.

This plugin connects to external MCP Events servers over push streams, polling, or signed webhooks, queues incoming events per conversation, and delivers them into active sessions.

## Quick Start

1. Install the plugin:

   ```sh
   agy plugin install ./plugins/mcp-events
   ```

2. Create `.agents/mcp-events.json` in your workspace (or `~/.gemini/config/mcp-events.json` for global use):

   ```json
   {
     "servers": {
       "weather": {
         "transport": "http",
         "url": "http://127.0.0.1:3015/mcp"
       }
     }
   }
   ```

3. Run `/mcp-events discover` or ask the agent what events your server offers.

## Tools

| Tool | Purpose |
| --- | --- |
| `discover_events` | List events, delivery modes, and argument schemas from configured servers. |
| `start_watch` | Start a watch with optional `mode`, `durationMs`, `expiresAt`, and `payload`. |
| `list_watches` | Show watches, status, lifetimes, warnings, pending counts, and persistence state. |
| `update_watch` | Change a watch. Expiry-only edits update in place; other changes keep the old watch active until the new one is ready. |
| `stop_watch` | Stop one watch by `id`, or omit `id` to stop all watches and close upstream connections and the webhook receiver. Already-queued events stay in the inbox. |
| `restart_watch` | Restart a stopped or failed watch from its saved cursor. |
| `read_events` | Read up to 100 queued events immediately without duplicating an in-flight batch. |
| `wait_events` | Run in the background (`background: "always"`) and wake the session when the next batch arrives. |
| `reload_config` | Re-read config from disk and reconnect servers. |

## Commands

- `/mcp-events` or `/mcp-events status` — Show watch status and diagnostics.
- `/mcp-events discover [server]` — Inspect available events and schemas.
- `/mcp-events watch` — Start or update a watch with guided checks.
- `/mcp-events wait` — Arm a background wait task for the next event batch.
- `/mcp-events start <id>` — Restart a stopped or failed watch.
- `/mcp-events stop [id]` — Stop one watch or all watches.
- `/mcp-events reload` — Reload the config file.

## Delivery Modes

The plugin supports three delivery paths backed by one atomic batch queue so batches are not dropped or duplicated:

1. **Background reactive wakeup (`wait_events`)**: Runs as a background MCP task (`timeoutSeconds: -1`, `background: "always"`) and wakes the session as soon as events arrive. Works on Antigravity CLI, App, IDE, and ACP.
2. **Lifecycle hook drain (`hooks.json`)**: `dist/hook.mjs` drains unclaimed batches during `SessionStart`, `PreInvocation`, `PostInvocation`, and `Stop` hooks.
3. **Optional idle push relay (`dist/relay.mjs`)**: Pushes queued batches into idle conversations through `agentapi send-message` without keeping a wait task open. It auto-discovers the active bridge via `~/.gemini/config/mcp-events/runtime.json` when `--data-dir` / `PLUGIN_DATA` are unset. Enable the `mcp-events/relay` sidecar in `~/.gemini/config/config.json` on Antigravity App, or run `dist/relay.mjs` as a CLI daemon.

For CLI status bars, point your `statusLine` command at `node <plugin-root>/dist/statusline.mjs`. It auto-discovers the active bridge through `~/.gemini/config/mcp-events/runtime.json` and reads the status snapshot in under 5 ms.

## Security

- **Prompt-injection boundary**: Event batches wrap payloads in `<mcp-events>` tags, escape `<`, `>`, and `&` in JSON strings, and include an untrusted-data rule in `rules/AGENTS.md`. Set `"payload": "hint"` to deliver event metadata without raw JSON bodies.
- **Secret handling**: Use `{"env": "VAR", "prefix": "Bearer "}` or `tokenFile` instead of inline secrets. Webhook secrets and per-conversation state write atomically with `0700`/`0600` permissions.
- **Protocol checks**: Every event validates against its JSON Schema (Draft-07, 2019-09, or 2020-12) with size, depth, node, `$async`, and external `$ref` limits. Webhooks verify raw-byte Standard Webhooks HMAC-SHA256 signatures before parsing JSON.
