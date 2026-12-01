# opencode-mcp-events

MCP Events for OpenCode v2: poll, push, and signed webhooks with durable cursors, batched session delivery, watch tools, and a TUI status command.

OpenCode 2.4.2 has native push-only MCP Events through automations. This plugin covers poll-only and webhook-only servers and gives each agent its own dedicated bridge, watch controls, and delivery state.

## TL;DR

**Problem:** MCP servers can expose event streams, but OpenCode's plugin API cannot call `events/*` methods directly. Native support also lacks poll and webhook delivery.

**Solution:** `opencode-mcp-events` opens its own MCP connection, accepts events into durable storage before advancing the cursor, and admits one synthetic OpenCode message per batch. Normal events wait for the session's idle boundary. Urgent watches can steer at the next safe step boundary.

| Feature | Support |
| --- | --- |
| MCP revision | `2026-07-28` |
| Extension | `io.modelcontextprotocol/events` |
| Delivery | Poll, push, signed webhook |
| Resume | Opaque cursor persistence and replay |
| Dedupe | Subscription-scoped `eventId` history |
| Session delivery | `queue` or `steer` through `ctx.session.synthetic` |
| Controls | Model tools, RPC, `/mcp-events` TUI command |
| Payloads | Hint-only by default; full payload is opt-in |
| Secrets | Token files and `0600` webhook identity files |

## Quick start

Use the reference weather server from `pi-mcp-events`:

```sh
git clone https://github.com/sanity-labs/pi-mcp-events.git
cd pi-mcp-events
npm ci
npm run dev:weather
```

In your OpenCode project:

```jsonc title="opencode.jsonc"
{
  "$schema": "https://opencode.ai/config.json",
  "plugins": [
    {
      "package": "/path/to/opencode-mcp-events",
      "options": {
        "servers": {
          "weather": {
            "transport": "http",
            "url": "http://127.0.0.1:3015/mcp"
          }
        },
        "watches": [
          {
            "id": "harbor-alerts",
            "server": "weather",
            "name": "weather.alert",
            "arguments": { "stationId": "harbor" },
            "mode": "push"
          }
        ]
      }
    }
  ]
}
```

Reload OpenCode, then ask:

> What MCP events can I watch?

The model can call `mcp_events_discover`, `mcp_events_start`, `mcp_events_list`, `mcp_events_update`, `mcp_events_stop`, and `mcp_events_restart`.

## Installation

### Local package

Add the absolute directory to `opencode.jsonc` with the `plugins` object form shown above. OpenCode requires configured local plugin paths to be directories.

### Global install

Add the same object to `~/.config/opencode/opencode.json(c)` to load the server, TUI, and RPC parts in every project:

```jsonc
{
  "package": "/absolute/path/to/opencode-mcp-events",
  "options": {
    "servers": {},
    "watches": []
  }
}
```

### npm

Once published:

```sh
opencode plugin add opencode-mcp-events
```

### From source

```sh
git clone /path/to/opencode-mcp-events
cd opencode-mcp-events
npm ci
npm run validate
```

The build writes `dist/`. OpenCode loads the package entrypoints from `package.json`.

## Configuration

### HTTP server with a token file

```jsonc
{
  "servers": {
    "events": {
      "transport": "http",
      "url": "https://events.example.com/mcp",
      "tokenFile": "/secure/path/events-token"
    }
  }
}
```

The token file is read for every request, so token rotation does not require a plugin reload. Do not put plaintext tokens in `opencode.jsonc`.

Static headers support environment references:

```jsonc
{
  "servers": {
    "events": {
      "transport": "http",
      "url": "https://events.example.com/mcp",
      "headers": {
        "Authorization": {
          "env": "EVENTS_TOKEN",
          "prefix": "Bearer "
        }
      }
    }
  }
}
```

### stdio server

```jsonc
{
  "servers": {
    "local": {
      "transport": "stdio",
      "command": "node",
      "args": ["server.js"],
      "cwd": ".",
      "env": {
        "LOG_LEVEL": "info"
      }
    }
  }
}
```

<!-- watch configuration and session-binding behavior from src/config.ts, src/manager.ts, and src/session.ts -->

### Watch options

```jsonc
{
  "watches": [
    {
      "id": "incidents",
      "server": "events",
      "name": "incident.created",
      "arguments": { "severity": "P1" },
      "mode": "poll",
      "sessionDelivery": "queue",
      "payload": "hint",
      "maxEvents": 50,
      "maxAgeMs": 300000
    }
  ]
}
```

- `mode` may be `poll`, `push`, or `webhook`. If omitted, the plugin chooses push, then poll, then webhook when a receiver is configured.
- `sessionDelivery` defaults to `queue`. Use `steer` only when the event should shape active work at the next safe boundary.
- `payload` defaults to `hint`. Full payloads enter the session transcript and go to the model provider.
- `ttlMs` applies to webhook subscriptions. `null` requests no expiry.
- A configured watch binds to the first busy or most recently updated root session in the project. The binding is saved. A watch started through `mcp_events_start` binds to the calling session.
- If a bound session is deleted or archived, the next pending batch selects another root session in the same project. A session moved to another project is not used.
- A configured watch keeps its saved definition across reloads. Changing a configured field while the saved definition differs stops startup with a diagnostic. Restore the old configuration or remove the saved watch state before applying the new one. Removing a configured watch stops it.
- A duplicate `mcp_events_start` cannot bind the same subscription to another session. An unbound configured watch binds to the first calling session.
- On upgrade, stored watches without an origin marker keep generated `watch_…` IDs conversational. Other IDs count as configured watches.

### Webhook receiver

```jsonc
{
  "webhook": {
    "publicUrl": "https://callback.example.com/hooks",
    "host": "127.0.0.1",
    "port": 18081
  },
  "watches": [
    {
      "id": "incidents",
      "server": "events",
      "name": "incident.created",
      "arguments": { "severity": "P1" },
      "mode": "webhook"
    }
  ]
}
```

Forward the public URL and its subpaths to `host:port`. The receiver verifies Standard Webhooks signatures over the raw body, rejects stale timestamps, and acknowledges only after durable acceptance.

For direct TLS, provide both `keyFile` and `certFile`. A receiver without TLS must bind to loopback behind an HTTPS proxy.

### Client limits

```jsonc
{
  "client": {
    "pollFloorMs": 1000,
    "heartbeatMs": 30000,
    "maxRetries": 10,
    "maxSubscriptions": 32,
    "maxPollBytes": 262144,
    "maxResponseBytes": 1048576,
    "maxTrackedEventIds": 4096
  },
  "batchMs": 100,
  "maxPendingItems": 100,
  "maxPendingBytes": 262144,
  "maxSeenEventIds": 4096
}
```

## Commands and tools

### TUI

```text
/mcp-events status
/mcp-events stop <watch-id>
/mcp-events restart <watch-id>
/mcp-events start
```

`status` shows watch state, cursor, pending count, and diagnostics. `start` explains how to create a watch through the model or config.

### Model tools

| Tool | Purpose |
| --- | --- |
| `mcp_events_discover` | List event types, schemas, and delivery modes |
| `mcp_events_start` | Start a watch for the current session |
| `mcp_events_list` | List watches, cursors, pending batches, and diagnostics |
| `mcp_events_update` | Change delivery, payload, or poll settings |
| `mcp_events_stop` | Stop live delivery; accepted events stay queued |
| `mcp_events_restart` | Resume a stopped or failed watch from its cursor |

## Design

```text
MCP Events server
  ├─ events/poll
  ├─ events/stream
  └─ signed webhook POST
          │
          ▼
WatchManager ── WatchStore ── OpenCode plugin storage
          │                     cursor + pending + seen IDs
          ▼
Session delivery
  ├─ queue: wait for the current turn's idle boundary
  └─ steer: next safe step boundary
          │
          ▼
ctx.session.synthetic({ id: stableHash, resume: true })
```

The delivery order is:

1. Validate the event against the advertised schema.
2. Persist the event and its ID.
3. Persist the new cursor.
4. Admit a synthetic OpenCode message with a deterministic ID.
5. Remove the delivered batch from durable pending state.

A crash after step 4 but before step 5 retries the same message ID. OpenCode keeps the first admission, so the batch does not create a duplicate turn.

Status-only observations never wake the model. Gap observations use fixed warning text. Event payloads are untrusted data, not instructions.

## Native OpenCode Events

OpenCode 2.4.2 ships native push-only MCP Events. Its public control path is event automations, not a generic plugin subscription API.

Use this plugin when you need:

- poll-only or webhook-only event types;
- dedicated watch tools and status;
- host-side durable outbox control;
- the same per-agent plugin shape used by the Pi and Claude bridges.

Do not configure the same subscription through both native automations and this plugin unless you want duplicate wakes.

## Security

- Tokens stay in files or environment-backed headers.
- Webhook secrets stay in `0600` files under the OpenCode config directory, not plugin storage or session metadata.
- Event schemas reject async schemas, external `$ref`s, excessive depth, and excessive node counts.
- HTTP responses, poll pages, webhook bodies, and pending state have size limits.
- Payloads are hint-only by default and labeled as untrusted when sent in full.
- Follow-up tool calls still use normal OpenCode permissions.
- The plugin does not authorize actions just because an event arrived.

## Limitations

- Targets OpenCode v2.4.2 APIs.
- One active plugin writer may own a watch state key. Plugin storage has no compare-and-swap API.
- OAuth MCP servers need a token file or header integration; the plugin does not run an OAuth browser flow.
- Time-bound watches and bounded expiry catch-up are not implemented yet.
- Toron's current `events/poll` and `events/stream` server flow still uses the older `subscriptionId` shape. A strict client needs toron to accept final SEP-3415 name-and-arguments requests.
- Native OpenCode automations remain the smaller option for push-only servers that conform to the final specification.

## Troubleshooting

### The plugin does not appear

Use an absolute package directory or npm package name in `plugins`. A configured local path must be a directory. Run:

```sh
opencode debug config
opencode plugin list --standalone
```

### The server does not advertise Events

The server must support MCP revision `2026-07-28` and advertise `capabilities.extensions["io.modelcontextprotocol/events"]`. The plugin sends no `events/*` request without that capability.

### Events stay pending

Check `/mcp-events status`. A configured watch needs a root session in the same project. A watch started by a tool stays bound to that session even if another session later becomes active.

### Webhook verification fails

Check that `publicUrl` is HTTPS, the proxy preserves subpaths and request bodies, and the callback response echoes the challenge. Use direct TLS only with both key and cert files.

### Duplicate wakes

Check whether the same subscription also runs through a native OpenCode automation, the doorbell, or another agent bridge. Disable the extra path or share its dedupe state.

<!-- validation commands from package.json and covered behavior from test/ -->

## Verification

```sh
npm run validate
npm audit --omit=dev
```

The webhook integration test requires `openssl` on `PATH`.

The test suite covers protocol negotiation, poll, push, signed webhooks, cursor recovery, immutable in-flight batches, duplicate suppression, cross-session binding, dead-session recovery, configuration drift, corrupt-state fail-closed behavior, schema hardening, retry classification, abort behavior, webhook ordering, shared connection startup, OpenCode session injection, shutdown races, and plugin cleanup.

A live OpenCode 2.4.2 run loaded the local package and passed event admission, stop, restart, reload, server restart, and duplicate-suppression checks. A local provider stub also completed `mcp_events_list` and returned the `mcp-events/status` RPC response.

## FAQ

**Does this replace native OpenCode MCP Events?**  
No. It fills poll and webhook gaps and adds dedicated watch controls.

**Why not call `ctx.mcp`?**  
The v2 plugin API can list and transform MCP server config, but it cannot call arbitrary JSON-RPC methods such as `events/poll`.

**Does an event interrupt active work?**  
Not by default. `queue` waits for the idle boundary. `steer` waits for the next safe step boundary. Neither aborts the current model call or tool.

**What happens after a crash?**  
Cursors and pending events live in OpenCode plugin storage. Webhook identities live in private files. Retries use stable message IDs.

**Can event payloads prompt-inject the model?**  
Yes. Payloads are untrusted model input. Hint mode avoids sending them; full mode labels and bounds them but cannot remove model-level risk.

## About Contributions

> *About Contributions:* Please don't take this the wrong way, but I do not accept outside contributions for any of my projects. I simply don't have the mental bandwidth to review anything, and it's my name on the thing, so I'm responsible for any problems it causes; thus, the risk-reward is highly asymmetric from my perspective. I'd also have to worry about other "stakeholders," which seems unwise for tools I mostly make for myself for free. Feel free to submit issues, and even PRs if you want to illustrate a proposed fix, but know I won't merge them directly. Instead, I'll have Claude or Codex review submissions via `gh` and independently decide whether and how to address them. Bug reports in particular are welcome. Sorry if this offends, but I want to avoid wasted time and hurt feelings. I understand this isn't in sync with the prevailing open-source ethos that seeks community contributions, but it's the only way I can move at this velocity and keep my sanity.

## License

MIT. The MCP Events core is adapted from `@sanity-labs/pi-mcp-events` by Sanity AS. See `LICENSE` and `NOTICE`.
