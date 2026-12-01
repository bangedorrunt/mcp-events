# Temporary core bridge (bd-events-plugins-uniform-05zl7)

Vendored from pi-mcp-events/claude-mcp-events for buildability while @mcp-events/core stubs land.
**Delete this entire directory once @mcp-events/core exports the replacing APIs.**

| Local module | Replace with @mcp-events/core export |
|---|---|
| client.ts, wire.ts, stream.ts, retry.ts, request-error.ts | client/protocol transport (EventsClient, EventsWire, createTransport/createReceiver) |
| protocol.ts, catalog.ts, argument-headers.ts, validation.ts, options.ts, errors.ts | protocol + errors + options types |
| config.ts | config parse/read helpers |
| webhook.ts, webhook-subscription.ts, webhook-identities.ts | webhook receiver/subscription/identities |
| session-state.ts, state-file.ts, inbox.ts, checkpoints.ts, watch-definitions.ts | StateStore v1 (openStateStore/storeBeforeAck/seen/cursors/lock/migrate) |
| load-marker.ts | marker write/read helper |
| delivery-log.ts | delivery log helper |
| diagnostics.ts, http-limits.ts | diagnostics/http-limits helpers |

Owner: SnowySparrow lands core; RedGlacier swaps imports.
