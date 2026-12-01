# Temporary core bridge (bd-events-plugins-uniform-05zl7)

Pi adapter currently contains vendored core modules alongside host glue for buildability while @mcp-events/core stubs land.
**Delete/replace vendored core modules once @mcp-events/core exports the replacing APIs.**

Host glue (keep): extension.ts, pi-contract.ts, message-renderer.ts, conversation.ts, index.ts, state-store.ts
Vendored core (replace): client.ts, wire.ts, stream.ts, retry.ts, request-error.ts, protocol.ts, catalog.ts, argument-headers.ts, validation.ts, options.ts, errors.ts, config.ts, webhook.ts, webhook-subscription.ts, webhook-identities.ts, session-state.ts, state-file.ts, inbox.ts, checkpoints.ts, watch-definitions.ts, load-marker.ts, delivery-log.ts, diagnostics.ts, http-limits.ts

Replace with @mcp-events/core: client/protocol/webhook/config/marker/delivery-log/diagnostics and StateStore v1 (openStateStore/storeBeforeAck/seen/cursors/lock/migrate).

Owner: SnowySparrow lands core; RedGlacier swaps imports.
