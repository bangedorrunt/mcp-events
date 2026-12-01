# @mcp-events/core

Core state and transport primitives for MCP Events adapters.

## StateStore contract (adapters)

Canonical state lives under `stateDir` (`docs/state-layout.md`). Adapters must not keep a private source of truth.

```ts
import { openStateStore } from "@mcp-events/core";

const store = openStateStore({ stateDir, adapter: "opencode" });
await store.initialize();
```

### Delivery lifecycle

1. **Observe/dedupe**: `store.hasDelivered(eventId)` / check result of `storeBeforeAck`.
2. **Store before ack**: `await store.storeBeforeAck({ watchKey, seenEventId, cursor, observation })`.
   - Persists seen + pending (+ cursor seq roll-forward) under lock before upstream ack.
   - Returns `{ accepted, duplicate, itemId }`; duplicates must not be redelivered.
3. **Claim before deliver**: `const items = await store.claimPending({ owner, max, ceilingMs? })`.
   - Claims are durable in `pending.json.inflight[]`. Items in any live claim are skipped.
   - Stale claim release: owner pid dead (EPERM = alive) or age > ceiling (default 10m).
   - Long deliveries call `await store.renewClaim(owner)` before ceiling expires.
4. **Deliver to host**: adapter-specific (queue/steer/hook). Delivery may be at-least-once across crash after host receipt and before ack.
5. **Acknowledge after host accepts**: `await store.acknowledgePending([itemId, ...])`.
   - Rolls cursor forward by `item.seq > cursors[watchKey].seq`, then removes acked items and prunes their claim ids.

### Rules

- Never advance cursor by opaque cursor comparison; use seq roll-forward only.
- Never delete/rewind cursors on legacy migration; missing legacy seen => `seen_incomplete`.
- `layout.json.v === 1` gates reads. Unknown major version is a hard error.
- State writes are atomic JSON (temp+fsync+rename). Mutations take `locks/state.lock`.
