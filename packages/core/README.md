# @mcp-events/core

Core state and transport primitives for MCP Events adapters.

## Seat layout contract (adapters)

One seat is one directory. The canonical v1 store lives **only** at
`<seatDir>/state/` (layout, watches, cursors, seen, pending, webhooks,
migration + load-marker.json and `locks/`; nothing else canonical). The single
load-marker.json lives inside that directory and its `stateDir` field names it.

```ts
import { openStateStore } from "@mcp-events/core";

// seatDir is the seat (e.g. per-session/per-conversation dir); core places
// the store itself at <seatDir>/state. Never construct store paths by hand.
const store = openStateStore({ seatDir, adapter: "opencode" });
await store.initialize();
```

Rules:

- Adapters resolve *which* seat dir to use (e.g. one per session or
  conversation) but never build paths inside it; no per-adapter store-file
  names, no extra load markers anywhere else in the seat.
- A fresh seat (no `state/layout.json`) with flat v1 files directly under it
  (pre-layout opencode layout) is adopted automatically: files move one level
  down into `state/`, nothing is deleted or overwritten. Legacy compat files
  stay where they are; the compat readers scan the seat root.
- Adapters migrating to this layout move their per-key store dirs up one
  level (the old store dir *becomes* the seat dir) and drop every marker write
  outside `state/` in favor of core `store.writeLoadMarker`.

## StateStore contract (adapters)

Canonical state lives under the seat's `state/` dir (`docs/state-layout.md` describes the file formats). Adapters must not keep a private source of truth.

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
