# MCP Events State Layout v1 (frozen)

**Status:** frozen for L2/L3/L4 adapter work.  
**Bead:** `bd-events-plugins-uniform-05zl7`  
**Scope:** canonical on-disk state for every adapter in `../mcp-events`.

This document is the contract. Adapters and flywheel verifier read these files; do not add ad-hoc files for canonical state.

## Decisions (accepted)

- `stateDir` is canonical for every adapter. Opencode KV is an optional cache, never the source of truth.
- Claude has no native steer: document in `conformance.md`; doorbell urgent ring stays fallback.
- Compat window: flywheel verifier and core read legacy layouts for this cutover only; follow-up bead deletes compat readers once all four seats have migrated.
- Old repos stay in place, README note only, never deleted, never pushed.
- Private workspace packages, install by built artifact copy, no npm publish.

## Directory layout

All canonical files live under `<stateDir>/`:

```text
<stateDir>/
  layout.json                  # layout/version marker
  load-marker.json             # build/runtime provenance
  watches.json                 # watch definitions
  cursors.json                 # per-watch cursor checkpoints
  seen.json                    # bounded delivered event ids
  pending.json                 # pending/inflight delivery items
  locks/
    state.lock                 # O_EXCL lockfile for mutating state ops
  migration.json               # optional, written by compat migration
  delivery.log                 # optional, only when MCP_EVENTS_DELIVERY_LOG points here
```

`delivery.log` path is controlled by `MCP_EVENTS_DELIVERY_LOG`; when unset, no delivery log is required. It is not canonical state for dedup/cursor correctness.

## Common rules

- **Encoding:** UTF-8 JSON, `\n` terminated.
- **Atomic write:** write to `<file>.<uuid>.tmp` in same dir, `fsync` file, rename, `fsync` dir on platforms that support it. A reader must never observe partial JSON.
- **Version gate:** every JSON file includes `v: 1`. Unknown major `v` is a hard error (`InvalidState`), never silently parsed.
- **Store-before-ack:** persist event record / seen id / pending mutation with fsync+rename before advancing cursor checkpoint or acknowledging upstream delivery.
- **Locking:** all mutating operations acquire `locks/state.lock` (default timeout 5000ms). Stale takeover allowed only when lock owner pid is dead, or lock age > 30000ms. Lock payload is diagnostic, not authoritative.
- **Bounded seen:** `seen.ids` is a FIFO set capped at `seen.max` (default 8192). An id already present is not duplicated; inserting a new id evicts oldest when over cap.
- **No replay on restart:** on startup load `cursors.json` + `seen.json` under lock; an event whose id is in seen is dropped before delivery. Cursor advances only after durable store.
- **Seat-shared agy:** when `MCP_EVENTS_STATE_DIR` is set, agy adapter uses a stable seat key derived from configured watches (not conversationId). Shared state dir holds one v1 layout; lock+seen prevent redelivery across conversationId changes.

## `layout.json`

```json
{
  "v": 1,
  "adapter": "pi",
  "created_at": "2026-12-02T00:00:00.000Z",
  "migrated_from": {
    "adapter": "pi",
    "files": ["flywheel-events.json.cursors.json"],
    "seen_incomplete": false
  }
}
```

| Field | Type | Required | Notes |
|---|---:|:---:|---|
| `v` | `1` | yes | layout version |
| `adapter` | `"pi" \| "opencode" \| "claude" \| "agy"` | yes | owning adapter id |
| `created_at` | ISO-8601 string | yes | first v1 write time |
| `migrated_from` | object \| omitted | no | present when compat migration wrote layout |
| `migrated_from.adapter` | adapter id | yes* | legacy source |
| `migrated_from.files` | string[] | yes* | legacy files read |
| `migrated_from.seen_incomplete` | boolean | yes* | true when legacy had cursor but no durable seen ids; cursor not rewound |

## `load-marker.json`

```json
{
  "v": 1,
  "adapter": "agy",
  "package": "@mcp-events/adapter-agy",
  "version": "0.1.0",
  "rev": "abc1234",
  "pid": 12345,
  "ppid": 12300,
  "started_at": "2026-12-02T00:00:00.000Z"
}
```

| Field | Type | Required | Notes |
|---|---:|:---:|---|
| `v` | `1` | yes | |
| `adapter` | adapter id | yes | |
| `package` | string | yes | package name |
| `version` | string | yes | package version |
| `rev` | string \| null | no | source revision when available |
| `pid` | integer | yes | process that wrote marker |
| `ppid` | integer \| null | no | parent pid when available |
| `started_at` | ISO-8601 string | yes | |

Marker freshness is best-effort after durable state writes; marker failure must not roll back already-durable state.

## `watches.json`

```json
{
  "v": 1,
  "watches": {
    "<watchKey>": {
      "id": "configured-id",
      "server": "filesystem",
      "name": "resources/updated",
      "arguments": {},
      "mode": "poll",
      "autoMode": false,
      "configured": true,
      "modeConfigured": true,
      "sessionDelivery": "queue",
      "payload": "hint",
      "maxEvents": 100,
      "maxAgeMs": 3600000,
      "ttlMs": null,
      "sessionID": "ses_123",
      "status": "active",
      "stopped": false,
      "lastError": null,
      "created_at": "2026-12-02T00:00:00.000Z",
      "updated_at": "2026-12-02T00:00:00.000Z"
    }
  }
}
```

| Field | Type | Required | Notes |
|---|---:|:---:|---|
| `v` | `1` | yes | |
| `watches` | record `<watchKey, WatchRecord>` | yes | key is stable canonical watch key |
| `WatchRecord.id` | string | yes | configured or runtime id |
| `WatchRecord.server` | string | yes | |
| `WatchRecord.name` | string | yes | event/method name |
| `WatchRecord.arguments` | object | yes | JSON object |
| `WatchRecord.mode` | `"poll" \| "push" \| "webhook"` | yes | |
| `WatchRecord.sessionDelivery` | `"queue" \| "steer"` | yes | host may ignore unsupported mode but record is canonical |
| `WatchRecord.status` | `"starting" \| "active" \| "retrying" \| "stopped" \| "failed"` | yes | |
| `WatchRecord.stopped` | boolean | yes | if true, status must be `stopped` |
| other fields | see schema | no | nullable/optional as shown; unknown fields rejected by strict readers |

`watchKey` is `sha256("${server}\\0${name}\\0${canonical(arguments)}")` hex unless an adapter has a documented stronger legacy key; v1 writers emit this key.

## `cursors.json`

```json
{
  "v": 1,
  "cursors": {
    "<watchKey>": "cursor-opaque-string-or-null"
  }
}
```

| Field | Type | Required | Notes |
|---|---:|:---:|---|
| `v` | `1` | yes | |
| `cursors` | record `<watchKey, string \| null>` | yes | missing key means unknown/no cursor; null means explicit null cursor |

Cursor advance happens only after store-before-ack durable write for the event batch it represents.

## `seen.json`

```json
{
  "v": 1,
  "max": 8192,
  "ids": ["event-id-1", "event-id-2"]
}
```

| Field | Type | Required | Notes |
|---|---:|:---:|---|
| `v` | `1` | yes | |
| `max` | integer >= 1 | yes | default 8192 |
| `ids` | string[] | yes | oldest to newest FIFO order, unique |

Semantics: `has(id)` iff in `ids`. `mark(id)` appends if absent and evicts from head until `ids.length <= max`.

## `pending.json`

```json
{
  "v": 1,
  "items": [
    {
      "id": "event:<eventId>",
      "watchKey": "<watchKey>",
      "observation": { "type": "event", "event": { "eventId": "...", "name": "...", "timestamp": "...", "data": {} } },
      "accepted_at": "2026-12-02T00:00:00.000Z"
    }
  ],
  "inflight": {
    "id": "batch-id",
    "itemIds": ["event:<eventId>"],
    "watchKey": "<watchKey>",
    "cursor": "cursor",
    "sessionID": "ses_123",
    "leased_at": "2026-12-02T00:00:00.000Z"
  }
}
```

| Field | Type | Required | Notes |
|---|---:|:---:|---|
| `v` | `1` | yes | |
| `items` | `PendingItem[]` | yes | durable undelivered/leased items |
| `inflight` | object \| null | yes | at most one inflight batch per state file in v1 |
| `PendingItem.id` | string | yes | stable idempotency key, `event:<eventId>` or `gap:<cursor|none>` |
| `PendingItem.watchKey` | string | yes | |
| `PendingItem.observation` | object | yes | `event` or `gap` observation |
| `PendingItem.accepted_at` | ISO-8601 string | yes | |

`pending.json` bounds are enforced by core config (`maxPendingItems`, `maxPendingBytes`). Exceeding bounds is `LimitExceeded`.

## `locks/state.lock`

```json
{ "pid": 12345, "created_at": "2026-12-02T00:00:00.000Z" }
```

Lock acquisition is `O_EXCL`. Payload is best-effort diagnostic. Stale takeover: dead pid OR age > 30000ms. Timeout: 5000ms default.

## `migration.json` (optional)

```json
{
  "v": 1,
  "from": "opencode-kv-v1",
  "completed_at": "2026-12-02T00:00:00.000Z",
  "seen_incomplete": false,
  "notes": []
}
```

Written only by compat migration. Presence means migration ran; idempotent rerun is a no-op when `layout.json.v==1`.

## Compat migration readers (cutover-only)

Core provides read-only legacy readers; they never write legacy formats.

| Legacy | Detection | Mapping |
|---|---|---|
| pi | `*.cursors.json` v1 (`{version:1,cursors:[...],deliveredIds?:[...]}`), `*.watches.json`, `flywheel-events.json` inbox | cursors -> `cursors.json`; deliveredIds -> `seen.json`; watches -> `watches.json`; inbox -> `pending.json` where safe; cursor-only => `seen_incomplete=true` |
| opencode | `<watchStateKey>.watch.json` snapshot and/or KV shape; load marker in stateDir | definition/cursor/pending/inflight/seen/lastGapCursor/status/sessionID -> v1 files; seen copied exactly (bounded) |
| claude | `.watches.json`/`.cursors.json` legacy files | cursors/watches mapped; missing seen => `seen_incomplete=true` |
| agy | `.cursors.json` with `cursors` + `deliveredIds[]`; session-state files; seat-shared lock | cursors+deliveredIds copied; inbox/watches mapped; lock replaced by v1 lock |

Migration never rewinds cursors. If legacy has cursor without seen ids, core keeps cursor and records `seen_incomplete=true`; first post-migration duplicate is possible only at that legacy boundary and must be documented by tests.

## Public core API (frozen for L2/L3/L4)

The TypeScript signatures in `packages/core/src/index.ts` and `packages/core/src/state/types.ts` are the compile-time contract. This document is the file-format contract. Any incompatible change requires bead decision + version bump.
