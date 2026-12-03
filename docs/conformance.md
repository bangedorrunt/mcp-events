# MCP Events Conformance

Status: draft for L1 milestone, frozen with state-layout v1 contract (`bd-events-plugins-uniform-05zl7`).

## Scope

Maps SEP-3415 / mcp-events client rules to core code and tests. Adapters must not bypass core rules marked MUST.

## Rules

| Rule | Requirement | Core API / area | Test |
|---|---|---|---|
| C-STORE-BEFORE-ACK | MUST persist event observation + seen + pending mutation durably before cursor checkpoint/ack | `state/store.ts`, `delivery/ack.ts` | `packages/core/test/unit/store-before-ack.test.ts` (L1) |
| C-NO-REPEAT | MUST NOT redeliver an event id already in durable seen/cursor-acked state after restart. Delivery is exactly once except one window, a crash after the host received the event and before acknowledgePending, which redelivers it once. | `state/seen.ts`, `state/checkpoints.ts`, adapter startup | `packages/core/test/unit/restart-no-repeat.test.ts` (L1) |
| C-NO-LOSS | MUST retain durably-stored pre-ack event across crash/restart until delivered/acked | `state/pending.ts`, `state/store.ts` | `packages/core/test/unit/restart-no-loss.test.ts` (L1) |
| C-SEEN-BOUNDED | MUST bound seen ids (default 8192) with FIFO eviction | `state/seen.ts` | unit |
| C-LOCK | MUST guard mutating state ops with lock; timeout 5s; stale takeover dead pid or age>30s | `state/lock.ts` | unit |
| C-ATOMIC-WRITE | MUST write JSON via temp+fsync+rename; fsync dir where supported | `state/fs.ts` | unit |
| C-VERSION | MUST hard-error on unknown `v` | `state/parse.ts` | unit |
| C-MIGRATION-IDEMPOTENT | MUST be idempotent when `layout.json.v==1`; never rewind cursor | `compat/migrate.ts` | migration fixtures |
| C-MIGRATION-SEEN-INCOMPLETE | MUST record `migration.json.seen_incomplete=true` when legacy cursor exists without seen ids | `compat/migrate.ts` | migration fixtures |
| C-STATE-DIR-CANONICAL | MUST treat stateDir as canonical; opencode KV optional cache only | adapter + core store | opencode adapter tests (L3) |
| C-DELIVERY-LOG | MUST preserve `MCP_EVENTS_DELIVERY_LOG` env behavior | `delivery/log.ts` | adapter/core tests |

## Delivery/urgent mapping

| Host | Strongest urgent delivery | Gap / fallback |
|---|---|---|
| opencode | `sessionDelivery: steer` | none in-host; queue supported |
| pi | `deliverAs: steer` where host supports; else followUp | capability-dependent; document detected capability |
| agy | hook `injectSteps` / force continue semantics | host-specific |
| claude | channel/lease delivery | **no native steer**; doorbell urgent ring stays fallback |

No wake limits by default for fleet seats. Any limit must be configurable and never "stop until the user types".

## Model checking (TLA+)

`verification/seen-ids/SeenIds.tla` models per-watch seen-id persistence across
restart as the core does it: store seen + pending before checkpoint/ack
(C-STORE-BEFORE-ACK), bounded FIFO seen per watch (C-SEEN-BOUNDED, scoped keys),
cursor checkpoint after delivery. Checked properties: NoRepeat (no id delivered
twice across a restart) and NoLoss (every accepted event is delivered or still
retained on the path to delivery, then eventually delivered).

Run from `verification/seen-ids/` (needs Java; `tla2tools.jar` resolves via
mise with the shims fallback):

```sh
java -cp $(mise which tla2tools.jar 2>/dev/null || echo ~/.local/share/mise/shims/tla2tools.jar) tlc2.TLC -config SeenIds.cfg SeenIds
```

Expected results (TLC 2.19: 901 distinct states, no error for the passing
config; each broken config violates exactly its target invariant):

| Config | Order / persistence | Result |
|---|---|---|
| `SeenIds.cfg` | store-before-ack, seen persisted | passes: NoRepeat + NoLoss hold |
| `SeenIds_NoRepeat_Broken.cfg` | seen set not persisted | fails `NoRepeatInv`: post-restart replay re-queues and redelivers |
| `SeenIds_NoLoss_Broken.cfg` | checkpoint before store | fails `NoLossSafeInv`: crash loses the volatile observation after the cursor advanced |

## Legacy compat window

Flywheel verifier and core read legacy layouts for this cutover only. Follow-up bead deletes compat readers once all four seats have migrated. During compat window, readers are read-only; writers emit only v1 layout.

## Official conformance (modelcontextprotocol/conformance PRs #521/#541)

Run 2026-12-03 (bd-k6jfk item 4) against PR heads `94f080b` (server
scenarios, #521) and `b440863` (client scenarios, #541, stacked on #521).
Server side ran against a sandbox toron daemon (spare port, temp HOME /
`TORON_DATA_DIR`, bearer token minted for the sandbox store, header-injecting
loopback proxy since the runner sends no `Authorization` header). Client side
ran `packages/conformance/official-client.mjs`, which drives core's
`EventsClient` (connect, subscribe per descriptor delivery mode, hold for
`durationMs`). Toron daemon `1.7.2`; mail flow seeded into project
`conftest` so poll/push scenarios observe live events.

Server scenarios (toron as server), `EVENTS_ARGUMENTS` scoping poll to
`{"mail.addressed":{"project":"conftest"}}`:

| Scenario | Result | Notes |
|---|---|---|
| events-discovery | 14/14 pass | 1 warning (unverified, not violated) |
| events-poll | 30/33; 2 fail (real), 1 untestable | `cursor-null-starts-from-now` + `max-age-ms-ignored-when-cursor-null` FAIL: `events/poll` with `cursor: null` replays history instead of starting from now (bead, toron). `poll-mode-unsupported` untestable: every toron event type advertises poll, so the negative path cannot be probed. 7 occurrence-shape checks pass only with live mail flowing (null cursor starts from now, so a quiet fixture yields no events). |
| events-push | 16/23; 7 untestable | Stream delivery, heartbeats, event notifications all pass with live mail. The 7 failures are `Not testable`: need `events_conformance_*` control methods (yield_error, terminate, quota, catalog mutate) or a non-push event type, none of which the fixture provides. |
| events-webhook | 4/34; 30 untestable | Every check needs a subscribable callback URL; toron's SSRF egress allowlist refuses the suite's `conformance.invalid` host, so nothing subscribes. No evidence for or against the subscribe contract. |
| events-webhook-delivery | 3/31; 28 untestable | Needs a reachable https callback (`EVENTS_WEBHOOK_CALLBACK_BASE`) or the `events_conformance_allow_callback_origin` control; the sandbox provides neither. |

Client scenarios (core as client via `official-client.mjs`):

| Scenario | Result | Notes |
|---|---|---|
| events-client-no-extension | 1/1 pass | Client connects, sees no extension, sends no `events/*`. |
| events-client-poll | 0/4; blocked at catalog | Mock descriptors omit required `payloadSchema` (the SEP and the server-side `descriptor-payload-schema` check require it); core's validating catalog rejects the catalog, so no poll ever runs. Reference client passes only because it never validates. Fixture gap in PR #541, not a core defect. |
| events-client-push | 0/2; same catalog block | Same fixture gap. |
| events-client-webhook | 0/3; same catalog block | Same fixture gap. |

Follow-ups: toron bead for null-cursor replay; toron bead for the
`events_conformance_*` control plane + a sandbox egress allowlist override so
webhook subscribe/delivery checks can grade; re-run the client suite once PR
#541 mock descriptors carry `payloadSchema`. Rerun everything with
`scripts/official-conformance.sh`.
