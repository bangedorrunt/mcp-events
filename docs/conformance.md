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
