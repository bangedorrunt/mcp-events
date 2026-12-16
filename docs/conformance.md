# MCP Events Conformance

Status: frozen with the state-layout v1 contract.

## Scope

Maps SEP-3415 / mcp-events client rules to core code and tests. Adapters must not bypass core rules marked MUST.

## Rules

Every adapter runs `packages/conformance/src/suite.ts` (`defineConformance`) against its own host shim; rows whose test column names a suite case run once per adapter.

### State rules

| Rule | Requirement | Code | Test |
|---|---|---|---|
| C-STORE-BEFORE-ACK | MUST persist event observation + seen + pending mutation durably before cursor checkpoint/ack | `packages/core/src/state/store.ts` (`storeBeforeAck`) | `packages/core/test/state/store.test.ts` (storeBeforeAck, crash between store and ack); suite `C-STORE-BEFORE-ACK`; TLA+ `NoLossSafeInv` |
| C-NO-REPEAT | MUST NOT redeliver an event id already in durable seen/cursor-acked state after restart. Delivery is exactly once except one window, a crash after the host received the event and before acknowledgePending, which redelivers it once. | `state/seen.ts`, `state/store.ts` | `store.test.ts` (two processes, restart); suite `C-NO-REPEAT`; TLA+ `NoRepeatInv` |
| C-NO-LOSS | MUST retain durably-stored pre-ack event across crash/restart until delivered/acked | `state/store.ts` (pending) | `store.test.ts` (crash between store and ack); suite `C-NO-LOSS`; TLA+ `NoLossSafeInv`, `NoLossLive` |
| C-SEEN-BOUNDED | MUST bound seen ids (default 8192) with FIFO eviction | `state/seen.ts` | `store.test.ts` (seen set); `test/fold/client-protocol.test.ts` (seen bound); suite |
| C-LOCK | MUST guard mutating state ops with lock; timeout 5s; takeover only of a dead pid, an empty record, or a pid-less record past 30s; a live holder heartbeats and never goes stale by age | `state/lock.ts` | `store.test.ts` (state lock group); suite; TLA+ `NoLiveTakeoverInv`, `LockContenderResolves` |
| C-ATOMIC-WRITE | MUST write JSON via temp+fsync+rename; fsync dir where supported | `state/fs.ts` | suite `C-ATOMIC-WRITE` |
| C-VERSION | MUST hard-error on unknown `v` | `state/schema.ts`, `state/fs.ts` | suite `C-VERSION`; `store.test.ts` (v1 file schemas) |
| C-MIGRATION-IDEMPOTENT | MUST be idempotent when `layout.json.v==1`; never rewind cursor | `compat/migrate.ts` | suite, all four adapters; `test/state/migration.test.ts` |
| C-MIGRATION-SEEN-INCOMPLETE | MUST record `migration.json.seenIncomplete=true` when a legacy cursor exists without seen ids | `compat/migrate.ts` | suite, all four adapters (fixture seen ids stripped per adapter); `migration.test.ts` |
| C-STATE-DIR-CANONICAL | MUST treat stateDir as canonical; opencode KV optional cache only | `state/store.ts` (`openStateStore`) | suite `C-STATE-DIR-CANONICAL`; opencode adapter tests |
| C-DELIVERY-LOG | MUST preserve `MCP_EVENTS_DELIVERY_LOG` env behavior | `delivery-log.ts` | suite `C-DELIVERY-LOG`; `adapters/{claude,opencode}/test/delivery-log.test.ts` |
| C-CLAIM-FENCE | An ack or renew MUST name a live claim; a lost claim MUST NOT ack; release is owner-fenced | `state/store.ts` (`claimPending`, `acknowledgeClaim`, `renewClaim`, `releaseClaim`) | `store.test.ts` (claim fencing and release); `test/fold/delivery.test.ts`; TLA+ `FencedAck` against `SeenIds_StaleAck_Broken.cfg` |
| C-FOLD-REPLAY | The delivery, lifecycle and client folds MUST be pure: the same message log gives the same commands | `src/fold/{delivery,watch-lifecycle,client-protocol,notice}.ts` | `test/fold/*.test.ts` (replay cases); `test/fold/interpreter.test.ts` |

### SEP-3415 client rules

| Rule | Requirement | Code | Test |
|---|---|---|---|
| C-DEDUPE-SCOPED | Dedupe by eventId inside one subscription, never across watches or servers | `state/store.ts` (`scopedEventSeenKey`) | `store.test.ts` (per-subscription eventId dedupe); `packages/conformance/test/dedupe-scoped.test.ts` |
| C-RESUME-BOUND | A saved cursor MUST replay at most `resumeMaxAgeMs` back (default 24h); an explicit `maxAgeMs` wins; a fresh start sends none | `fold/transport.ts` | `test/fold/transport.test.ts` (bounds poll resume) |
| C-TRUNCATED-GAP | A truncated page or stream MUST surface as a gap before its events | `fold/transport.ts`, `fold/client-protocol.ts` | `transport.test.ts` (truncated pages); `client-protocol.test.ts` (truncated streams) |
| C-DELIVER-THEN-ADVANCE | The cursor MUST checkpoint only after the host accepted the events | `fold/client-protocol.ts` | `client-protocol.test.ts` (delivers before advancing) |
| C-MODE-SELECT | Pick webhook, then push, then poll; intersect with the event type's delivery list; fail clearly when none fits | `mode.ts` (`selectDeliveryMode`) | `test/unit/select-mode.test.ts` |
| C-HEARTBEAT-SILENCE | Push silence for 2x the granted heartbeat MUST fail retryable and reopen | `fold/transport.ts` | `transport.test.ts` (fails retryable on silence) |
| C-RECONNECT-BACKOFF | Reconnect MUST floor at the base, back off exponentially, cap, and take injected randomness | `retry.ts` (`reconnectDelayMs`), `fold/client-protocol.ts` | `test/unit/opencode/retry.test.ts` (push reconnect pause); `client-protocol.test.ts` (injected jitter) |
| C-RETRY-CLASSIFY | Permanent errors MUST NOT retry; ResourceExhausted retries within a bound; cancellation stops a pending delay | `retry.ts`, `request-error.ts` | `test/unit/opencode/retry.test.ts` |
| C-PAYLOAD-VALIDATE | Event payloads MUST validate against the descriptor's JSON Schema with size, depth and `$ref` guards; a stale catalog refreshes once | `validation.ts`, `catalog.ts` | `test/unit/agy/validation.test.ts`; `transport.test.ts` (revalidates a polled event) |
| C-CATALOG-REDISCOVER | A stale or terminated stream MUST re-list the catalog once, then reopen | `fold/client-protocol.ts`, `fold/transport.ts` | `client-protocol.test.ts` (catalog rediscovery); `transport.test.ts` (rediscovers a terminated push stream) |
| C-WEBHOOK-VERIFY | A webhook delivery MUST verify its signature over the original bytes; verification challenge answers before bind | `webhook.ts` | `test/unit/opencode/webhook.test.ts`; `test/unit/agy/webhook.test.ts` |
| C-WEBHOOK-ROTATION | Secret rotation MUST accept both secrets until commit; an unregistered route answers 410 | `webhook.ts`, `webhook-subscription.ts` | `test/unit/agy/webhook.test.ts` (dual secret, 410 tombstones) |
| C-GRANT-REFRESH | A webhook grant MUST refresh before expiry; a no-expiry grant the watch did not ask for is rejected; an older renewal cursor is authoritative and its replay drops by seen id | `fold/client-protocol.ts`, `fold/transport.ts` | `client-protocol.test.ts` (refreshes a webhook grant, renewal grant authority); `transport.test.ts` (no-expiry grant) |
| C-FULL-INBOX | A full queue MUST back off retryably and lose nothing | `fold/delivery.ts`, agy `host/delivery.ts` | agy `test/host/manager.test.ts` (burst over tiny inbox) |
| C-OFFICIAL | Official suites (#521 server, #541 client) run against toron and core | `packages/conformance/official-client.mjs` | `scripts/official-conformance.sh`; results below |

## Delivery/urgent mapping

| Host | Strongest urgent delivery | Gap / fallback |
|---|---|---|
| opencode | `sessionDelivery: steer` | none in-host; queue supported |
| pi | `deliverAs: steer` where host supports; else followUp | capability-dependent; document detected capability |
| agy | hook `injectSteps` / force continue semantics | host-specific |
| claude | channel delivery | **no native steer**; on the lease route the plugin opens streams with `push: false`, so toron types its note instead |

A push stream carries `push: false` when the adapter cannot put an event in front of its session (client setting `push`). toron then counts the seat as having no adapter and orders its typed note at once. The token file is read on every request, so a rotated seat token is used without a restart.

No wake limits by default for fleet seats. Any limit must be configurable and never "stop until the user types".

## Model checking (TLA+)

`verification/seen-ids/SeenIds.tla` models three things in one module:

- per-watch seen-id persistence across restart: store seen + pending before checkpoint/ack (C-STORE-BEFORE-ACK), bounded FIFO seen per watch (C-SEEN-BOUNDED, scoped keys), cursor checkpoint after delivery. Properties: `NoRepeatInv`, `NoLossSafeInv`, `NoLossLive`.
- claim identities: `ClaimOne`, `AckClaim`, `Expire` and a claim-killing `Crash`, with a fence on ack (C-CLAIM-FENCE). One claim is live at a time; at most `MaxExpiries` claims die.
- the state lock: a holder that heartbeats, a contender that waits with a typed timeout (C-LOCK). Properties: `NoLiveTakeoverInv` (a stalled but live holder is never taken over) and `LockContenderResolves` (the contender gets the lock or a timeout).

Run from `verification/seen-ids/` (needs Java 17+; `tla2tools.jar` resolves via mise):

```sh
java -cp $(mise which tla2tools.jar 2>/dev/null || echo ~/.local/share/mise/shims/tla2tools.jar) tlc2.TLC -workers auto -config SeenIds.cfg SeenIds
```

TLC writes a `states/` directory beside the module; it is ignored by git. Expected results:

| Config | Variant | Result |
|---|---|---|
| `SeenIds.cfg` | store-before-ack, seen persisted, fenced ack, lock takeover by dead pid | passes (948,720 distinct states): all invariants plus `NoLossLive` and `LockContenderResolves` hold |
| `SeenIds_NoRepeat_Broken.cfg` | seen set not persisted | fails `NoRepeatInv`: post-restart replay re-queues and redelivers |
| `SeenIds_NoLoss_Broken.cfg` | checkpoint before store | fails `NoLossSafeInv`: crash loses the volatile observation after the cursor advanced |
| `SeenIds_StaleAck_Broken.cfg` | stale-ack-accepted: a dead claim may ack | fails `NoRepeatInv`: the old holder acks an id the new holder then delivers again |
| `SeenIds_LockAge_Broken.cfg` | lock takeover by record age | fails `NoLiveTakeoverInv`: a live holder loses the lock at the horizon |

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
