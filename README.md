# mcp-events

One shared core and four host adapters (`claude`, `pi`, `opencode`, `agy`) for MCP Events (SEP-3415). Local only: no remote, never pushed.

## Layout

- `packages/core` - protocol, state store, pure folds and the one store interpreter
- `packages/conformance` - one rule suite every adapter runs, plus the official-suite client driver
- `adapters/*` - host glue: offer rendering and host events only
- `verification/seen-ids` - TLA+ model of seen ids, claims and the state lock
- `adapters/claude/verification/delivery` - TLA+ model of Claude Code batch delivery
- `docs/state-layout.md` - frozen v1 on-disk state schema
- `docs/conformance.md` - SEP-3415 client rules mapped to code and tests

## Design

Three pure folds in `packages/core/src/fold/` own delivery (claims, offers, renewal, degrade), watch lifecycle (backoff, expiry) and the client protocol loop (cursor, seen, gaps, deliver-then-advance). They take messages and return commands; time and randomness arrive in the messages. One interpreter (`fold/interpreter.ts`) runs store and timer commands; adapters supply the host arms. The state store (`state/`) is the only record of truth; fold models are mirrors.

## Development

```sh
npm run validate          # exact pins, typecheck, all tests
npm run check:exact-pins
npm run build
```

Model checks and official suites: see `docs/conformance.md`.
