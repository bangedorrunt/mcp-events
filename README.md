# mcp-events

Unified MCP Events plugin repo: one shared core and four host adapters (`claude`, `pi`, `opencode`, `agy`).

Status: L1 Core in progress for `bd-events-plugins-uniform-05zl7`. Local-only repo; no remote, never pushed.

## Layout

- `packages/core` - shared protocol/state/delivery/migration core
- `adapters/*` - host-specific glue
- `docs/state-layout.md` - frozen v1 on-disk state schema
- `docs/conformance.md` - SEP-3415/client rule conformance map

## Development

```sh
npm run check:exact-pins
npm run typecheck
npm run test
npm run build
```
