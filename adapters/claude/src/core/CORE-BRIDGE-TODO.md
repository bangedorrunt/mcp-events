# Temporary core bridge (bd-events-plugins-uniform-05zl7)

State wiring (keep until @mcp-events/core store lands): session-state.ts, inbox.ts, state-file.ts, watch-definitions.ts, index.ts (bridge)

All non-state core symbols now import from @mcp-events/core (7f35bd3). Remaining work: swap state wiring to core StateStore when openStateStore/migrate are implemented.
