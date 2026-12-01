# mcp-events

Adds MCP Events (SEP-3415, `io.modelcontextprotocol/events`) to Claude Code. A bundled bridge watches events on the MCP servers listed in your project's `.claude/mcp-events.json`, by stream, poll or signed webhook. It queues them while Claude works, and the plugin starts a turn with each batch once the session is idle. Set the `delivery` option to `channel` to push batches as a Claude Code channel instead.

Quick start: install the plugin, add `{"servers": {"events": {"transport": "http", "url": "https://events.example.com/mcp"}}}` to `.claude/mcp-events.json`, run `/mcp-events reload`, and ask Claude what events the server offers. Needs Node.js 24+.

Tools: `discover_events`, `start_watch`, `list_watches`, `update_watch`, `stop_watch`, `read_events`. Command: `/mcp-events status | start <id> | stop [id] | reload`. The `mcp-events` skill holds the full config format. See the repository README for how delivery works and what to expect.
