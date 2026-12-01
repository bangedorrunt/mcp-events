import { defineConfig } from "vitest/config";

export default defineConfig({
  define: {
    __MCP_EVENTS_VERSION__: JSON.stringify("0.0.0-dev"),
  },
  test: {
    include: ["test/**/*.test.ts"],
    passWithNoTests: true,
  },
});
