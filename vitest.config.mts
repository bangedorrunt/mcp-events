import { defineConfig } from "vitest/config"

// Every package keeps its own config (timeouts, setup files, bundles). The
// projects list makes a bare `vitest` from the repo root behave exactly like
// running inside each package: without it, per-package setup files
// (notably the opencode XDG isolation) silently do not run and tests can
// reach the real HOME config.
export default defineConfig({
  test: {
    projects: [
      "adapters/agy",
      "adapters/claude",
      "adapters/opencode",
      "adapters/pi",
      "packages/conformance",
      "packages/core",
    ],
  },
})
