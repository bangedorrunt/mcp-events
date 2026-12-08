import { afterEach, describe, expect, it } from "vitest"
import { parseOptions } from "../src/config.js"

describe("parseOptions", () => {
  it("defaults delivery lifecycle limits", () => {
    const options = parseOptions({ servers: {} })

    expect(options.deliveryTimeoutMs).toBe(30_000)
    expect(options.maxDeliveryRetries).toBe(10)
  })

  it("accepts delivery lifecycle limit boundaries", () => {
    const options = parseOptions({ servers: {}, deliveryTimeoutMs: 2 ** 31 - 1, maxDeliveryRetries: 0 })

    expect(options.deliveryTimeoutMs).toBe(2 ** 31 - 1)
    expect(options.maxDeliveryRetries).toBe(0)
  })

  it.each([
    { field: "deliveryTimeoutMs", value: 0 },
    { field: "deliveryTimeoutMs", value: -1 },
    { field: "deliveryTimeoutMs", value: 1.5 },
    { field: "deliveryTimeoutMs", value: 2 ** 31 },
    { field: "maxDeliveryRetries", value: -1 },
    { field: "maxDeliveryRetries", value: 1.5 },
  ])("rejects invalid $field: $value", ({ field, value }) => {
    expect(() => parseOptions({ servers: {}, [field]: value })).toThrow("Invalid OpenCode MCP Events options")
  })

  it("detects duplicate subscriptions with reordered argument keys", () => {
    expect(() => parseOptions({
      servers: { weather: { transport: "http", url: "http://127.0.0.1:3015/mcp" } },
      watches: [
        { id: "first", server: "weather", name: "weather.alert", arguments: { filter: { b: 2, a: 1 } } },
        { id: "second", server: "weather", name: "weather.alert", arguments: { filter: { a: 1, b: 2 } } },
      ],
    })).toThrow("Duplicate configured subscription: second")
  })

  it("accepts HTTP and stdio servers with a configured watch", () => {
    const options = parseOptions({
      servers: {
        weather: { transport: "http", url: "http://127.0.0.1:3015/mcp" },
        local: { transport: "stdio", command: "node", args: ["server.js"] },
      },
      watches: [
        {
          id: "harbor-alerts",
          server: "weather",
          name: "weather.alert",
          arguments: { stationId: "harbor" },
          mode: "push",
        },
      ],
    })

    expect(options.watches[0]).toMatchObject({
      id: "harbor-alerts",
      server: "weather",
      name: "weather.alert",
      arguments: { stationId: "harbor" },
      mode: "push",
      sessionDelivery: "queue",
    })
  })
})

describe("optionsSource", () => {
  const prev = process.env.MCP_EVENTS_CONFIG
  afterEach(() => {
    if (prev === undefined) delete process.env.MCP_EVENTS_CONFIG
    else process.env.MCP_EVENTS_CONFIG = prev
  })

  it("prefers inline options when they carry watches, even with MCP_EVENTS_CONFIG set", async () => {
    process.env.MCP_EVENTS_CONFIG = "/tmp/elsewhere.json"
    const { optionsSource } = await import("../src/config.js")
    expect(optionsSource({ servers: {}, watches: [] })).toBe("inline")
  })

  it("uses the env file when inline options carry no config", async () => {
    process.env.MCP_EVENTS_CONFIG = "/tmp/mcp-events.json"
    const { optionsSource } = await import("../src/config.js")
    expect(optionsSource({ servers: {} })).toBe("env")
    expect(optionsSource(undefined)).toBe("env")
  })

  it("reports none with no inline config and no MCP_EVENTS_CONFIG", async () => {
    delete process.env.MCP_EVENTS_CONFIG
    const { optionsSource } = await import("../src/config.js")
    expect(optionsSource({ servers: {} })).toBe("none")
    expect(optionsSource(undefined)).toBe("none")
  })
})

describe("hasStoredWatches", () => {
  it("is false without a store dir, and true with a non-empty watches.json", async () => {
    const { mkdtempSync, mkdirSync, rmSync, writeFileSync } = await import("node:fs")
    const { tmpdir } = await import("node:os")
    const { join } = await import("node:path")
    const { hasStoredWatches } = await import("../src/config.js")
    const dir = mkdtempSync(join(tmpdir(), "oc-stored-"))
    try {
      expect(hasStoredWatches(join(dir, "missing"))).toBe(false)
      mkdirSync(join(dir, "empty"))
      expect(hasStoredWatches(join(dir, "empty"))).toBe(false)
      mkdirSync(join(dir, "blank"))
      writeFileSync(join(dir, "blank", "watches.json"), JSON.stringify({ v: 1, watches: [] }))
      expect(hasStoredWatches(join(dir, "blank"))).toBe(false)
      mkdirSync(join(dir, "broken"))
      writeFileSync(join(dir, "broken", "watches.json"), "not json")
      expect(hasStoredWatches(join(dir, "broken"))).toBe(false)
      mkdirSync(join(dir, "full"))
      writeFileSync(join(dir, "full", "watches.json"), JSON.stringify({ v: 1, watches: [{ id: "w" }] }))
      expect(hasStoredWatches(join(dir, "full"))).toBe(true)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
