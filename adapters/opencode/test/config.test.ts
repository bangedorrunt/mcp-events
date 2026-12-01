import { describe, expect, it } from "vitest"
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
