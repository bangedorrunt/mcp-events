#!/usr/bin/env node
/**
 * Official MCP conformance client driver backed by @mcp-events/core.
 *
 * The official runner (modelcontextprotocol/conformance PR #541) spawns this
 * command as `<command> <serverUrl>` with MCP_CONFORMANCE_SCENARIO set and
 * MCP_CONFORMANCE_CONTEXT carrying `{durationMs}`. This driver connects a real
 * core EventsClient, subscribes to every listed event type in the mode the
 * scenario's descriptors name, holds the subscriptions for durationMs, then
 * exits 0. Checks are graded from the wire behaviour the mock server sees.
 *
 * No-extension scenario: connect, then idle without sending events/* (the
 * client MUST NOT touch the extension on a server that never declared it).
 */
import {
  EventsClient,
  EventsWire,
  WebhookReceiver,
  createHttpTransport,
  createWebhookIdentity,
} from "@mcp-events/core";

const scenario = process.env.MCP_CONFORMANCE_SCENARIO ?? "";
const serverUrl = process.argv[2];
if (!serverUrl) {
  console.error("usage: official-client.mjs <serverUrl>");
  process.exit(2);
}
let durationMs = 5000;
try {
  const ctx = JSON.parse(process.env.MCP_CONFORMANCE_CONTEXT ?? "{}");
  if (typeof ctx.durationMs === "number" && ctx.durationMs > 0) durationMs = ctx.durationMs;
} catch {
  /* keep default */
}

const mode = scenario.endsWith("-push")
  ? "push"
  : scenario.endsWith("-webhook")
    ? "webhook"
    : scenario.endsWith("-no-extension")
      ? "none"
      : "poll";

function matchesNoExtension(error) {
  const chain = [error];
  for (const e of chain) {
    if (e instanceof Error && "cause" in e && e.cause !== undefined) chain.push(e.cause);
  }
  return chain.some((e) => e instanceof Error && /does not advertise MCP Events/.test(e.message));
}

async function main() {
  const receiver =
    mode === "webhook"
      ? new WebhookReceiver({
          publicUrl: `https://127.0.0.1:9/conformance-${Date.now()}`,
          host: "127.0.0.1",
          port: 0,
        })
      : undefined;
  try {
    const wire = new EventsWire(() => createHttpTransport(new URL(serverUrl)));
    const client = new EventsClient(wire, receiver === undefined ? {} : { webhookReceiver: receiver });
    try {
      await client.connect();
    } catch (error) {
      if (mode === "none" && matchesNoExtension(error)) {
        await new Promise((resolve) => setTimeout(resolve, durationMs));
        await client.close().catch(() => {});
        return;
      }
      throw error;
    }
    if (mode === "none") {
      await new Promise((resolve) => setTimeout(resolve, durationMs));
      await client.close().catch(() => {});
      return;
    }
    if (receiver !== undefined) await receiver.start().catch(() => {});
    const runners = [];
    try {
      for (const descriptor of client.list()) {
        const delivery = descriptor.delivery;
        if (!Array.isArray(delivery) || !delivery.includes(mode)) continue;
        const runner = client.createRunner(
          {
            watchId: `conformance-${descriptor.name}`,
            mode,
            name: descriptor.name,
            args: {},
            cursor: null,
            maxEvents: 1_000_000,
            ...(mode === "webhook" ? { webhook: { identity: createWebhookIdentity() } } : {}),
          },
          () => {},
        );
        runners.push(runner);
        await runner.start();
      }
      await new Promise((resolve) => setTimeout(resolve, durationMs));
    } finally {
      for (const runner of runners) await runner.close().catch(() => {});
      await client.close().catch(() => {});
    }
  } finally {
    if (receiver !== undefined) await receiver.close().catch(() => {});
  }
}

main().then(
  () => process.exit(0),
  (error) => {
    console.error(
      `official-client failed: ${error instanceof Error ? (error.stack ?? error.message) : String(error)}`,
    );
    process.exit(1);
  },
);
