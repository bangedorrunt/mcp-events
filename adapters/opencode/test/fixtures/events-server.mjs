import { createServer } from "node:http"
import { request as httpsRequest } from "node:https"
import { Webhook } from "standardwebhooks"

const extension = "io.modelcontextprotocol/events"

function descriptor(name, delivery = ["poll", "push", "webhook"]) {
  return {
    name,
    description: "Fixture event",
    delivery,
    inputSchema: { type: "object", additionalProperties: true },
    payloadSchema: {
      type: "object",
      properties: { message: { type: "string" } },
      required: ["message"],
      additionalProperties: false,
    },
  }
}

function occurrence(name, eventId, cursor) {
  return {
    eventId,
    name,
    timestamp: "2026-11-26T10:00:00Z",
    data: { message: "PRIVATE BODY" },
    ...(cursor === undefined ? {} : { cursor }),
  }
}

function sendJson(response, value) {
  response.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" })
  response.end(JSON.stringify(value))
}

function postSigned(url, secret, id, body) {
  const timestamp = new Date()
  const payload = JSON.stringify(body)
  const signature = new Webhook(secret).sign(id, timestamp, payload)
  return new Promise((resolve, reject) => {
    const request = httpsRequest(new URL(url), {
      method: "POST",
      rejectUnauthorized: false,
      headers: {
        "content-type": "application/json",
        "content-length": Buffer.byteLength(payload),
        "webhook-id": id,
        "webhook-timestamp": Math.floor(timestamp.getTime() / 1000),
        "webhook-signature": signature,
        "x-mcp-subscription-id": "sub-test",
      },
    }, (response) => {
      const chunks = []
      response.on("data", (chunk) => chunks.push(chunk))
      response.on("end", () => resolve({ status: response.statusCode, body: Buffer.concat(chunks).toString("utf8") }))
    })
    request.on("error", reject)
    request.end(payload)
  })
}

export async function startEventsServer() {
  const sockets = new Set()
  const polls = []
  const server = createServer(async (request, response) => {
    if (request.method !== "POST") {
      response.writeHead(405)
      response.end()
      return
    }
    const chunks = []
    let bytes = 0
    for await (const chunk of request) {
      bytes += chunk.length
      if (bytes > 1024 * 1024) {
        response.writeHead(413)
        response.end()
        return
      }
      chunks.push(chunk)
    }
    let message
    try {
      message = JSON.parse(Buffer.concat(chunks).toString("utf8"))
    } catch {
      response.writeHead(400)
      response.end()
      return
    }

    const result = (value) => sendJson(response, { jsonrpc: "2.0", id: message.id, result: value })
    const error = (code, text) => sendJson(response, { jsonrpc: "2.0", id: message.id, error: { code, message: text } })

    switch (message.method) {
      case "server/discover":
        return result({
          resultType: "complete",
          supportedVersions: ["2026-07-28"],
          capabilities: { extensions: { [extension]: {} } },
          _meta: { "io.modelcontextprotocol/serverInfo": { name: "fixture", version: "1.0.0" } },
        })
      case "events/list":
        return result({
          resultType: "complete",
          events: [
            descriptor("test.event"),
            descriptor("test.poll", ["poll"]),
            descriptor("test.push", ["push"]),
            descriptor("test.webhook", ["webhook"]),
          ],
        })
      case "events/poll": {
        polls.push({ name: message.params?.name, maxEvents: message.params?.maxEvents })
        const cursor = message.params?.cursor ?? null
        if (cursor === null) {
          return result({ resultType: "complete", events: [], cursor: "c1", truncated: false, hasMore: false, nextPollMs: 1000 })
        }
        if (cursor === "c1") {
          return result({ resultType: "complete", events: [occurrence(message.params.name, "evt-poll")], cursor: "c2", truncated: false, hasMore: false, nextPollMs: 1000 })
        }
        return result({ resultType: "complete", events: [], cursor: "c2", truncated: false, hasMore: false, nextPollMs: 1000 })
      }
      case "events/stream": {
        response.writeHead(200, {
          "content-type": "text/event-stream",
          "cache-control": "no-cache",
          connection: "keep-alive",
        })
        const subscriptionId = message.id
        const cursor = message.params?.cursor ?? null
        const notification = (method, params) => {
          response.write(`data: ${JSON.stringify({ jsonrpc: "2.0", method, params: { ...params, _meta: { "io.modelcontextprotocol/subscriptionId": subscriptionId } } })}\n\n`)
        }
        notification("notifications/events/active", { cursor: cursor === null ? "c1" : "c2", truncated: false, heartbeatMs: 30_000 })
        if (cursor === null) notification("notifications/events/event", occurrence(message.params.name, "evt-push", "c2"))
        const heartbeat = setInterval(() => notification("notifications/events/heartbeat", { cursor: "c2" }), 30_000)
        request.on("close", () => clearInterval(heartbeat))
        return
      }
      case "events/subscribe": {
        const delivery = message.params?.delivery
        if (delivery?.mode !== "webhook") return error(-32602, "webhook delivery required")
        const verification = await postSigned(delivery.url, delivery.secret, "msg-verify", {
          type: "verification",
          challenge: "challenge-1",
        })
        if (verification.status !== 200 || !verification.body.includes("challenge-1")) {
          return error(-32027, "callback verification failed")
        }
        setTimeout(() => {
          void postSigned(delivery.url, delivery.secret, "msg-event", occurrence(message.params.name, "evt-webhook", "c2"))
        }, 50)
        return result({
          resultType: "complete",
          id: "sub-test",
          refreshBefore: new Date(Date.now() + 60_000).toISOString(),
          cursor: "c1",
          truncated: false,
          deliveryStatus: { active: true, lastError: null },
        })
      }
      case "events/unsubscribe":
        return result({ resultType: "complete" })
      case "notifications/initialized":
      case "notifications/cancelled":
        response.writeHead(202)
        response.end()
        return
      case "ping":
        return result({})
      default:
        return error(-32601, "method not found")
    }
  })
  server.on("connection", (socket) => {
    sockets.add(socket)
    socket.on("close", () => sockets.delete(socket))
  })
  await new Promise((resolve, reject) => {
    server.once("error", reject)
    server.listen(0, "127.0.0.1", resolve)
  })
  const address = server.address()
  return {
    url: `http://127.0.0.1:${address.port}/mcp`,
    polls,
    close: async () => {
      for (const socket of sockets) socket.destroy()
      await new Promise((resolve) => server.close(resolve))
    },
  }
}
