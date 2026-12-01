import { createServer } from "node:http"

const extension = "io.modelcontextprotocol/events"

function descriptor(name, delivery) {
  return {
    name,
    description: "Reload fixture event",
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
    cursor,
  }
}

function sendJson(response, value) {
  response.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" })
  response.end(JSON.stringify(value))
}

export async function startReloadServer({ streamDelayMs = 400, onStreamOpen } = {}) {
  const sockets = new Set()
  const state = { openStreams: 0, streamOpens: 0, abortedStreams: 0, notifications: 0, timers: 0 }
  const server = createServer(async (request, response) => {
    if (request.method !== "POST") {
      response.writeHead(405)
      response.end()
      return
    }
    const chunks = []
    for await (const chunk of request) chunks.push(chunk)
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
          _meta: { "io.modelcontextprotocol/serverInfo": { name: "reload-fixture", version: "1.0.0" } },
        })
      case "events/list":
        return result({
          resultType: "complete",
          events: [descriptor("test.push", ["push"])],
        })
      case "events/stream": {
        const streamID = ++state.streamOpens
        state.openStreams++
        onStreamOpen?.(streamID)
        response.writeHead(200, {
          "content-type": "text/event-stream",
          "cache-control": "no-cache",
          connection: "keep-alive",
        })
        const notify = (method, params) => {
          state.notifications++
          response.write(`data: ${JSON.stringify({
            jsonrpc: "2.0",
            method,
            params: { ...params, _meta: { "io.modelcontextprotocol/subscriptionId": message.id } },
          })}\n\n`)
        }
        let finished = false
        const timer = setTimeout(() => {
          state.timers++
          if (response.destroyed || response.writableEnded) return
          notify("notifications/events/active", {
            cursor: message.params?.cursor ?? null,
            truncated: false,
            heartbeatMs: 300_000,
          })
          notify("notifications/events/event", occurrence(message.params?.name, `evt-${streamID}`, `c-${streamID}`))
          finished = true
        }, streamDelayMs)
        response.on("close", () => {
          clearTimeout(timer)
          state.openStreams--
          if (!finished) state.abortedStreams++
        })
        return
      }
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
    state,
    close: async () => {
      for (const socket of sockets) socket.destroy()
      await new Promise((resolve) => server.close(resolve))
    },
  }
}
