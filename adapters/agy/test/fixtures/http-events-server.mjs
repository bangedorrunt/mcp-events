// SEP-3415 Streamable HTTP reference fixture server for testing poll, SSE push, and header validation.
import {createServer} from 'node:http';

export function createHttpEventsFixture() {
  const history = [];
  const sseClients = new Set();
  let seq = 0;

  const schema = {
    inputSchema: {
      type: 'object',
      required: ['channel'],
      properties: {channel: {type: 'string'}},
      additionalProperties: false,
    },
    payloadSchema: {
      type: 'object',
      required: ['channel', 'value'],
      properties: {
        channel: {type: 'string'},
        value: {type: 'number'},
        note: {type: 'string'},
      },
      additionalProperties: false,
    },
  };

  const server = createServer(async (req, res) => {
    if (req.method === 'DELETE') {
      res.writeHead(204);
      res.end();
      return;
    }
    if (req.method !== 'POST') {
      res.writeHead(405);
      res.end();
      return;
    }

    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = Buffer.concat(chunks).toString('utf8');
    let message;
    try {
      message = JSON.parse(body);
    } catch {
      res.writeHead(400);
      res.end();
      return;
    }

    const jsonReply = result => {
      res.writeHead(200, {'content-type': 'application/json'});
      res.end(JSON.stringify({jsonrpc: '2.0', id: message.id, result}));
    };

    switch (message.method) {
      case 'initialize':
        jsonReply({
          protocolVersion: message.params?.protocolVersion ?? '2026-07-28',
          capabilities: {},
          serverInfo: {name: 'http-events-fixture', version: '1.0.0'},
        });
        return;
      case 'notifications/initialized':
        res.writeHead(202);
        res.end();
        return;
      case 'server/discover':
        jsonReply({
          resultType: 'complete',
          supportedVersions: ['2026-07-28'],
          capabilities: {extensions: {'io.modelcontextprotocol/events': {}}},
        });
        return;
      case 'events/list':
        jsonReply({
          resultType: 'complete',
          events: [
            {
              name: 'http.changed',
              description: 'HTTP event fixture.',
              delivery: ['push', 'poll'],
              ...schema,
            },
          ],
        });
        return;
      case 'events/poll': {
        const params = message.params ?? {};
        const latest = Number(history.at(-1)?.cursor ?? 0);
        const startCursor = params.cursor === null || params.cursor === undefined ? latest : Number(params.cursor);
        const maxEvents = typeof params.maxEvents === 'number' && params.maxEvents > 0 ? params.maxEvents : 50;
        const matching = history.filter(
          item => Number(item.cursor) > startCursor
            && item.name === params.name
            && item.data?.channel === params.arguments?.channel,
        );
        const page = matching.slice(0, maxEvents);
        const hasMore = matching.length > page.length;
        const nextCursor = page.length > 0 ? String(page.at(-1).cursor) : String(Math.max(startCursor, latest));
        jsonReply({
          resultType: 'complete',
          events: page,
          cursor: nextCursor,
          truncated: false,
          hasMore,
          nextPollMs: 50,
        });
        return;
      }
      case 'events/stream': {
        const params = message.params ?? {};
        const latest = Number(history.at(-1)?.cursor ?? 0);
        let cursor = params.cursor === null || params.cursor === undefined ? latest : Number(params.cursor);
        res.writeHead(200, {
          'content-type': 'text/event-stream',
          'cache-control': 'no-cache',
          connection: 'keep-alive',
        });
        const sendSse = payload => {
          if (!res.writableEnded) res.write(`data: ${JSON.stringify(payload)}\n\n`);
        };
        const notify = (method, notifyParams) => sendSse({
          jsonrpc: '2.0',
          method: `notifications/events/${method}`,
          params: {...notifyParams, _meta: {'io.modelcontextprotocol/subscriptionId': message.id}},
        });
        notify('active', {cursor: String(cursor), truncated: false, heartbeatMs: 100});
        const deliver = () => {
          for (const event of history.filter(item => Number(item.cursor) > cursor)) {
            if (event.name === params.name && event.data?.channel === params.arguments?.channel) {
              notify('event', event);
            }
            cursor = Number(event.cursor);
          }
          notify('heartbeat', {cursor: String(cursor)});
        };
        const timer = setInterval(deliver, 25);
        const entry = {res, timer};
        sseClients.add(entry);
        req.on('close', () => {
          clearInterval(timer);
          sseClients.delete(entry);
        });
        deliver();
        return;
      }
      default:
        if (message.id !== undefined) {
          res.writeHead(200, {'content-type': 'application/json'});
          res.end(JSON.stringify({
            jsonrpc: '2.0',
            id: message.id,
            error: {code: -32601, message: 'Unknown fixture method'},
          }));
        } else {
          res.writeHead(202);
          res.end();
        }
    }
  });

  return {
    async start() {
      await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
      const address = server.address();
      return {url: `http://127.0.0.1:${address.port}/mcp`, port: address.port};
    },
    emit(channel, value, extra = {}) {
      seq++;
      const event = {
        eventId: `http-evt-${seq}`,
        name: 'http.changed',
        timestamp: extra.timestamp ?? new Date().toISOString(),
        data: {channel, value, ...(extra.note !== undefined ? {note: extra.note} : {})},
        cursor: String(seq),
      };
      history.push(event);
      return event;
    },
    async close() {
      for (const client of sseClients) {
        clearInterval(client.timer);
        client.res.end();
      }
      sseClients.clear();
      await new Promise(resolve => {
        server.close(() => resolve());
        server.closeAllConnections?.();
      });
    },
  };
}
