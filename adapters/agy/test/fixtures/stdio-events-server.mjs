// Adapted from the pi-mcp-events test fixtures (https://github.com/sanity-labs/pi-mcp-events), MIT License.
// SEP-3415 stdio reference fixture server supporting both push (`events/stream`) and poll (`events/poll`).
import {readFileSync} from 'node:fs';
import {createInterface} from 'node:readline';

const historyPath = process.argv[2];
const streams = new Map();
const send = message => process.stdout.write(`${JSON.stringify(message)}\n`);

function readHistory() {
  try {
    return readFileSync(historyPath, 'utf8')
      .split('\n')
      .filter(line => line.trim())
      .map(line => JSON.parse(line));
  } catch (error) {
    if (error.code === 'ENOENT') return [];
    throw error;
  }
}

function notify(stream, method, params) {
  send({
    jsonrpc: '2.0',
    method: `notifications/events/${method}`,
    params: {
      ...params,
      _meta: {'io.modelcontextprotocol/subscriptionId': stream.id},
    },
  });
}

function openStream(request) {
  const params = request.params ?? {};
  const history = readHistory();
  const latest = Number(history.at(-1)?.cursor ?? 0);
  const cursor = params.cursor === null || params.cursor === undefined ? latest : Number(params.cursor);
  const stream = {
    id: request.id,
    name: params.name,
    channel: params.arguments?.channel,
    cursor,
  };
  streams.set(request.id, stream);
  notify(stream, 'active', {cursor: String(cursor), truncated: false, heartbeatMs: 100});
  const deliver = () => {
    if (!streams.has(stream.id)) return;
    const records = readHistory();
    for (const event of records.filter(record => Number(record.cursor) > stream.cursor)) {
      if (event.name === stream.name && event.data?.channel === stream.channel) {
        notify(stream, 'event', event);
      }
      stream.cursor = Number(event.cursor);
    }
    notify(stream, 'heartbeat', {cursor: String(stream.cursor)});
  };
  stream.timer = setInterval(deliver, 25);
  deliver();
}

function handlePoll(request) {
  const params = request.params ?? {};
  const history = readHistory();
  const latest = Number(history.at(-1)?.cursor ?? 0);
  const startCursor = params.cursor === null || params.cursor === undefined ? latest : Number(params.cursor);
  const maxEvents = typeof params.maxEvents === 'number' && params.maxEvents > 0 ? params.maxEvents : 50;
  const matching = history.filter(
    record => Number(record.cursor) > startCursor
      && record.name === params.name
      && record.data?.channel === params.arguments?.channel,
  );
  const page = matching.slice(0, maxEvents);
  const hasMore = matching.length > page.length;
  const nextCursor = page.length > 0
    ? String(page.at(-1).cursor)
    : String(Math.max(startCursor, latest));
  send({
    jsonrpc: '2.0',
    id: request.id,
    result: {
      resultType: 'complete',
      events: page,
      cursor: nextCursor,
      truncated: false,
      hasMore,
      nextPollMs: 50,
    },
  });
}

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

createInterface({input: process.stdin}).on('line', line => {
  if (!line.trim()) return;
  const message = JSON.parse(line);
  switch (message.method) {
    case 'initialize':
      send({
        jsonrpc: '2.0',
        id: message.id,
        result: {
          protocolVersion: message.params?.protocolVersion ?? '2026-07-28',
          capabilities: {},
          serverInfo: {name: 'stdio-events-fixture', version: '1.0.0'},
        },
      });
      return;
    case 'server/discover':
      send({
        jsonrpc: '2.0',
        id: message.id,
        result: {
          resultType: 'complete',
          supportedVersions: ['2026-07-28'],
          capabilities: {extensions: {'io.modelcontextprotocol/events': {}}},
        },
      });
      return;
    case 'events/list':
      send({
        jsonrpc: '2.0',
        id: message.id,
        result: {
          resultType: 'complete',
          events: [
            {
              name: 'example.changed',
              description: 'A value changed on a channel.',
              delivery: ['push', 'poll'],
              ...schema,
            },
            {
              name: 'example.poll_only',
              description: 'Poll-only event for mode testing.',
              delivery: ['poll'],
              ...schema,
            },
          ],
        },
      });
      return;
    case 'events/stream':
      openStream(message);
      return;
    case 'events/poll':
      handlePoll(message);
      return;
    case 'notifications/cancelled': {
      const stream = streams.get(message.params?.requestId);
      if (stream) {
        clearInterval(stream.timer);
        streams.delete(stream.id);
      }
      return;
    }
    default:
      if (message.id !== undefined) {
        send({
          jsonrpc: '2.0',
          id: message.id,
          error: {code: -32601, message: 'Unknown fixture method'},
        });
      }
  }
});

process.stdin.on('end', () => process.exit(0));
