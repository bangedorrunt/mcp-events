import {ProtocolError} from '@modelcontextprotocol/client';
import {describe, expect, it} from 'vitest';
import {catalogResult} from '../../../src/protocol.ts';
import {EventsWire} from '../../../src/wire.ts';
import {TestTransport} from './transport.ts';

describe('wire reconnect after a dead session', () => {
  it('a failed stream drops the session so the next attempt builds a fresh transport', async () => {
    const first = new TestTransport();
    const second = new TestTransport();
    let made = 0;
    const wire = new EventsWire(() => (made++ === 0 ? first : second));
    try {
      await wire.connect();
      first.handle = () => {
        throw Object.assign(new Error('Session not found'), {status: 404});
      };
      const failure = await wire
        .stream('events/stream', {name: 'example.changed'}, new AbortController().signal, () => {})
        .catch(error => error);
      expect(failure).toMatchObject({retryable: true});

      second.handle = request => {
        second.notify(request, 'active', {cursor: null, truncated: false});
        second.respond(request, {});
      };
      await wire.stream('events/stream', {name: 'example.changed'}, new AbortController().signal, () => {});
      expect(
        second.messages.some(({message}) => 'method' in message && message.method === 'events/stream'),
      ).toBe(true);
    } finally {
      await wire.close();
    }
  });

  it('a Session-not-found answer on events/list drops the session so the next request re-initializes', async () => {
    const first = new TestTransport();
    const second = new TestTransport();
    let made = 0;
    const wire = new EventsWire(() => (made++ === 0 ? first : second));
    try {
      await wire.connect();
      first.handle = () => {
        throw new ProtocolError(-32001, 'Session not found');
      };
      const failure = await wire
        .request('events/list', {}, catalogResult, {})
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(ProtocolError);

      second.handle = request => {
        second.respond(request, {events: []});
      };
      const events = await wire.request('events/list', {}, catalogResult, {});
      expect(events).toEqual({events: []});
      expect(
        second.messages.some(({message}) => 'method' in message && message.method === 'server/discover'),
        'the retry must initialize a fresh MCP session',
      ).toBe(true);
    } finally {
      await wire.close();
    }
  });
});
