import {ProtocolError} from '@modelcontextprotocol/client';
import {describe, expect, it, vi} from 'vitest';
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

  it('a failed connect does not pin the next attempt on a hung close', async () => {
    const first = new TestTransport();
    const second = new TestTransport();
    let made = 0;
    const wire = new EventsWire(() => (made++ === 0 ? first : second));
    const connect = vi.spyOn(wire.client, 'connect').mockRejectedValueOnce(new Error('Version negotiation probe failed: ECONNREFUSED'));
    const close = vi.spyOn(wire.client, 'close').mockReturnValue(new Promise<void>(() => {}));
    try {
      await expect(wire.connect()).rejects.toThrow('ECONNREFUSED');
      connect.mockRestore();
      await wire.connect();
      expect(
        second.messages.some(({message}) => 'method' in message && message.method === 'server/discover'),
        'the retry must initialize a fresh session even when the failed client close hangs',
      ).toBe(true);
    } finally {
      connect.mockRestore();
      close.mockRestore();
      void wire.close().catch(() => {});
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
