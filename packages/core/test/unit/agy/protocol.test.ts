import {ProtocolError, SdkError, SdkErrorCode} from '@modelcontextprotocol/client';
import {describe, expect, it, vi} from 'vitest';
import {
  boundedResponse,
  canonical,
  clientInfo,
  EVENTS_EXTENSION,
  EventMethod,
  EventNotification,
  EventProtocolError,
  EventProtocolErrorCode,
  EventsClientError,
  EventsClientErrorCode,
  normalizeRequestError,
  normalizeTimestampOffset,
  PROTOCOL_VERSION,
  retryable,
  retryOperation,
  SUBSCRIPTION_ID,
  subscribeResult,
} from '../../../src/index.js';

describe('protocol constants and schemas', () => {
  it('uses static clientInfo and SEP-3415 constants', () => {
    expect(clientInfo).toEqual({name: 'pi-mcp-events', version: '0.0.0-dev'});
    expect(PROTOCOL_VERSION).toBe('2026-07-28');
    expect(EVENTS_EXTENSION).toBe('io.modelcontextprotocol/events');
    expect(SUBSCRIPTION_ID).toBe('io.modelcontextprotocol/subscriptionId');
    expect(EventMethod.List).toBe('events/list');
    expect(EventNotification.ListChanged).toBe('notifications/events/list_changed');
    expect(EventProtocolErrorCode.HeaderMismatch).toBe(-32020);
    expect(EventProtocolErrorCode.CallbackEndpointError).toBe(-32027);
  });

  it('normalizes compact ISO 8601 timezone offsets and canonicalizes JSON', () => {
    expect(normalizeTimestampOffset('2026-10-25T12:00:00+0200')).toBe('2026-10-25T12:00:00+02:00');
    expect(normalizeTimestampOffset('2026-10-25T12:00:00-0530')).toBe('2026-10-25T12:00:00-05:30');
    expect(normalizeTimestampOffset('2026-10-25T12:00:00Z')).toBe('2026-10-25T12:00:00Z');
    expect(canonical({b: 1, a: [2, {y: true, x: false}]})).toBe('{"a":[2,{"x":false,"y":true}],"b":1}');
    expect(() => canonical(undefined)).toThrow();
  });

  it('preserves numeric retryAfterMs and throttled on subscribeResult deliveryStatus', () => {
    const parsed = subscribeResult.parse({
      id: 'sub_1',
      refreshBefore: '2026-10-25T13:00:00+0200',
      cursor: 'c1',
      truncated: false,
      deliveryStatus: {
        active: true,
        throttled: true,
        retryAfterMs: 45_000,
        lastError: 'http_5xx',
        lastDeliveryAt: '2026-10-25T12:00:00Z',
        failedSince: null,
      },
    });
    expect(parsed.deliveryStatus).toEqual({
      active: true,
      throttled: true,
      retryAfterMs: 45_000,
      lastError: 'http_5xx',
      lastDeliveryAt: '2026-10-25T12:00:00Z',
      failedSince: null,
    });
  });
});

describe('error classification and retry policy', () => {
  it('classifies permanent SDK errors as non-retryable ConnectionFailed and invalid results as InvalidResponse', () => {
    for (const code of [
      SdkErrorCode.CapabilityNotSupported,
      SdkErrorCode.MethodNotSupportedByProtocolVersion,
      SdkErrorCode.ClientHttpAuthentication,
      SdkErrorCode.ClientHttpForbidden,
    ]) {
      const normalized = normalizeRequestError(new SdkError(code, 'permanent'));
      expect(normalized).toBeInstanceOf(EventsClientError);
      expect(normalized).toMatchObject({code: EventsClientErrorCode.ConnectionFailed});
      expect(retryable(normalized)).toBe(false);
    }

    const eraAuth = normalizeRequestError(new SdkError(SdkErrorCode.EraNegotiationFailed, 'HTTP 401', {status: 401}));
    expect(eraAuth).toMatchObject({code: EventsClientErrorCode.ConnectionFailed});
    expect(retryable(eraAuth)).toBe(false);

    const eraPin = normalizeRequestError(new SdkError(SdkErrorCode.EraNegotiationFailed, 'the server did not offer pinned protocol version 2026-07-28'));
    expect(eraPin).toMatchObject({code: EventsClientErrorCode.ConnectionFailed});

    const eraTransient = normalizeRequestError(new SdkError(SdkErrorCode.EraNegotiationFailed, 'ECONNRESET'));
    expect(eraTransient).toMatchObject({code: EventsClientErrorCode.RequestFailed});
    expect(retryable(eraTransient)).toBe(true);

    for (const code of [SdkErrorCode.InvalidResult, SdkErrorCode.UnsupportedResultType]) {
      const normalized = normalizeRequestError(new SdkError(code, 'bad result'));
      expect(normalized).toMatchObject({code: EventsClientErrorCode.InvalidResponse});
      expect(retryable(normalized)).toBe(false);
    }

    const proto = normalizeRequestError(new ProtocolError(EventProtocolErrorCode.InternalError, 'boom'));
    expect(proto).toBeInstanceOf(EventProtocolError);
    expect(retryable(proto)).toBe(true);
    expect(retryable(new EventProtocolError({code: EventProtocolErrorCode.Forbidden, message: 'denied'}))).toBe(false);
  });

  it('retries transient errors and throws RetryExhausted when exhausted', async () => {
    let attempts = 0;
    const onRetry = vi.fn(async () => {});
    const result = await retryOperation(async () => {
      attempts++;
      if (attempts < 3) throw new EventsClientError(EventsClientErrorCode.RequestFailed, 'flaky');
      return 'ok';
    }, {maxRetries: 3, retryMs: 1, signal: new AbortController().signal, onRetry});
    expect(result).toBe('ok');
    expect(onRetry).toHaveBeenCalledTimes(2);

    await expect(retryOperation(async () => {
      throw new EventsClientError(EventsClientErrorCode.RequestFailed, 'always');
    }, {maxRetries: 1, retryMs: 1, signal: new AbortController().signal, onRetry: async () => {}}))
      .rejects.toMatchObject({code: EventsClientErrorCode.RetryExhausted});
  });
});

describe('HTTP and SSE response byte bounds', () => {
  it('enforces maxResponseBytes for non-streaming responses', async () => {
    const onLimit = vi.fn();
    const res = boundedResponse(new Response('abcdefghijk', {headers: {'content-type': 'application/json'}}), 10, 10, onLimit);
    await expect(res.text()).rejects.toMatchObject({code: EventsClientErrorCode.LimitExceeded});
    expect(onLimit).toHaveBeenCalledOnce();
  });

  it('enforces per-frame UTF-8 byte limits on multiline SSE streams and resets at empty lines', async () => {
    const onLimit = vi.fn();
    const validFrames = 'data: 12345\r\n\r\ndata: 67890\n\n';
    const okRes = boundedResponse(new Response(validFrames, {headers: {'content-type': 'text/event-stream'}}), 100, 16, onLimit);
    expect(await okRes.text()).toBe(validFrames);
    expect(onLimit).not.toHaveBeenCalled();

    const oversizedFrame = 'data: 12345\ndata: 67890\ndata: café\n\n';
    const failRes = boundedResponse(new Response(oversizedFrame, {headers: {'content-type': 'text/event-stream'}}), 100, 20, onLimit);
    await expect(failRes.text()).rejects.toMatchObject({code: EventsClientErrorCode.LimitExceeded});
    expect(onLimit).toHaveBeenCalledOnce();
  });
});

describe('truncated omission (SEP-3415 suite mock)', () => {
  it('treats an absent truncated as false but rejects a wrong type', async () => {
    const {pollResult, activeNotification} = await import('../../../src/index.js');
    // poll result without truncated (suite mock omits false).
    const poll = {events: [], cursor: 'c1', hasMore: false, nextPollMs: 1000};
    expect(pollResult.parse(poll).truncated).toBe(false);
    expect(pollResult.parse({...poll, truncated: true}).truncated).toBe(true);
    expect(() => pollResult.parse({...poll, truncated: 'yes'})).toThrow();
    // subscribe result without truncated.
    expect(subscribeResult.parse({id: 's', refreshBefore: null, cursor: 'c1'}).truncated).toBe(false);
    expect(() => subscribeResult.parse({id: 's', refreshBefore: null, cursor: 'c1', truncated: 1})).toThrow();
    // stream-active notification without truncated.
    expect(activeNotification.parse({cursor: 'c1'}).truncated).toBe(false);
    expect(() => activeNotification.parse({cursor: 'c1', truncated: 'no'})).toThrow();
  });
});
