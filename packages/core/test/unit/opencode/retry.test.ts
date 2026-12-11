import {ProtocolError, ProtocolErrorCode, SdkError, SdkErrorCode, SdkHttpError} from '@modelcontextprotocol/client';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {EventsClientError, EventsClientErrorCode as ErrorCode} from '../../../src/errors.ts';
import {EventProtocolError, EventProtocolErrorCode} from '../../../src/protocol.ts';
import {normalizeRequestError} from '../../../src/request-error.ts';
import {retryable, retryOperation} from '../../../src/retry.ts';

const options = {maxRetries: 4, retryMs: 1, signal: new AbortController().signal, onRetry: async () => {}};

afterEach(() => { vi.restoreAllMocks(); vi.useRealTimers(); });

describe('request failure classification', () => {
  it.each([
    new SdkHttpError(SdkErrorCode.ClientHttpAuthentication, 'unauthorized', {status: 401}),
    new SdkHttpError(SdkErrorCode.ClientHttpForbidden, 'forbidden', {status: 403}),
    new SdkError(SdkErrorCode.CapabilityNotSupported, 'missing capability'),
    new SdkError(SdkErrorCode.MethodNotSupportedByProtocolVersion, 'method unavailable'),
    new SdkError(SdkErrorCode.EraNegotiationFailed, 'Version negotiation failed: the server did not offer pinned protocol version 2026-07-28 via server/discover (no fallback in pin mode)'),
    new SdkError(SdkErrorCode.UnsupportedResultType, 'unsupported result'),
    new ProtocolError(ProtocolErrorCode.MissingRequiredClientCapability, 'missing client capability'),
    new ProtocolError(ProtocolErrorCode.UnsupportedProtocolVersion, 'unsupported protocol version'),
    new ProtocolError(ProtocolErrorCode.MethodNotFound, 'unknown method'),
  ])('does not retry permanent SDK or protocol failure: %s', async failure => {
    const normalized = normalizeRequestError(failure);
    const operation = vi.fn(async () => { throw normalized; });
    const onRetry = vi.fn(async () => {});
    expect(retryable(normalized)).toBe(false);
    await expect(retryOperation(operation, {...options, onRetry})).rejects.toBe(normalized);
    expect(operation).toHaveBeenCalledOnce();
    expect(onRetry).not.toHaveBeenCalled();
  });

  it('names the request and its transport cause in a retryable failure', () => {
    const cause = new SdkHttpError(SdkErrorCode.ClientHttpNotImplemented, 'Error POSTing to endpoint: Session not found', {status: 404});
    const normalized = normalizeRequestError(cause, 'events/list');
    expect(normalized).toMatchObject({code: ErrorCode.RequestFailed});
    expect(normalized.message).toContain('events/list');
    expect(normalized.message).toContain('Session not found');
    expect(retryable(normalized)).toBe(true);
  });

  it('maps invalid SDK results to a permanent InvalidResponse', async () => {
    const normalized = normalizeRequestError(new SdkError(SdkErrorCode.InvalidResult, 'bad result'));
    expect(normalized).toMatchObject({code: ErrorCode.InvalidResponse});
    const operation = vi.fn(async () => { throw normalized; });
    await expect(retryOperation(operation, options)).rejects.toBe(normalized);
    expect(operation).toHaveBeenCalledOnce();
  });

  it('retries ResourceExhausted within the existing bound', async () => {
    vi.useFakeTimers();
    const error = new EventProtocolError({code: EventProtocolErrorCode.ResourceExhausted, message: 'busy'});
    const operation = vi.fn().mockRejectedValueOnce(error).mockResolvedValue('connected');
    const result = retryOperation(operation, {...options, maxRetries: 1}).catch(reason => reason);
    await vi.advanceTimersByTimeAsync(1);
    expect(await result).toBe('connected');
    expect(retryable(error)).toBe(true);
    expect(operation).toHaveBeenCalledTimes(2);
  });

  it('stops retrying ResourceExhausted at the configured limit', async () => {
    vi.useFakeTimers();
    const error = new EventProtocolError({code: EventProtocolErrorCode.ResourceExhausted, message: 'busy'});
    const operation = vi.fn(async () => { throw error; });
    const result = retryOperation(operation, {...options, maxRetries: 1}).catch(reason => reason);
    await vi.advanceTimersByTimeAsync(1);
    expect(await result).toMatchObject({code: ErrorCode.RetryExhausted, cause: error, details: {maxRetries: 1}});
    expect(operation).toHaveBeenCalledTimes(2);
  });

  it('keeps network version-negotiation failures retryable', async () => {
    const normalized = normalizeRequestError(new SdkError(SdkErrorCode.EraNegotiationFailed, 'Version negotiation probe failed: fetch failed'));
    expect(retryable(normalized)).toBe(true);
    const operation = vi.fn().mockRejectedValueOnce(normalized).mockResolvedValue('connected');
    await expect(retryOperation(operation, options)).resolves.toBe('connected');
    expect(operation).toHaveBeenCalledTimes(2);
  });
});

describe('retry behavior', () => {
  it('does not retry permanent local errors or report that they are retrying', async () => {
    const error = new EventsClientError(ErrorCode.InvalidArguments, 'invalid');
    const operation = vi.fn(async () => { throw error; });
    const onRetry = vi.fn(async () => {});
    await expect(retryOperation(operation, {...options, onRetry})).rejects.toBe(error);
    expect(operation).toHaveBeenCalledOnce();
    expect(onRetry).not.toHaveBeenCalled();
  });

  it('preserves the final failure as the cause of retry exhaustion', async () => {
    vi.useFakeTimers();
    const cause = new EventsClientError(ErrorCode.CheckpointFailed, 'disk full');
    const operation = vi.fn(async () => { throw cause; });
    const result = retryOperation(operation, {...options, maxRetries: 1, onRetry: async () => {}});
    const rejected = expect(result).rejects.toMatchObject({code: ErrorCode.RetryExhausted, cause, details: {maxRetries: 1}});
    await vi.advanceTimersByTimeAsync(1);
    await rejected;
    expect(operation).toHaveBeenCalledTimes(2);
  });

  it('cancels a pending retry delay without another attempt', async () => {
    vi.useFakeTimers();
    const controller = new AbortController();
    const reason = new EventsClientError(ErrorCode.Stopped, 'stopped');
    const operation = vi.fn(async () => { throw new EventsClientError(ErrorCode.ConsumerRejected, 'busy'); });
    const result = retryOperation(operation, {maxRetries: 10, retryMs: 1000, signal: controller.signal, onRetry: async () => {}});
    const rejected = expect(result).rejects.toBe(reason);
    await vi.advanceTimersByTimeAsync(0);
    controller.abort(reason);
    await rejected;
    await vi.advanceTimersByTimeAsync(30_000);
    expect(operation).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
  });
});

describe('push reconnect pause (core review C12)', () => {
  it('floors at the base, backs off exponentially, and caps', async () => {
    const {reconnectDelayMs} = await import('../../../src/retry.ts');
    const zero = () => 0;
    expect(reconnectDelayMs(0, 10, zero)).toBe(10);
    expect(reconnectDelayMs(1, 10, zero)).toBe(10);
    expect(reconnectDelayMs(3, 10, zero)).toBe(40);
    expect(reconnectDelayMs(100, 10, zero)).toBe(5120);
    expect(reconnectDelayMs(100, 10, zero, 100)).toBe(50);
    const full = () => 0.999999;
    expect(reconnectDelayMs(0, 10, full)).toBe(10);
    expect(reconnectDelayMs(2, 10, full)).toBeLessThanOrEqual(40);
    expect(reconnectDelayMs(2, 10, full)).toBeGreaterThan(10);
  });
});
