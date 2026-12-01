import {describe, expect, it} from 'vitest';
import {
  EventsClientError,
  EventsClientErrorCode,
  EventProtocolError,
  EventProtocolErrorCode,
} from '../../src/core/index.js';
import {failureDiagnostic, webhookDiagnostic} from '../../src/host/diagnostics.js';

describe('diagnostics', () => {
  it('unwraps wrapper errors and maps EventProtocolError without leaking raw server messages', () => {
    const inner = new EventProtocolError({
      code: EventProtocolErrorCode.Forbidden,
      message: 'Bearer sk-super-secret-token rejected',
    });
    const wrapped = new EventsClientError(EventsClientErrorCode.RetryExhausted, 'retries done', {
      cause: new EventsClientError(EventsClientErrorCode.RequestFailed, 'failed', {cause: inner}),
    });
    const diag = failureDiagnostic(wrapped);
    expect(diag).toContain('Retry limit reached.');
    expect(diag).toContain('denied access');
    expect(diag).toContain(`MCP ${EventProtocolErrorCode.Forbidden}`);
    expect(diag).not.toContain('sk-super-secret-token');
  });

  it('maps CallbackEndpointError reasons and HeaderMismatch', () => {
    const tlsErr = new EventProtocolError({
      code: EventProtocolErrorCode.CallbackEndpointError,
      message: 'tls failed',
      data: {reason: 'tls_error'},
    });
    expect(failureDiagnostic(tlsErr)).toContain('TLS connection failed');

    const headerErr = new EventProtocolError({
      code: EventProtocolErrorCode.HeaderMismatch,
      message: 'mismatch',
    });
    expect(failureDiagnostic(headerErr)).toContain('routing headers');
  });

  it('maps local EventsClientError codes including MissingEnvironmentVariable', () => {
    const missing = new EventsClientError(EventsClientErrorCode.MissingEnvironmentVariable, 'missing', {
      details: {variable: 'EVENTS_TOKEN'},
    });
    expect(failureDiagnostic(missing)).toContain('EVENTS_TOKEN');

    const schemaErr = new EventsClientError(EventsClientErrorCode.UnsupportedEventSchema, 'bad schema');
    expect(failureDiagnostic(schemaErr)).toContain('unsupported or invalid');

    expect(failureDiagnostic(new Error('opaque internal error'))).toContain('Check the server connection');
  });

  it('includes numeric retryAfterMs when webhook deliveryStatus is throttled', () => {
    expect(webhookDiagnostic({active: true})).toBeUndefined();
    const throttledWithRetry = webhookDiagnostic({
      active: true,
      throttled: true,
      retryAfterMs: 12500,
    });
    expect(throttledWithRetry).toContain('rate limits');
    expect(throttledWithRetry).toContain('12500 ms');

    const suspendedAndFailed = webhookDiagnostic({
      active: false,
      lastError: 'timeout',
      throttled: true,
    });
    expect(suspendedAndFailed).toContain('resumed after suspension');
    expect(suspendedAndFailed).toContain('timed out');
    expect(suspendedAndFailed).toContain('rate limits');
  });
});
