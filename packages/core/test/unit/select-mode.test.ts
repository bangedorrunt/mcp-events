import {describe, expect, it} from 'vitest';
import {EventsClientError, EventsClientErrorCode as ErrorCode} from '../../src/errors.ts';
import {selectDeliveryMode} from '../../src/mode.ts';

describe('selectDeliveryMode', () => {
  it('prefers webhook when one is configured and offered', () => {
    expect(selectDeliveryMode(['poll', 'push', 'webhook'], {webhookConfigured: true})).toBe('webhook');
  });

  it('falls back to push when no webhook is configured', () => {
    expect(selectDeliveryMode(['poll', 'push', 'webhook'], {webhookConfigured: false})).toBe('push');
  });

  it('falls back to push when webhook is not offered', () => {
    expect(selectDeliveryMode(['poll', 'push'], {webhookConfigured: true})).toBe('push');
  });

  it('selects poll when it is the only usable mode', () => {
    expect(selectDeliveryMode(['poll'], {webhookConfigured: false})).toBe('poll');
    expect(selectDeliveryMode(['poll', 'webhook'], {webhookConfigured: false})).toBe('poll');
  });

  it('throws a clear error when nothing fits', () => {
    try {
      selectDeliveryMode(['webhook'], {webhookConfigured: false});
      expect.unreachable();
    } catch (error) {
      expect(error).toBeInstanceOf(EventsClientError);
      expect((error as EventsClientError).code).toBe(ErrorCode.UnsupportedDeliveryMode);
      expect((error as Error).message).toMatch(/webhook receiver/);
    }
    expect(() => selectDeliveryMode([], {webhookConfigured: false})).toThrow(/offers nothing/);
  });

  it('lets an explicit mode override selection', () => {
    expect(selectDeliveryMode(['poll', 'push', 'webhook'], {webhookConfigured: true}, 'poll')).toBe('poll');
    expect(selectDeliveryMode(['poll', 'push'], {webhookConfigured: false}, 'push')).toBe('push');
    // Not offered here: returned as-is, the catalog contract rejects it downstream.
    expect(selectDeliveryMode(['poll'], {webhookConfigured: false}, 'push')).toBe('push');
    expect(selectDeliveryMode(['poll'], {webhookConfigured: false}, 'webhook')).toBe('webhook');
  });
});
