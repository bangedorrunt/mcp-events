import {EventsClientError, EventsClientErrorCode as ErrorCode} from './errors.js';
import type {DeliveryMode} from './protocol.js';

export type ModeCapabilities = {
  // A webhook mode is usable only when the client has a receiver configured.
  webhookConfigured: boolean;
};

/**
 * SEP-3415 client guidance in one place: intersect the event type's delivery
 * list with the modes this client can use. Webhook first (only when one is
 * configured), then push, then poll. An explicit mode overrides selection
 * (the catalog contract still rejects a mode the event does not offer).
 * Throws a clear error when nothing fits.
 */
export function selectDeliveryMode(
  delivery: readonly DeliveryMode[],
  capabilities: ModeCapabilities,
  explicit?: DeliveryMode,
): DeliveryMode {
  if (explicit !== undefined) return explicit;
  if (capabilities.webhookConfigured && delivery.includes('webhook')) return 'webhook';
  if (delivery.includes('push')) return 'push';
  if (delivery.includes('poll')) return 'poll';
  const offers = delivery.length === 0 ? 'nothing' : delivery.join(', ');
  const hint = capabilities.webhookConfigured
    ? 'this client cannot use any of them'
    : 'this client has no webhook receiver configured';
  throw new EventsClientError(ErrorCode.UnsupportedDeliveryMode,
    `No delivery mode fits: the event offers ${offers}, and ${hint}`, {details: {delivery: [...delivery]}});
}
