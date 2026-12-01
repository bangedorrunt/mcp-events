import {randomBytes} from 'node:crypto';
import {z} from 'zod';

export const webhookSecretSchema = z.string().regex(/^whsec_[A-Za-z0-9+/]+={0,2}$/).refine(value => {
  const encoded = value.slice(6);
  const bytes = Buffer.from(encoded, 'base64');
  return bytes.length >= 24 && bytes.length <= 64 && bytes.toString('base64') === encoded;
});

export const webhookIdentitySchema = z.strictObject({
  routeId: z.string().regex(/^[a-f0-9]{48}$/),
  secret: webhookSecretSchema,
});
export type WebhookIdentity = z.infer<typeof webhookIdentitySchema>;

export function createWebhookSecret(): string {
  return `whsec_${randomBytes(32).toString('base64')}`;
}

export function createWebhookIdentity(): WebhookIdentity {
  return {routeId: randomBytes(24).toString('hex'), secret: createWebhookSecret()};
}

export function rotateWebhookSecret(identity: WebhookIdentity): WebhookIdentity {
  return {routeId: identity.routeId, secret: createWebhookSecret()};
}
