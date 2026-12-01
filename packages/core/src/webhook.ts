/*
 * Ported from agy-mcp-events core (stronger webhook: tombstones, secret rotation, unregister).
 * Copyright (c) 2026 agy-mcp-events contributors
 * SPDX-License-Identifier: MIT
 */
import {isUtf8} from 'node:buffer';
import {createServer as createHttpServer, type IncomingMessage, type Server, type ServerResponse} from 'node:http';
import {createServer as createHttpsServer} from 'node:https';
import {Webhook} from 'standardwebhooks';
import {z} from 'zod';
import {EventsClientError, EventsClientErrorCode as ErrorCode, limitExceeded} from './errors.js';
import {createWebhookIdentity, createWebhookSecret, webhookIdentitySchema, webhookSecretSchema, type WebhookIdentity} from './webhook-identities.js';
import {cursor, occurrence, remoteError, type EventOccurrence} from './protocol.js';

const control = z.discriminatedUnion('type', [
  z.object({type: z.literal('verification'), challenge: z.string().min(1)}),
  z.object({type: z.literal('gap'), cursor}),
  z.object({type: z.literal('terminated'), error: remoteError}),
]);

export type WebhookDelivery = EventOccurrence | Exclude<z.infer<typeof control>, {type: 'verification'}>;

export type WebhookRegistration = {
  readonly routeId: string;
  readonly url: string;
  readonly secret: string;
  readonly previousSecret: string | undefined;
  bind(id: string): void;
  rotateSecret(nextSecret?: string): string;
  commitSecret(): void;
  drain(options?: {tombstone?: boolean}): Promise<void>;
  close(options?: {tombstone?: boolean}): Promise<void>;
  unregister(): Promise<void>;
};

export interface WebhookReceiverPort {
  start(): Promise<void>;
  register(accept: (body: WebhookDelivery) => Promise<void> | void, restoredIdentity?: WebhookIdentity, registerOptions?: {previousSecret?: string}): WebhookRegistration;
  address(): ReturnType<import('node:http').Server['address']> | undefined;
  close(): Promise<void>;
}

export const webhookOptionsSchema = z.object({
  publicUrl: z.url(),
  host: z.string().min(1).default('127.0.0.1'),
  port: z.number().int().min(0).max(65535),
  tls: z.object({key: z.string().min(1), cert: z.string().min(1)}).optional(),
  maxBodyBytes: z.number().int().positive().default(256 * 1024),
  maxPendingDeliveries: z.number().int().positive().default(16),
  maxRegistrations: z.number().int().positive().default(32),
  maxTrackedDeliveries: z.number().int().positive().default(4096),
  maxTombstones: z.number().int().positive().default(4096),
  deduplicationTtlMs: z.number().int().positive().default(15 * 60_000),
  requestTimeoutMs: z.number().int().positive().max(2 ** 31 - 1).default(10_000),
});
export type WebhookOptions = z.input<typeof webhookOptionsSchema>;

type Route = {
  secret: string;
  previousSecret?: string;
  verifiers: Webhook[];
  id?: string;
  closed: boolean;
  draining: boolean;
  deliveries: Map<string, number>;
  accept(body: WebhookDelivery): Promise<void> | void;
  tail: Promise<void>;
  pending: number;
  idle: Promise<void>;
  pendingDone: (() => void) | undefined;
};

function singleHeader(request: IncomingMessage, name: string) {
  const values = request.headersDistinct[name];
  return values?.length === 1 ? values[0] : undefined;
}

function verifyWithAny(verifiers: readonly Webhook[], raw: Buffer, headers: Record<string, string>): boolean {
  for (const verifier of verifiers) {
    try {
      verifier.verify(raw, headers, {jsonParse: false});
      return true;
    } catch {
      continue;
    }
  }
  return false;
}

export function validateWebhookAddress(settings: Pick<WebhookOptions, 'publicUrl' | 'host'>, hasTls: boolean) {
  const url = new URL(settings.publicUrl);
  if (url.protocol !== 'https:' || url.username || url.password || url.search || url.hash) {
    throw new EventsClientError(ErrorCode.InvalidOptions, 'Webhook publicUrl must use HTTPS without credentials, query, or fragment');
  }
  if (!hasTls && !['127.0.0.1', '::1'].includes(settings.host ?? '127.0.0.1')) {
    throw new EventsClientError(ErrorCode.InvalidOptions, 'A receiver without TLS must bind to loopback behind an HTTPS proxy');
  }
}

export class WebhookReceiver implements WebhookReceiverPort {
  private readonly options: z.output<typeof webhookOptionsSchema>;
  private readonly routes = new Map<string, Route>();
  private readonly tombstones = new Map<string, number>();
  private readonly basePath: string;
  private server: Server | undefined;
  private starting: Promise<void> | undefined;
  private closing: Promise<void> | undefined;
  private closed = false;
  private serverError: EventsClientError | undefined;

  constructor(options: WebhookOptions) {
    const parsed = webhookOptionsSchema.safeParse(options);
    if (!parsed.success) throw new EventsClientError(ErrorCode.InvalidOptions, 'Invalid webhook receiver options', {cause: parsed.error});
    this.options = parsed.data;
    validateWebhookAddress(this.options, this.options.tls !== undefined);
    this.basePath = new URL(this.options.publicUrl).pathname.replace(/\/$/, '');
  }

  private assertOpen() {
    if (this.serverError) throw this.serverError;
    if (this.closed) throw new EventsClientError(ErrorCode.Closed, 'Webhook receiver is closed');
  }

  private routePath(routeIdOrPath: string): string {
    return routeIdOrPath.startsWith('/') ? routeIdOrPath : `${this.basePath}/${routeIdOrPath}`;
  }

  private recordTombstone(pathname: string) {
    this.tombstones.delete(pathname);
    this.tombstones.set(pathname, Date.now());
    while (this.tombstones.size > this.options.maxTombstones) {
      this.tombstones.delete(this.tombstones.keys().next().value!);
    }
  }

  /** Marks a routeId or pathname as explicitly unregistered so stale deliveries receive 410 Gone. */
  tombstone(routeIdOrPath: string) {
    this.assertOpen();
    const pathname = this.routePath(routeIdOrPath);
    if (this.routes.has(pathname)) {
      throw new EventsClientError(ErrorCode.InvalidOptions, 'Cannot tombstone an active webhook registration');
    }
    this.recordTombstone(pathname);
  }

  start(): Promise<void> {
    this.assertOpen();
    if (this.starting) return this.starting;
    if (this.server) return Promise.resolve();
    const start = async () => {
      try {
        const listener = (request: IncomingMessage, response: ServerResponse) => {
          void this.handle(request, response).catch(() => {
            if (!response.headersSent) response.writeHead(503, {connection: 'close'});
            response.end();
          });
        };
        const server = this.options.tls ? createHttpsServer(this.options.tls, listener) : createHttpServer(listener);
        this.server = server;
        server.requestTimeout = this.options.requestTimeoutMs;
        server.headersTimeout = this.options.requestTimeoutMs;
        server.on('error', error => {
          this.serverError = new EventsClientError(ErrorCode.ConnectionFailed, 'Webhook receiver failed', {cause: error});
          this.closed = true;
        });
        await new Promise<void>((resolve, reject) => {
          server.once('error', reject);
          server.listen(this.options.port, this.options.host, () => { server.removeListener('error', reject); resolve(); });
        });
      } catch (error) {
        this.server = undefined;
        throw new EventsClientError(ErrorCode.ConnectionFailed, 'Webhook receiver could not listen', {cause: error});
      }
      this.assertOpen();
    };
    this.starting = start().finally(() => { this.starting = undefined; });
    return this.starting;
  }

  address() { return this.server?.address(); }

  register(
    accept: Route['accept'],
    restoredIdentity?: WebhookIdentity,
    registerOptions?: {previousSecret?: string},
  ): WebhookRegistration {
    this.assertOpen();
    if (this.routes.size >= this.options.maxRegistrations) throw limitExceeded('maxRegistrations', this.options.maxRegistrations);
    const url = new URL(this.options.publicUrl);
    const identity = webhookIdentitySchema.safeParse(restoredIdentity ?? createWebhookIdentity());
    if (!identity.success) throw new EventsClientError(ErrorCode.InvalidOptions, 'Invalid restored webhook identity');
    url.pathname = `${this.basePath}/${identity.data.routeId}`;
    if (this.routes.has(url.pathname)) throw new EventsClientError(ErrorCode.InvalidOptions, 'Webhook identity is already registered');

    const verifiers = [new Webhook(identity.data.secret)];
    let previousSecret: string | undefined;
    if (registerOptions?.previousSecret !== undefined) {
      const parsedPrevious = webhookSecretSchema.safeParse(registerOptions.previousSecret);
      if (!parsedPrevious.success) throw new EventsClientError(ErrorCode.InvalidOptions, 'Invalid previous webhook secret');
      previousSecret = parsedPrevious.data;
      verifiers.push(new Webhook(previousSecret));
    }

    this.tombstones.delete(url.pathname);
    const idle = Promise.withResolvers<void>();
    idle.resolve();
    const route: Route = {
      secret: identity.data.secret,
      ...(previousSecret === undefined ? {} : {previousSecret}),
      verifiers,
      closed: false,
      draining: false,
      deliveries: new Map(),
      accept,
      tail: Promise.resolve(),
      pending: 0,
      idle: idle.promise,
      pendingDone: undefined,
    };
    this.routes.set(url.pathname, route);

    const closeRoute = (closeOptions?: {tombstone?: boolean}) => {
      route.closed = true;
      if (closeOptions?.tombstone === true && !this.closed) {
        this.recordTombstone(url.pathname);
      }
      return route.tail.finally(() => {
        if (this.routes.get(url.pathname) === route) this.routes.delete(url.pathname);
      });
    };

    return {
      routeId: identity.data.routeId,
      url: url.href,
      get secret() { return route.secret; },
      get previousSecret() { return route.previousSecret; },
      bind: id => {
        if (route.closed) throw new EventsClientError(ErrorCode.Closed, 'Webhook registration is closed');
        if (!id || (route.id !== undefined && route.id !== id)) {
          throw new EventsClientError(ErrorCode.InvalidOptions, 'Webhook registration requires a stable subscription ID');
        }
        route.id = id;
      },
      rotateSecret: nextSecret => {
        if (route.closed) throw new EventsClientError(ErrorCode.Closed, 'Webhook registration is closed');
        const candidate = nextSecret ?? createWebhookSecret();
        const parsed = webhookSecretSchema.safeParse(candidate);
        if (!parsed.success) throw new EventsClientError(ErrorCode.InvalidOptions, 'Invalid rotated webhook secret');
        route.previousSecret = route.secret;
        route.secret = parsed.data;
        route.verifiers = [new Webhook(route.secret), route.verifiers[0]!];
        return route.secret;
      },
      commitSecret: () => {
        if (route.closed) return;
        route.previousSecret = undefined;
        route.verifiers = [route.verifiers[0]!];
      },
      drain: async (options?: {tombstone?: boolean}) => {
        if (!route.closed) route.draining = true;
        await route.idle;
        await route.tail;
        route.closed = true;
        if (options?.tombstone === true && !this.closed) {
          this.recordTombstone(url.pathname);
        }
        if (this.routes.get(url.pathname) === route) this.routes.delete(url.pathname);
      },
      close: closeRoute,
      unregister: () => closeRoute({tombstone: true}),
    };
  }

  private async handle(request: IncomingMessage, response: ServerResponse) {
    const reply = (status: number, body?: string) => {
      response.writeHead(status, {
        'content-type': 'application/json',
        'cache-control': 'no-store',
        ...(status >= 400 ? {connection: 'close'} : {}),
      });
      response.end(body);
    };
    if (request.method !== 'POST') { reply(405); return; }
    const pathname = request.url ?? '';
    const route = this.routes.get(pathname);
    if (!route || route.closed || route.draining) {
      reply(this.tombstones.has(pathname) ? 410 : 404);
      return;
    }
    const encoding = request.headers['content-encoding'];
    if (singleHeader(request, 'content-type')?.split(';')[0]?.trim().toLowerCase() !== 'application/json' || (encoding && encoding !== 'identity')) {
      reply(415);
      return;
    }
    const id = singleHeader(request, 'webhook-id');
    const timestamp = singleHeader(request, 'webhook-timestamp');
    const signature = singleHeader(request, 'webhook-signature');
    const subscription = singleHeader(request, 'x-mcp-subscription-id');
    if (!id || !/^[A-Za-z0-9_-]+$/.test(id) || !timestamp || !/^(0|[1-9]\d*)$/.test(timestamp) || !signature || !subscription) {
      reply(400);
      return;
    }
    if (route.pending >= this.options.maxPendingDeliveries) { reply(503); return; }
    if (route.pending++ === 0) {
      const idle = Promise.withResolvers<void>();
      route.idle = idle.promise;
      route.pendingDone = idle.resolve;
    }
    try {
      const chunks: Buffer[] = [];
      let bytes = 0;
      for await (const chunk of request.iterator({destroyOnReturn: false})) {
        bytes += chunk.length;
        if (bytes > this.options.maxBodyBytes) { reply(413); return; }
        chunks.push(chunk);
      }
      const raw = Buffer.concat(chunks);
      if (!isUtf8(raw)) { reply(400); return; }
      if (!verifyWithAny(route.verifiers, raw, {'webhook-id': id, 'webhook-timestamp': timestamp, 'webhook-signature': signature})) {
        reply(401);
        return;
      }
      let body;
      try {
        const parsed: unknown = JSON.parse(raw.toString('utf8'));
        const type = typeof parsed === 'object' && parsed !== null && 'type' in parsed ? (parsed as {type?: unknown}).type : undefined;
        body = type === 'verification' || type === 'gap' || type === 'terminated' ? control.parse(parsed) : occurrence.parse(parsed);
      } catch { reply(400); return; }
      if (route.closed || route.draining) {
        reply(this.tombstones.has(pathname) ? 410 : 404);
        return;
      }
      if (route.id !== undefined && route.id !== subscription) { reply(403); return; }
      if ('type' in body && body.type === 'verification') { reply(200, JSON.stringify({challenge: body.challenge})); return; }
      if (!route.id) { reply(503); return; }
      const delivery = body;
      const operation = route.tail.then(async () => {
        if (route.closed) throw new EventsClientError(ErrorCode.Closed, 'Webhook registration is closed');
        const now = Date.now();
        for (const [key, receivedAt] of route.deliveries) {
          if (now - receivedAt >= this.options.deduplicationTtlMs) route.deliveries.delete(key);
        }
        if (route.deliveries.has(id)) return;
        await route.accept(delivery);
        route.deliveries.set(id, Date.now());
        if (route.deliveries.size > this.options.maxTrackedDeliveries) route.deliveries.delete(route.deliveries.keys().next().value!);
      });
      route.tail = operation.catch(() => {});
      await operation;
      reply(204);
    } finally {
      if (--route.pending === 0) {
        route.pendingDone?.();
        route.pendingDone = undefined;
      }
    }
  }

  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.closed = true;
    const routes = [...this.routes.values()];
    for (const route of routes) route.closed = true;
    this.routes.clear();
    this.tombstones.clear();
    this.closing = (async () => {
      await this.starting?.catch(() => {});
      const server = this.server;
      this.server = undefined;
      const stopped = server ? new Promise<void>((resolve, reject) => {
        server.close(error => error ? reject(error) : resolve());
        server.closeAllConnections();
      }) : Promise.resolve();
      await Promise.all([stopped, ...routes.map(route => route.tail)]);
      if (this.serverError) throw this.serverError;
    })();
    return this.closing;
  }
}
