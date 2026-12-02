import {randomUUID} from 'node:crypto';
import {mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {createServer as createHttpServer, request, type IncomingHttpHeaders, type IncomingMessage, type Server, type ServerResponse} from 'node:http';
import {createServer as createHttpsServer} from 'node:https';
import {join} from 'node:path';
import {z} from 'zod';

export type HubOptions = {
  host: string;
  port: number;
  tls?: {key: string; cert: string};
  maxBodyBytes: number;
  registry: string;
  retryMs?: number;
  log?: (text: string) => void;
};

type Answer = {status: number; headers: IncomingHttpHeaders; body: Buffer};

const registryEntry = z.object({pid: z.int().positive(), port: z.int().min(1).max(65535)});
const REQUEST_TIMEOUT_MS = 10_000;

function errorCode(error: unknown): string | undefined {
  return error instanceof Error && 'code' in error && typeof error.code === 'string' ? error.code : undefined;
}

function alive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return errorCode(error) === 'EPERM';
  }
}

/**
 * Lets several Claude Code sessions share one webhook address. Each bridge runs its
 * receiver on a private loopback port and lists that port in a registry folder. The
 * bridge that holds the configured port relays each delivery to the peer whose
 * receiver knows the route; the others retry the port and take over when it frees.
 */
export class WebhookHub {
  private server?: Server | undefined;
  private retry?: NodeJS.Timeout;
  private entry?: string;
  private closed = false;

  constructor(private readonly options: HubOptions) {}

  get holding() { return this.server !== undefined; }
  get address() { return `${this.options.host}:${this.options.port}`; }

  start(innerPort: number) {
    if (this.closed || this.entry) return;
    mkdirSync(this.options.registry, {recursive: true});
    this.entry = join(this.options.registry, `${process.pid}-${randomUUID()}.json`);
    writeFileSync(this.entry, JSON.stringify({pid: process.pid, port: innerPort}));
    this.bind();
  }

  private bind() {
    if (this.closed) return;
    const handler = (req: IncomingMessage, res: ServerResponse) => void this.relay(req, res).catch(() => {
      if (!res.headersSent) res.writeHead(502);
      res.end();
    });
    const server = this.options.tls ? createHttpsServer(this.options.tls, handler) : createHttpServer(handler);
    server.requestTimeout = REQUEST_TIMEOUT_MS;
    server.headersTimeout = REQUEST_TIMEOUT_MS;
    server.once('error', error => {
      if (errorCode(error) !== 'EADDRINUSE') this.options.log?.(`Webhook port ${this.address} failed: ${error.message}`);
      this.retry = setTimeout(() => this.bind(), this.options.retryMs ?? 2000);
      this.retry.unref();
    });
    server.listen(this.options.port, this.options.host, () => {
      if (this.closed) { server.close(); return; }
      this.server = server;
      this.options.log?.(`Holding webhook port ${this.address} for this machine's sessions.`);
    });
  }

  private peers(): number[] {
    const ports: number[] = [];
    let names: string[] = [];
    try { names = readdirSync(this.options.registry); } catch { return ports; }
    for (const name of names) {
      const path = join(this.options.registry, name);
      let parsed: unknown;
      try { parsed = JSON.parse(readFileSync(path, 'utf8')); } catch { parsed = undefined; }
      const entry = registryEntry.safeParse(parsed);
      if (entry.success && alive(entry.data.pid)) ports.push(entry.data.port);
      else rmSync(path, {force: true});
    }
    return ports;
  }

  private async relay(req: IncomingMessage, res: ServerResponse) {
    const chunks: Buffer[] = [];
    let bytes = 0;
    for await (const chunk of req) {
      const bytesOf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk));
      bytes += bytesOf.length;
      if (bytes > this.options.maxBodyBytes) { res.writeHead(413, {connection: 'close'}); res.end(); return; }
      chunks.push(bytesOf);
    }
    const body = Buffer.concat(chunks);
    for (const port of this.peers()) {
      const answer = await forward(port, req, body).catch(() => undefined);
      if (answer && answer.status !== 404) {
        res.writeHead(answer.status, answer.headers);
        res.end(answer.body);
        return;
      }
    }
    res.writeHead(404, {connection: 'close'});
    res.end();
  }

  async close() {
    this.closed = true;
    clearTimeout(this.retry);
    if (this.entry) rmSync(this.entry, {force: true});
    const server = this.server;
    this.server = undefined;
    if (server) await new Promise<void>(resolve => server.close(() => resolve()));
  }
}

const HOP_HEADERS = new Set(['connection', 'keep-alive', 'transfer-encoding', 'content-length', 'upgrade']);

function endToEnd(headers: IncomingHttpHeaders): IncomingHttpHeaders {
  return Object.fromEntries(Object.entries(headers).filter(([name]) => !HOP_HEADERS.has(name)));
}

function forward(port: number, req: IncomingMessage, body: Buffer): Promise<Answer> {
  return new Promise((resolve, reject) => {
    const outgoing = request({host: '127.0.0.1', port, method: req.method, path: req.url, headers: {...endToEnd(req.headers), 'content-length': String(body.length)}}, incoming => {
      const chunks: Buffer[] = [];
      incoming.on('data', chunk => chunks.push(chunk));
      incoming.on('end', () => resolve({status: incoming.statusCode ?? 502, headers: endToEnd(incoming.headers), body: Buffer.concat(chunks)}));
      incoming.on('error', reject);
    });
    outgoing.setTimeout(10_000, () => outgoing.destroy(new Error('Webhook relay timed out')));
    outgoing.on('error', reject);
    outgoing.end(body);
  });
}
