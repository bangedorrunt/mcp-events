import {randomUUID} from 'node:crypto';
import {mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {createServer as createHttpServer, request, type IncomingHttpHeaders, type IncomingMessage, type Server, type ServerResponse} from 'node:http';
import {createServer as createHttpsServer} from 'node:https';
import {join} from 'node:path';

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

function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'EPERM';
  }
}

/**
 * Lets concurrent sessions share one configured webhook host and port. Each session runs
 * its receiver on a private loopback port registered under `options.registry`; the current
 * port holder relays deliveries to peers until one answers with a non-404 status, and
 * standbys retry binding to take over on holder exit.
 */
export class WebhookHub {
  private server: Server | undefined;
  private retry?: NodeJS.Timeout;
  private entry?: string;
  private starting?: Promise<void>;
  private closed = false;

  constructor(private readonly options: HubOptions) {}

  get holding() { return this.server !== undefined; }
  get address() {
    const bound = this.server?.address();
    const port = typeof bound === 'object' && bound ? bound.port : this.options.port;
    return `${this.options.host}:${port}`;
  }

  start(innerPort: number): Promise<void> {
    if (this.closed) return Promise.resolve();
    if (this.starting) return this.starting;
    if (this.entry) return Promise.resolve();
    mkdirSync(this.options.registry, {recursive: true, mode: 0o700});
    this.entry = join(this.options.registry, `${process.pid}-${randomUUID()}.json`);
    writeFileSync(this.entry, JSON.stringify({pid: process.pid, port: innerPort}), {mode: 0o600});
    this.starting = this.bind(true);
    return this.starting;
  }

  private bind(initial: boolean): Promise<void> {
    if (this.closed) return Promise.resolve();
    return new Promise<void>((resolve, reject) => {
      let settled = false;
      const finish = (error?: Error) => {
        if (settled) return;
        settled = true;
        if (error) reject(error);
        else resolve();
      };
      const handler = (req: IncomingMessage, res: ServerResponse) => void this.relay(req, res).catch(() => {
        if (!res.headersSent) res.writeHead(502);
        res.end();
      });
      const server = this.options.tls ? createHttpsServer(this.options.tls, handler) : createHttpServer(handler);
      server.once('error', error => {
        const code = (error as NodeJS.ErrnoException).code;
        if (code !== 'EADDRINUSE') {
          this.options.log?.(`Webhook port ${this.address} failed: ${error.message}`);
        }
        if (!this.closed) {
          this.retry = setTimeout(() => { void this.bind(false); }, this.options.retryMs ?? 2000);
          this.retry.unref();
        }
        if (initial && code !== 'EADDRINUSE') finish(error);
        else finish();
      });
      server.listen(this.options.port, this.options.host, () => {
        if (this.closed) { server.close(); finish(); return; }
        this.server = server;
        this.options.log?.(`Holding webhook port ${this.address} for this machine's sessions.`);
        finish();
      });
    });
  }

  private peers(): number[] {
    const ports: number[] = [];
    let names: string[] = [];
    try { names = readdirSync(this.options.registry); } catch { return ports; }
    for (const name of names) {
      const path = join(this.options.registry, name);
      try {
        const {pid, port} = JSON.parse(readFileSync(path, 'utf8')) as {pid: number; port: number};
        if (typeof pid === 'number' && typeof port === 'number' && isProcessAlive(pid)) ports.push(port);
        else rmSync(path, {force: true});
      } catch {
        rmSync(path, {force: true});
      }
    }
    return ports;
  }

  private async relay(req: IncomingMessage, res: ServerResponse) {
    const chunks: Buffer[] = [];
    let bytes = 0;
    for await (const chunk of req) {
      bytes += (chunk as Buffer).length;
      if (bytes > this.options.maxBodyBytes) { res.writeHead(413, {connection: 'close'}); res.end(); return; }
      chunks.push(chunk as Buffer);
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
    if (server) {
      await new Promise<void>(resolve => {
        server.close(() => resolve());
        server.closeAllConnections();
      });
    }
  }
}

const HOP_HEADERS = new Set(['connection', 'keep-alive', 'transfer-encoding', 'content-length', 'upgrade']);

function endToEnd(headers: IncomingHttpHeaders): IncomingHttpHeaders {
  return Object.fromEntries(Object.entries(headers).filter(([name]) => !HOP_HEADERS.has(name)));
}

function forward(port: number, req: IncomingMessage, body: Buffer): Promise<Answer> {
  return new Promise((resolve, reject) => {
    const outgoing = request({
      host: '127.0.0.1',
      port,
      method: req.method,
      path: req.url,
      headers: {...endToEnd(req.headers), 'content-length': String(body.length)},
    }, incoming => {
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
