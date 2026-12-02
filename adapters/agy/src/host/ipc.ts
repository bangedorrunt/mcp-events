import {createHash, randomUUID} from 'node:crypto';
import {chmodSync, existsSync, lstatSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync} from 'node:fs';
import {createConnection, createServer, type Server, type Socket} from 'node:net';
import {homedir, tmpdir} from 'node:os';
import {dirname, join, resolve} from 'node:path';
import {z} from 'zod';

export type IpcMethod =
  | 'register_session'
  | 'hook_drain'
  | 'relay_next'
  | 'relay_ack'
  | 'status'
  | 'reload';

export type IpcRequest = {
  id: string;
  method: IpcMethod;
  params?: Record<string, unknown>;
};

export type IpcResponse =
  | {id: string; ok: true; result: unknown}
  | {id: string; ok: false; error: string};

export type IpcHandler = (
  method: IpcMethod,
  params: Record<string, unknown>,
  signal: AbortSignal,
) => Promise<unknown> | unknown;

export type RuntimePointer = {
  version: 1;
  pid: number;
  dataDir: string;
  socketPath: string;
  statusPath: string;
  updatedAt: number;
};

const runtimePointerSchema = z.strictObject({
  version: z.literal(1),
  pid: z.number().int(),
  dataDir: z.string().min(1),
  socketPath: z.string().min(1),
  statusPath: z.string().min(1),
  updatedAt: z.number(),
});

const runtimePidSchema = z.object({pid: z.number().int()});

const ipcResponseSchema = z.union([
  z.strictObject({id: z.string(), ok: z.literal(true), result: z.unknown()}),
  z.strictObject({id: z.string(), ok: z.literal(false), error: z.string()}),
]);

const MAX_LINE_BYTES = 4 * 1024 * 1024;
const MAX_UNIX_SOCKET_BYTES = 90;
const VALID_METHODS = new Set<string>(['register_session', 'hook_drain', 'relay_next', 'relay_ack', 'status', 'reload']);

export function isProcessAlive(pid: number): boolean {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'EPERM';
  }
}

export function runtimePointerPath(homeDir = homedir()): string {
  return join(homeDir, '.gemini', 'config', 'mcp-events', 'runtime.json');
}

export function writeRuntimePointer(pointer: RuntimePointer, homeDir = homedir()): void {
  try {
    const target = runtimePointerPath(homeDir);
    mkdirSync(dirname(target), {recursive: true, mode: 0o700});
    const tmp = `${target}.${process.pid}.${randomUUID()}.tmp`;
    writeFileSync(tmp, `${JSON.stringify(pointer)}\n`, {mode: 0o600});
    renameSync(tmp, target);
  } catch {
    // Best-effort runtime pointer discovery must never crash the bridge.
  }
}

export function readRuntimePointer(
  homeDir = homedir(),
  checkPid: (pid: number) => boolean = isProcessAlive,
): RuntimePointer | undefined {
  try {
    const raw = readFileSync(runtimePointerPath(homeDir), 'utf8');
    const parsed = runtimePointerSchema.safeParse(JSON.parse(raw));
    if (!parsed.success || !checkPid(parsed.data.pid)) return undefined;
    return parsed.data;
  } catch {
    return undefined;
  }
}

export function removeRuntimePointer(pid: number, homeDir = homedir()): void {
  try {
    const target = runtimePointerPath(homeDir);
    const raw = readFileSync(target, 'utf8');
    const parsed = runtimePidSchema.safeParse(JSON.parse(raw));
    if (parsed.success && parsed.data.pid === pid) {
      rmSync(target, {force: true});
    }
  } catch {
    // Ignore missing or unreadable runtime pointer on shutdown.
  }
}

export function resolveSocketPath(dataDir: string, tempRoot = tmpdir()): string {
  const resolved = resolve(dataDir);
  const digest = createHash('sha256').update(resolved).digest('hex').slice(0, 16);
  if (process.platform === 'win32') {
    return `\\\\.\\pipe\\agy-mcp-events-${digest}`;
  }
  const direct = join(resolved, 'bridge.sock');
  if (Buffer.byteLength(direct, 'utf8') <= MAX_UNIX_SOCKET_BYTES) return direct;
  const inTemp = join(tempRoot, `agy-mcp-events-${digest}.sock`);
  if (Buffer.byteLength(inTemp, 'utf8') <= MAX_UNIX_SOCKET_BYTES) return inTemp;
  return `/tmp/agy-mcp-events-${digest}.sock`;
}

function unlinkSocketIfPosix(socketPath: string, expectedIno?: number) {
  if (process.platform === 'win32') return;
  try {
    if (expectedIno !== undefined) {
      if (lstatSync(socketPath).ino !== expectedIno) return;
    }
    rmSync(socketPath, {force: true});
  } catch {
    // Ignore stale socket cleanup failures.
  }
}

export class IpcServer {
  private server: Server | undefined;
  private readonly sockets = new Set<Socket>();
  private boundIno: number | undefined;
  private closed = false;

  constructor(
    readonly socketPath: string,
    private readonly handler: IpcHandler,
    private readonly log?: (text: string) => void,
  ) {}

  async start(): Promise<void> {
    if (this.closed || this.server) return;
    const isPosix = process.platform !== 'win32';
    let listenPath = this.socketPath;
    if (isPosix) {
      mkdirSync(dirname(this.socketPath), {recursive: true, mode: 0o700});
      listenPath = `${this.socketPath}.${randomUUID().slice(0, 8)}`;
      unlinkSocketIfPosix(listenPath);
    }

    const server = createServer(socket => this.handleConnection(socket));
    this.server = server;

    await new Promise<void>((resolveListen, rejectListen) => {
      server.once('error', rejectListen);
      server.listen(listenPath, () => {
        server.off('error', rejectListen);
        if (isPosix) {
          try {
            chmodSync(listenPath, 0o600);
            renameSync(listenPath, this.socketPath);
            this.boundIno = lstatSync(this.socketPath).ino;
          } catch (error) {
            unlinkSocketIfPosix(listenPath);
            rejectListen(error as Error);
            return;
          }
        }
        resolveListen();
      });
    });

    server.on('error', error => {
      if (!this.closed) this.log?.(`IPC server error: ${error.message}`);
    });
  }

  private handleConnection(socket: Socket) {
    this.sockets.add(socket);
    const controller = new AbortController();
    let buffer = '';

    const cleanup = () => {
      controller.abort();
      this.sockets.delete(socket);
    };
    socket.on('close', cleanup);
    socket.on('error', cleanup);

    const writeResponse = (response: IpcResponse) => {
      if (socket.destroyed || !socket.writable) return;
      socket.write(`${JSON.stringify(response)}\n`);
    };

    const dispatch = async (line: string) => {
      let parsed: unknown;
      try {
        parsed = JSON.parse(line);
      } catch {
        writeResponse({id: '', ok: false, error: 'Invalid JSON request'});
        return;
      }
      if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
        writeResponse({id: '', ok: false, error: 'Request must be a JSON object'});
        return;
      }
      const record = parsed as Record<string, unknown>;
      const id = typeof record.id === 'string' ? record.id : '';
      const method = record.method;
      if (typeof method !== 'string' || !VALID_METHODS.has(method)) {
        writeResponse({id, ok: false, error: `Unknown IPC method: ${String(method)}`});
        return;
      }
      const params = typeof record.params === 'object' && record.params !== null && !Array.isArray(record.params)
        ? record.params as Record<string, unknown>
        : {};
      try {
        const result = await this.handler(method as IpcMethod, params, controller.signal);
        writeResponse({id, ok: true, result});
      } catch (error) {
        writeResponse({id, ok: false, error: error instanceof Error ? error.message : 'IPC request failed'});
      }
    };

    socket.on('data', chunk => {
      buffer += chunk.toString('utf8');
      if (Buffer.byteLength(buffer, 'utf8') > MAX_LINE_BYTES) {
        writeResponse({id: '', ok: false, error: 'IPC message exceeds maximum size'});
        socket.destroy();
        return;
      }
      let newlineIndex = buffer.indexOf('\n');
      while (newlineIndex !== -1) {
        const line = buffer.slice(0, newlineIndex).trim();
        buffer = buffer.slice(newlineIndex + 1);
        if (line) void dispatch(line);
        newlineIndex = buffer.indexOf('\n');
      }
    });
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    for (const socket of this.sockets) socket.destroy();
    this.sockets.clear();
    const server = this.server;
    this.server = undefined;
    if (server) {
      await new Promise<void>(resolveClose => server.close(() => resolveClose()));
    }
    if (this.boundIno !== undefined) {
      unlinkSocketIfPosix(this.socketPath, this.boundIno);
      this.boundIno = undefined;
    }
  }
}

export type IpcCallOptions = {
  timeoutMs?: number;
  signal?: AbortSignal;
};

export function ipcCall<T = unknown>(
  socketPath: string,
  method: IpcMethod,
  params: Record<string, unknown> = {},
  options: IpcCallOptions = {},
): Promise<T> {
  const timeoutMs = options.timeoutMs ?? 3000;
  if (process.platform !== 'win32' && !existsSync(socketPath)) {
    return Promise.reject(new Error(`IPC socket not found: ${socketPath}`));
  }
  if (options.signal?.aborted) {
    return Promise.reject(new Error('IPC call aborted'));
  }

  return new Promise<T>((resolveCall, rejectCall) => {
    const id = randomUUID();
    const socket = createConnection(socketPath);
    let settled = false;
    let buffer = '';

    const finish = (err?: Error, value?: T) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      options.signal?.removeEventListener('abort', onAbort);
      socket.destroy();
      if (err) rejectCall(err);
      else resolveCall(value as T);
    };

    const onAbort = () => finish(new Error('IPC call aborted'));
    options.signal?.addEventListener('abort', onAbort, {once: true});

    const timer = setTimeout(() => finish(new Error(`IPC call ${method} timed out after ${timeoutMs}ms`)), timeoutMs);
    timer.unref();

    socket.once('connect', () => {
      const request: IpcRequest = {id, method, params};
      socket.write(`${JSON.stringify(request)}\n`);
    });

    socket.on('data', chunk => {
      buffer += chunk.toString('utf8');
      if (Buffer.byteLength(buffer, 'utf8') > MAX_LINE_BYTES) {
        finish(new Error('IPC response exceeds maximum size'));
        return;
      }
      const newlineIndex = buffer.indexOf('\n');
      if (newlineIndex === -1) return;
      const line = buffer.slice(0, newlineIndex).trim();
      try {
        const response = ipcResponseSchema.safeParse(JSON.parse(line));
        if (!response.success) finish(new Error('Invalid IPC JSON response'));
        else if (response.data.ok) finish(undefined, response.data.result as T);
        else finish(new Error(response.data.error));
      } catch {
        finish(new Error('Invalid IPC JSON response'));
      }
    });

    socket.once('error', error => finish(error));
    socket.once('end', () => finish(new Error('IPC connection closed before response')));
  });
}
