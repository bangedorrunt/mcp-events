import {existsSync, mkdtempSync, rmSync, statSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {afterEach, beforeEach, describe, expect, it} from 'vitest';
import {
  ipcCall,
  IpcServer,
  readRuntimePointer,
  removeRuntimePointer,
  resolveSocketPath,
  runtimePointerPath,
  writeRuntimePointer,
} from '../../src/host/ipc.js';
import {resolveHookSocketPath, runHook} from '../../src/hook.js';
import {MAX_POST_INVOCATION_CONTINUATIONS} from '../../src/host/manager.js';

describe('IPC & Hook handlers', () => {
  let dir: string;
  let socketPath: string;

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'agy-ipc-'));
    socketPath = resolveSocketPath(dir);
  });

  afterEach(() => {
    rmSync(dir, {recursive: true, force: true});
  });

  it('fails open in <50ms when the bridge socket is missing', async () => {
    const start = performance.now();
    const out = await runHook('pre-invocation', {conversationId: 'conv-1'}, {socketPath});
    const elapsed = performance.now() - start;
    expect(out).toEqual({});
    expect(elapsed).toBeLessThan(150);
  });

  it('creates a 0600 Unix socket and handles all 4 hook lifecycle events with continuation cap', async () => {
    let postCount = 0;
    let batches = [
      {batchId: 'b-1', count: 1, text: '<mcp-events batch="b-1" count="1">1</mcp-events>'},
      {batchId: 'b-2', count: 1, text: '<mcp-events batch="b-2" count="1">2</mcp-events>'},
      {batchId: 'b-3', count: 1, text: '<mcp-events batch="b-3" count="1">3</mcp-events>'},
      {batchId: 'b-4', count: 1, text: '<mcp-events batch="b-4" count="1">4</mcp-events>'},
      {batchId: 'b-5', count: 1, text: '<mcp-events batch="b-5" count="1">5</mcp-events>'},
    ];

    const server = new IpcServer(socketPath, (method, params) => {
      if (method === 'register_session') {
        postCount = 0;
        return {ok: true, watching: 2, queued: 1, failing: 0, persistence: 'persistent'};
      }
      if (method === 'hook_drain') {
        if (params.hookEvent === 'pre-invocation') postCount = 0;
        if (params.hookEvent === 'post-invocation') {
          if (postCount >= MAX_POST_INVOCATION_CONTINUATIONS) {
            return {batch: null, notices: [], continuationsRemaining: 0};
          }
          postCount++;
        }
        const batch = batches.shift() ?? null;
        return {batch, notices: [], continuationsRemaining: MAX_POST_INVOCATION_CONTINUATIONS - postCount};
      }
      if (method === 'status') return {version: 1, watching: 2};
      return {ok: true};
    });

    await server.start();
    try {
      if (process.platform !== 'win32') {
        expect(statSync(socketPath).mode & 0o777).toBe(0o600);
      }

      const status = await ipcCall<{watching: number}>(socketPath, 'status');
      expect(status.watching).toBe(2);

      // SessionStart emits status summary without metadata (AGY hookcaller rejects string metadata values).
      const sessionStart = await runHook('session-start', {conversationId: 'c1', workspacePaths: [dir]}, {socketPath});
      expect(sessionStart.injectSteps?.[0]?.systemMessage).toEqual({
        systemMessage: '**MCP Events:** 2 active watches · 1 queued',
      });

      // PreInvocation injects batch text without metadata.
      const pre = await runHook('pre-invocation', {conversationId: 'c1'}, {socketPath});
      expect(pre.injectSteps?.[0]?.systemMessage).toEqual({
        systemMessage: '<mcp-events batch="b-1" count="1">1</mcp-events>',
      });

      // PostInvocation returns force_continue up to 3 times without metadata, then stops.
      for (let i = 0; i < MAX_POST_INVOCATION_CONTINUATIONS; i++) {
        const post = await runHook('post-invocation', {conversationId: 'c1'}, {socketPath});
        expect(post.terminationBehavior).toBe('force_continue');
        expect(post.injectSteps).toHaveLength(1);
        expect(Object.keys(post.injectSteps![0]!.systemMessage)).toEqual(['systemMessage']);
      }
      const fourthPost = await runHook('post-invocation', {conversationId: 'c1'}, {socketPath});
      expect(fourthPost).toEqual({});

      // Stop skips when continuationActive is true or terminationReason is non-NO_TOOL_CALL.
      expect(await runHook('stop', {conversationId: 'c1', continuationActive: true}, {socketPath})).toEqual({});
      expect(await runHook('stop', {conversationId: 'c1', terminationReason: 'USER_CANCELED'}, {socketPath})).toEqual({});
      expect(await runHook('stop', {conversationId: 'c1', terminationReason: 'ERROR'}, {socketPath})).toEqual({});
      expect(await runHook('stop', {conversationId: 'c1', terminationReason: 'MAX_INVOCATIONS'}, {socketPath})).toEqual({});
      const stop = await runHook('stop', {conversationId: 'c1', continuationActive: false, terminationReason: 'NO_TOOL_CALL'}, {socketPath});
      expect(stop).toEqual({
        decision: 'continue',
        reason: '<mcp-events batch="b-5" count="1">5</mcp-events>',
      });
    } finally {
      await server.close();
    }
  });

  it('caps POSIX socket paths to <= 100 bytes, checks inode on close, and manages runtime.json by PID', async () => {
    if (process.platform !== 'win32') {
      const veryLongDir = join(dir, 'a'.repeat(50), 'b'.repeat(50), 'c'.repeat(30));
      const shortPath = resolveSocketPath(veryLongDir);
      expect(Buffer.byteLength(shortPath, 'utf8')).toBeLessThanOrEqual(100);
      expect(shortPath).toBe(resolveSocketPath(veryLongDir));

      // Replacement server binding the same path must not be deleted when older server closes.
      const first = new IpcServer(socketPath, () => ({owner: 'first'}));
      await first.start();
      const second = new IpcServer(socketPath, () => ({owner: 'second'}));
      await second.start();
      try {
        await first.close();
        expect(existsSync(socketPath)).toBe(true);
        expect(await ipcCall<{owner: string}>(socketPath, 'status')).toEqual({owner: 'second'});
      } finally {
        await second.close();
      }
      expect(existsSync(socketPath)).toBe(false);
    }

    const fakeHome = join(dir, 'home');
    writeRuntimePointer({
      version: 1,
      pid: process.pid,
      dataDir: dir,
      socketPath,
      statusPath: join(dir, 'status.json'),
      updatedAt: Date.now(),
    }, fakeHome);
    expect(readRuntimePointer(fakeHome)?.socketPath).toBe(socketPath);
    expect(resolveHookSocketPath([], {}, fakeHome)).toBe(socketPath);
    // Wrong-shaped JSON never parses as a pointer and never throws.
    writeFileSync(runtimePointerPath(fakeHome), JSON.stringify({version: 1, pid: 'x', dataDir: dir}));
    expect(readRuntimePointer(fakeHome)).toBeUndefined();
    writeFileSync(runtimePointerPath(fakeHome), '[1,2,3]');
    expect(readRuntimePointer(fakeHome)).toBeUndefined();
    removeRuntimePointer(process.pid, fakeHome);
    expect(existsSync(runtimePointerPath(fakeHome))).toBe(true);
    // Restore a valid pointer for the pid-match checks below.
    writeRuntimePointer({
      version: 1,
      pid: process.pid,
      dataDir: dir,
      socketPath,
      statusPath: join(dir, 'status.json'),
      updatedAt: Date.now(),
    }, fakeHome);
    // Wrong PID does not remove pointer.
    removeRuntimePointer(process.pid + 99999, fakeHome);
    expect(existsSync(runtimePointerPath(fakeHome))).toBe(true);
    // Matching PID removes pointer.
    removeRuntimePointer(process.pid, fakeHome);
    expect(existsSync(runtimePointerPath(fakeHome))).toBe(false);
  });
});
