import {mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {describe, expect, it, vi} from 'vitest';
import {writeRuntimePointer} from '../../src/host/ipc.js';
import {checkConversationIdle, relayOnce, resolveRelaySocketPath, runRelayLoop, type RelayNextResult} from '../../src/relay.js';

describe('relay', () => {
  it('checks ConversationService/GetConversation when LS env vars are present', async () => {
    const fetchMock = vi.fn(async () => new Response(
      JSON.stringify({id: 'conv-1', state: {runState: 'RUN_STATE_IDLE'}}),
      {status: 200, headers: {'content-type': 'application/json'}},
    ));
    const idle = await checkConversationIdle('conv-1', {
      ANTIGRAVITY_LS_ADDRESS: '127.0.0.1:5387',
      ANTIGRAVITY_CSRF_TOKEN: 'csrf-token',
    }, fetchMock as unknown as typeof fetch);
    expect(idle).toBe(true);
    expect(fetchMock).toHaveBeenCalledWith(
      'http://127.0.0.1:5387/product.v1.ConversationService/GetConversation',
      expect.objectContaining({
        method: 'POST',
        headers: expect.objectContaining({
          'Connect-Protocol-Version': '1',
          'x-antigravity-csrf-token': 'csrf-token',
        }),
      }),
    );

    const runningFetch = vi.fn(async () => new Response(
      JSON.stringify({id: 'conv-1', state: {runState: 'RUN_STATE_RUNNING'}}),
      {status: 200},
    ));
    const isRunningIdle = await checkConversationIdle('conv-1', {
      ANTIGRAVITY_LS_ADDRESS: '127.0.0.1:5387',
      ANTIGRAVITY_CSRF_TOKEN: 'csrf-token',
    }, runningFetch as unknown as typeof fetch);
    expect(isRunningIdle).toBe(false);

    // Without LS env vars, assumes idle.
    expect(await checkConversationIdle('conv-1', {})).toBe(true);
  });

  it('delivers via agentapi when idle and acks delivered=true', async () => {
    const calls: Array<{method: string; params: Record<string, unknown>}> = [];
    const callIpc = vi.fn(async (_sock: string, method: 'relay_next' | 'relay_ack', params: Record<string, unknown>) => {
      calls.push({method, params});
      if (method === 'relay_next') {
        return {
          conversationId: 'conv-42',
          batch: {batchId: 'b-1', count: 1, text: '<mcp-events>hi</mcp-events>'},
          notices: [],
        } satisfies RelayNextResult;
      }
      return {ok: true};
    });
    const execAgentApi = vi.fn(async () => true);
    const fetchImpl = vi.fn(async () => new Response(JSON.stringify({state: {runState: 'RUN_STATE_IDLE'}}), {status: 200}));

    const outcome = await relayOnce({
      socketPath: '/tmp/fake.sock',
      env: {
        ANTIGRAVITY_LS_ADDRESS: '127.0.0.1:5387',
        ANTIGRAVITY_CSRF_TOKEN: 'secret',
        ANTIGRAVITY_AGENTAPI_EXE: '/bin/agentapi',
      },
      callIpc: callIpc as never,
      fetchImpl: fetchImpl as unknown as typeof fetch,
      execAgentApi,
    });

    expect(outcome).toBe('delivered');
    expect(execAgentApi).toHaveBeenCalledWith(
      '/bin/agentapi',
      ['send-message', '--title=MCP Events', 'conv-42', '<mcp-events>hi</mcp-events>'],
      undefined,
    );
    expect(calls[1]).toEqual({
      method: 'relay_ack',
      params: {conversationId: 'conv-42', batchId: 'b-1', delivered: true},
    });
  });

  it('defers and releases batch when conversation is running', async () => {
    const ackParams: Record<string, unknown>[] = [];
    const callIpc = vi.fn(async (_sock: string, method: 'relay_next' | 'relay_ack', params: Record<string, unknown>) => {
      if (method === 'relay_next') {
        return {
          conversationId: 'conv-42',
          batch: {batchId: 'b-2', count: 1, text: '<mcp-events>hi</mcp-events>'},
          notices: [],
        };
      }
      ackParams.push(params);
      return {ok: true};
    });
    const execAgentApi = vi.fn(async () => true);
    const fetchImpl = vi.fn(async () => new Response(JSON.stringify({state: {runState: 'RUN_STATE_RUNNING'}}), {status: 200}));

    const outcome = await relayOnce({
      socketPath: '/tmp/fake.sock',
      env: {
        ANTIGRAVITY_LS_ADDRESS: '127.0.0.1:5387',
        ANTIGRAVITY_CSRF_TOKEN: 'secret',
      },
      callIpc: callIpc as never,
      fetchImpl: fetchImpl as unknown as typeof fetch,
      execAgentApi,
    });

    expect(outcome).toBe('deferred');
    expect(execAgentApi).not.toHaveBeenCalled();
    expect(ackParams[0]).toEqual({conversationId: 'conv-42', batchId: 'b-2', delivered: false});
  });

  it('releases batch when agentapi fails', async () => {
    const ackParams: Record<string, unknown>[] = [];
    const callIpc = vi.fn(async (_sock: string, method: 'relay_next' | 'relay_ack', params: Record<string, unknown>) => {
      if (method === 'relay_next') {
        return {
          conversationId: 'conv-42',
          batch: {batchId: 'b-3', count: 1, text: '<mcp-events>hi</mcp-events>'},
          notices: [],
        };
      }
      ackParams.push(params);
      return {ok: true};
    });
    const execAgentApi = vi.fn(async () => false);

    const outcome = await relayOnce({
      socketPath: '/tmp/fake.sock',
      env: {},
      callIpc: callIpc as never,
      execAgentApi,
    });

    expect(outcome).toBe('failed');
    expect(ackParams[0]).toEqual({conversationId: 'conv-42', batchId: 'b-3', delivered: false});
  });

  it('discovers socketPath from live runtime.json and re-resolves on reconnect', async () => {
    const fakeHome = mkdtempSync(join(tmpdir(), 'agy-rl-'));
    try {
      const targetSock = join(fakeHome, 'plugin-data', 'bridge.sock');
      writeRuntimePointer({
        version: 1,
        pid: process.pid,
        dataDir: join(fakeHome, 'plugin-data'),
        socketPath: targetSock,
        statusPath: join(fakeHome, 'plugin-data', 'status.json'),
        updatedAt: Date.now(),
      }, fakeHome);

      expect(resolveRelaySocketPath([], {}, fakeHome)).toBe(targetSock);
      expect(resolveRelaySocketPath([], {}, fakeHome, () => false)).not.toBe(targetSock);

      const seenSockets: string[] = [];
      let currentSock = '/tmp/sock-a';
      const controller = new AbortController();
      await runRelayLoop({
        resolveSocketPath: () => currentSock,
        callIpc: (async (sock: string) => {
          seenSockets.push(sock);
          if (seenSockets.length === 1) {
            currentSock = '/tmp/sock-b';
            return {batch: null, notices: []};
          }
          controller.abort();
          return {batch: null, notices: []};
        }) as never,
      }, controller.signal);
      expect(seenSockets).toEqual(['/tmp/sock-a', '/tmp/sock-b']);
    } finally {
      rmSync(fakeHome, {recursive: true, force: true});
    }
  });
});
