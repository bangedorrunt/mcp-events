import {expect, test} from 'claude-code/testing'

const SERVER = 'plugin:mcp-events:events'
const typed = {origin: {kind: 'composer'}, presentation: {isFullscreen: false, columns: 80}} as const

test('/mcp-events forwards to the bridge control tool', async ($, on) => {
  const calls: unknown[] = []
  on('mcp.connect', () => ({value: {isConnected: true, server: SERVER}}))
  on('mcp.call', (_, e) => {
    calls.push(e)
    return {value: {content: [{type: 'text', text: 'MCP Events: persistent state, lease delivery; 1 running watch(es); 0 pending observation(s).'}], isError: false}}
  })

  const {text} = await $.command.run({...typed, command: 'mcp-events', args: 'stop harbor-alerts'})

  expect(text).toContain('1 running watch')
  expect(calls).toEqual([expect.objectContaining({server: SERVER, tool: 'control', args: {action: 'stop', id: 'harbor-alerts'}})])
})

test('/mcp-events explains unknown actions without calling the bridge', async ($, on) => {
  let called = false
  on('mcp.call', () => { called = true; return {value: {content: [], isError: false}} })

  const {text} = await $.command.run({...typed, command: 'mcp-events', args: 'frobnicate'})

  expect(text).toContain('/mcp-events start <watch-id>')
  expect(called).toBe(false)
})
