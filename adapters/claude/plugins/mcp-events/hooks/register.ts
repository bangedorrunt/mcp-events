import type {EngineInterface, Register} from 'claude-code'
import {initialPump, parseNextBatch, parseSummary, step, type PumpCommand, type PumpModel, type PumpMsg} from './pump.js'

const SERVER_KEY = 'events'
const INTERNAL_TOOLS = ['next_batch', 'ack_batch', 'control']

type McpResult = {content?: readonly {type: string; text?: string}[]; isError?: boolean}

class BridgeError extends Error {}
class ReplyShapeError extends Error {}

function replyText(result: McpResult): string {
  const text = (result.content ?? []).flatMap(block => (block.type === 'text' && block.text ? [block.text] : [])).join('\n')
  if (result.isError) throw new BridgeError(text || 'The events bridge returned an error.')
  return text
}

function replyJson(result: McpResult): unknown {
  const text = replyText(result)
  try {
    return JSON.parse(text)
  } catch {
    throw new ReplyShapeError(`not JSON: ${text.slice(0, 120)}`)
  }
}

function isInternalTool(tool: string): boolean {
  return /^mcp__plugin_mcp-events_events__/.test(tool) && INTERNAL_TOOLS.some(name => tool.endsWith(`__${name}`))
}

let model: PumpModel = initialPump
let server: string | undefined

async function bridge($: EngineInterface): Promise<string> {
  if (server) return server
  const connected = await $.mcp.connect(SERVER_KEY)
  if (!connected.isConnected) throw new BridgeError(connected.message)
  server = connected.server
  return connected.server
}

function dispatch($: EngineInterface, msg: PumpMsg): void {
  const next = step(model, msg)
  model = next.model
  for (const command of next.commands) void perform($, command)
}

function failure(epoch: number, error: unknown): PumpMsg {
  return {kind: 'failed', epoch, error: error instanceof Error ? error.message : String(error), defect: error instanceof ReplyShapeError}
}

async function perform($: EngineInterface, command: PumpCommand): Promise<void> {
  switch (command.kind) {
    case 'wait':
      $.clock.after(command.ms, () => dispatch($, {kind: 'timer', epoch: command.epoch}))
      return
    case 'poll':
      try {
        const reply = parseNextBatch(replyJson(await $.mcp.call(await bridge($), 'next_batch', {wait_ms: command.waitMs})))
        if (!reply) throw new ReplyShapeError('next_batch reply has the wrong shape')
        dispatch($, {kind: 'polled', epoch: command.epoch, reply})
      } catch (error) {
        dispatch($, failure(command.epoch, error))
      }
      return
    case 'submit':
      try {
        const submitted = await $.prompt.submit({text: command.text})
        dispatch($, {kind: 'submitted', epoch: command.epoch, ...(submitted.drop === undefined ? {} : {drop: submitted.drop})})
      } catch (error) {
        dispatch($, failure(command.epoch, error))
      }
      return
    case 'settle':
      try {
        const reply = replyJson(await $.mcp.call(await bridge($), 'ack_batch', {batch_id: command.batchId, delivered: command.delivered}))
        const summary = typeof reply === 'object' && reply !== null && 'summary' in reply ? parseSummary(reply.summary) : undefined
        dispatch($, {kind: 'settled', epoch: command.epoch, ...(summary ? {summary} : {})})
      } catch (error) {
        dispatch($, failure(command.epoch, error))
      }
      return
    case 'status':
      if (command.text !== undefined) $.ui.status(command.text)
      return
    case 'log':
      if (command.debug) $.ui.log(command.text, {to: 'debug'})
      else $.ui.log(command.text)
      return
    case 'reconnect':
      server = undefined
      return
    default: {
      const unhandled: never = command
      return unhandled
    }
  }
}

export const register: Register = on => {
  server = undefined

  on('session.start', async ($, e, next) => {
    const started = await next(e)
    await $.command.register({
      name: 'mcp-events',
      description: 'MCP Events watches: status, start <watch-id>, stop [watch-id], reload',
      argumentHint: '[status | start <id> | stop [id] | reload]',
      immediate: true,
    })
    dispatch($, {kind: 'started'})
    return started
  })

  on('turn.start', async ($, e, next) => {
    dispatch($, {kind: 'turn-started', turnId: e.turnId, main: e.agentId === undefined})
    return next(e)
  })

  on('turn.complete', async ($, e, next) => {
    dispatch($, {kind: 'turn-completed', turnId: e.turnId})
    return next(e)
  })

  on('tool.offer', async ($, e, next) => (isInternalTool(e.tool) ? {isOffered: false} : next(e)))
    .catch(($, e, next) => next(e))

  on('command.run', {command: 'mcp-events'}, async ($, e) => {
    const [action = 'status', id] = e.args.trim().split(/\s+/).filter(Boolean)
    if (action !== 'status' && action !== 'start' && action !== 'stop' && action !== 'reload') {
      return {text: '/mcp-events status\n/mcp-events start <watch-id>\n/mcp-events stop [watch-id]\n/mcp-events reload'}
    }
    try {
      return {text: replyText(await $.mcp.call(await bridge($), 'control', {action, ...(id ? {id} : {})}))}
    } catch (error) {
      server = undefined
      return {text: `MCP Events bridge unavailable: ${error instanceof Error ? error.message : String(error)}`}
    }
  })
}
