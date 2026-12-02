import {expect, test} from 'claude-code/testing'
import {initialPump, parseNextBatch, step, type PumpModel, type PumpMsg, type PumpStep} from './pump.js'

const batch = {batchId: 'b1', count: 1, text: '<mcp-events>…</mcp-events>'}
const run = (msgs: PumpMsg[], from: PumpModel = initialPump) =>
  msgs.reduce<PumpStep>((acc, msg) => step(acc.model, msg), {model: from, commands: []})

test('an idle mod polls, submits the batch and acknowledges it', async () => {
  const polling = run([{kind: 'started'}, {kind: 'timer', epoch: 1}])
  expect(polling.commands).toEqual([{kind: 'poll', epoch: 1, waitMs: 25_000}])
  const submitting = run([{kind: 'polled', epoch: 1, reply: {mode: 'lease', notices: [], batch}}], polling.model)
  expect(submitting.commands.at(-1)).toEqual({kind: 'submit', epoch: 1, text: batch.text})
  const settling = run([{kind: 'submitted', epoch: 1}], submitting.model)
  expect(settling.commands).toEqual([{kind: 'settle', epoch: 1, batchId: 'b1', delivered: true}])
})

test('a batch that arrives during a turn goes back to the bridge', async () => {
  const polling = run([{kind: 'started'}, {kind: 'timer', epoch: 1}])
  const busy = run([{kind: 'turn-started', turnId: 't1', main: true}, {kind: 'polled', epoch: 1, reply: {mode: 'lease', notices: [], batch}}], polling.model)
  expect(busy.commands.at(-1)).toEqual({kind: 'settle', epoch: 1, batchId: 'b1', delivered: false})
})

test('a dropped prompt releases the batch and waits before trying again', async () => {
  const submitting = run([{kind: 'started'}, {kind: 'timer', epoch: 1}, {kind: 'polled', epoch: 1, reply: {mode: 'lease', notices: [], batch}}])
  const dropped = run([{kind: 'submitted', epoch: 1, drop: 'cleared'}], submitting.model)
  expect(dropped.commands).toEqual([{kind: 'settle', epoch: 1, batchId: 'b1', delivered: false}])
  const held = run([{kind: 'settled', epoch: 1}], dropped.model)
  expect(held.commands.at(-1)).toEqual({kind: 'wait', epoch: 1, ms: 15_000})
})

test('replies from before a restart are ignored', async () => {
  const polling = run([{kind: 'started'}, {kind: 'timer', epoch: 1}])
  const restarted = run([{kind: 'started'}, {kind: 'timer', epoch: 2}], polling.model)
  expect(restarted.model.phase.kind).toBe('polling')
  const stale = step(restarted.model, {kind: 'polled', epoch: 1, reply: {mode: 'lease', notices: [], batch}})
  expect(stale.commands).toEqual([])
  expect(stale.model).toBe(restarted.model)
})

test('subagent turns do not hold delivery', async () => {
  const model = run([{kind: 'started'}, {kind: 'turn-started', turnId: 'sub', main: false}]).model
  expect(step(model, {kind: 'timer', epoch: 1}).commands[0]?.kind).toBe('poll')
})

test('failures back off and warn once, a malformed reply warns at once', async () => {
  const polling = run([{kind: 'started'}, {kind: 'timer', epoch: 1}])
  const one = step(polling.model, {kind: 'failed', epoch: 1, error: 'closed', defect: false})
  expect(one.commands).toEqual([{kind: 'reconnect'}, {kind: 'wait', epoch: 1, ms: 2000}])
  const shape = step(polling.model, {kind: 'failed', epoch: 1, error: 'not JSON', defect: true})
  expect(shape.commands.some(command => command.kind === 'log' && !command.debug)).toBe(true)
})

test('parseNextBatch rejects a reply of the wrong shape', async () => {
  expect(parseNextBatch({mode: 'lease', notices: [], batch: {batch_id: 'b1', count: 1, text: 'x'}})?.batch).toEqual({batchId: 'b1', count: 1, text: 'x'})
  expect(parseNextBatch({mode: 'lease', batch: {batch_id: 1}})).toBeUndefined()
  expect(parseNextBatch({mode: 'push'})).toBeUndefined()
})
