export const WAIT_MS = 25_000;
const BUSY_RECHECK_MS = 500;
const OFF_RECHECK_MS = 60_000;
const HELD_RETRY_MS = 15_000;
const MAX_BACKOFF_MS = 60_000;
const WARN_AFTER_FAILURES = 3;

export type Summary = {readonly running: number; readonly failing: number; readonly pending: number};
export type BatchOffer = {readonly batchId: string; readonly count: number; readonly text: string};
export type NextBatch = {
  readonly mode: 'lease' | 'channel' | 'off';
  readonly notices: readonly string[];
  readonly summary?: Summary;
  readonly batch?: BatchOffer;
};

export type PumpPhase =
  | {readonly kind: 'waiting'}
  | {readonly kind: 'polling'}
  | {readonly kind: 'submitting'; readonly batch: BatchOffer}
  | {readonly kind: 'settling'; readonly batch: BatchOffer; readonly heldBecause?: string};

export type PumpModel = {
  readonly epoch: number;
  readonly phase: PumpPhase;
  readonly busy: readonly string[];
  readonly failures: number;
  readonly warned: boolean;
};

export type PumpMsg =
  | {readonly kind: 'started'}
  | {readonly kind: 'turn-started'; readonly turnId: string; readonly main: boolean}
  | {readonly kind: 'turn-completed'; readonly turnId: string}
  | {readonly kind: 'timer'; readonly epoch: number}
  | {readonly kind: 'polled'; readonly epoch: number; readonly reply: NextBatch}
  | {readonly kind: 'submitted'; readonly epoch: number; readonly drop?: string}
  | {readonly kind: 'settled'; readonly epoch: number; readonly summary?: Summary}
  | {readonly kind: 'failed'; readonly epoch: number; readonly error: string; readonly defect: boolean};

export type PumpCommand =
  | {readonly kind: 'wait'; readonly epoch: number; readonly ms: number}
  | {readonly kind: 'poll'; readonly epoch: number; readonly waitMs: number}
  | {readonly kind: 'submit'; readonly epoch: number; readonly text: string}
  | {readonly kind: 'settle'; readonly epoch: number; readonly batchId: string; readonly delivered: boolean}
  | {readonly kind: 'status'; readonly text: string | undefined}
  | {readonly kind: 'log'; readonly text: string; readonly debug: boolean}
  | {readonly kind: 'reconnect'};

export type PumpStep = {readonly model: PumpModel; readonly commands: readonly PumpCommand[]};

export const initialPump: PumpModel = {epoch: 0, phase: {kind: 'waiting'}, busy: [], failures: 0, warned: false};

export function statusLine(summary?: Summary): string | undefined {
  if (!summary || (summary.running === 0 && summary.failing === 0 && summary.pending === 0)) return undefined;
  const parts = [`${summary.running} watching`];
  if (summary.pending) parts.push(`${summary.pending} queued`);
  if (summary.failing) parts.push(`${summary.failing} failing`);
  return `events: ${parts.join(' · ')}`;
}

function wait(model: PumpModel, ms: number, commands: readonly PumpCommand[] = []): PumpStep {
  return {model: {...model, phase: {kind: 'waiting'}}, commands: [...commands, {kind: 'wait', epoch: model.epoch, ms}]};
}

const unchanged = (model: PumpModel): PumpStep => ({model, commands: []});

export function step(model: PumpModel, msg: PumpMsg): PumpStep {
  switch (msg.kind) {
    case 'started': {
      const next = {...model, epoch: model.epoch + 1, failures: 0, warned: false};
      return wait(next, 1);
    }
    case 'turn-started':
      return msg.main ? {model: {...model, busy: [...model.busy, msg.turnId]}, commands: []} : unchanged(model);
    case 'turn-completed':
      return {model: {...model, busy: model.busy.filter(id => id !== msg.turnId)}, commands: []};
    default:
      break;
  }
  if (msg.epoch !== model.epoch) return unchanged(model);
  switch (msg.kind) {
    case 'timer': {
      if (model.phase.kind !== 'waiting') return unchanged(model);
      if (model.busy.length) return wait(model, BUSY_RECHECK_MS);
      return {model: {...model, phase: {kind: 'polling'}}, commands: [{kind: 'poll', epoch: model.epoch, waitMs: WAIT_MS}]};
    }
    case 'polled': {
      if (model.phase.kind !== 'polling') return unchanged(model);
      const healthy = {...model, failures: 0, warned: false};
      const report: PumpCommand[] = [
        ...msg.reply.notices.map((text): PumpCommand => ({kind: 'log', text, debug: false})),
        {kind: 'status', text: statusLine(msg.reply.summary)},
      ];
      const batch = msg.reply.batch;
      if (msg.reply.mode !== 'lease') return wait(healthy, OFF_RECHECK_MS, report);
      if (!batch) return wait(healthy, 1, report);
      if (model.busy.length) {
        return {model: {...healthy, phase: {kind: 'settling', batch}}, commands: [...report, {kind: 'settle', epoch: model.epoch, batchId: batch.batchId, delivered: false}]};
      }
      return {model: {...healthy, phase: {kind: 'submitting', batch}}, commands: [...report, {kind: 'submit', epoch: model.epoch, text: batch.text}]};
    }
    case 'submitted': {
      if (model.phase.kind !== 'submitting') return unchanged(model);
      const {batch} = model.phase;
      const delivered = msg.drop === undefined;
      return {
        model: {...model, phase: {kind: 'settling', batch, ...(msg.drop === undefined ? {} : {heldBecause: msg.drop})}},
        commands: [{kind: 'settle', epoch: model.epoch, batchId: batch.batchId, delivered}],
      };
    }
    case 'settled': {
      if (model.phase.kind !== 'settling') return unchanged(model);
      const {batch, heldBecause} = model.phase;
      const status: PumpCommand = {kind: 'status', text: statusLine(msg.summary)};
      if (heldBecause === undefined) return wait(model, 1, [status]);
      return wait(model, HELD_RETRY_MS, [status, {kind: 'log', text: `MCP Events held ${batch.count} event(s): ${heldBecause}`, debug: false}]);
    }
    case 'failed': {
      const failures = model.failures + 1;
      const warn = msg.defect || (failures >= WARN_AFTER_FAILURES && !model.warned);
      const commands: PumpCommand[] = [{kind: 'reconnect'}];
      if (warn) {
        commands.push({
          kind: 'log', debug: !msg.defect,
          text: msg.defect
            ? `MCP Events got a reply it does not understand from its bridge: ${msg.error}`
            : `MCP Events cannot reach its bridge (${msg.error}). Check /mcp for the mcp-events server.`,
        });
      }
      return wait({...model, failures, warned: model.warned || warn}, Math.min(MAX_BACKOFF_MS, 1000 * 2 ** Math.min(failures, 6)), commands);
    }
    default: {
      const unhandled: never = msg;
      return unhandled;
    }
  }
}

/* Hooks modules load only the plugin's own files, so the bridge's zod schemas are not available here. */
const isRecord = (value: unknown): value is Record<string, unknown> => typeof value === 'object' && value !== null && !Array.isArray(value);

export function parseSummary(value: unknown): Summary | undefined {
  if (!isRecord(value)) return undefined;
  const {running, failing, pending} = value;
  return typeof running === 'number' && typeof failing === 'number' && typeof pending === 'number' ? {running, failing, pending} : undefined;
}

function parseOffer(value: unknown): BatchOffer | undefined {
  if (!isRecord(value)) return undefined;
  const {batch_id: batchId, count, text} = value;
  return typeof batchId === 'string' && typeof count === 'number' && typeof text === 'string' ? {batchId, count, text} : undefined;
}

export function parseNextBatch(value: unknown): NextBatch | undefined {
  if (!isRecord(value)) return undefined;
  const {mode, notices = [], summary, batch} = value;
  if (mode !== 'lease' && mode !== 'channel' && mode !== 'off') return undefined;
  if (!Array.isArray(notices) || !notices.every(notice => typeof notice === 'string')) return undefined;
  const parsedBatch = batch === undefined ? undefined : parseOffer(batch);
  if (batch !== undefined && !parsedBatch) return undefined;
  const parsedSummary = parseSummary(summary);
  return {mode, notices, ...(parsedSummary ? {summary: parsedSummary} : {}), ...(parsedBatch ? {batch: parsedBatch} : {})};
}
