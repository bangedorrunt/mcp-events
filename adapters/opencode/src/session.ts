
import { withAbort } from "./async.js"
import type { PayloadMode } from "./config.js"
import { batchDescription, renderBatch } from "./render.js"
import type { BatchLease, JsonValue, PendingObservation, ResolvedWatchDefinition } from "./state.js"

export interface SessionInfo {
  id: string
  parentID?: string
  archived?: boolean
  agent?: string
  metadata?: { pin?: string }
  time: { busy?: number; updated: number; archived?: number }
  location: { directory: string }
}

export interface SyntheticInput {
  sessionID: string
  id?: string
  text: string
  description?: string
  metadata?: Record<string, JsonValue>
  delivery?: "queue" | "steer"
  resume?: boolean
}

export interface SessionGateway {
  list(input: { directory: string; limit: number }, options?: { signal?: AbortSignal }): Promise<{ data: readonly SessionInfo[] }>
  get(input: { sessionID: string }, options?: { signal?: AbortSignal }): Promise<SessionInfo>
  synthetic(input: SyntheticInput, options?: { signal?: AbortSignal }): Promise<unknown>
}

export interface WatchStorePort {
  readonly definition: ResolvedWatchDefinition
  readonly cursor: string | null
  readonly sessionID: string | undefined
  beginBatch(): Promise<{
    id: string
    items: readonly PendingObservation[]
    definition: ResolvedWatchDefinition
    cursor: string | null
    sessionID?: string
  } | undefined>
  bindSessionID(sessionID: string): Promise<boolean>
  replaceSessionID(expected: string, replacement: string): Promise<string>
  bindBatchSessionID(batchID: string, sessionID: string): Promise<boolean>
  acknowledgeBatch(id: string): Promise<void>
}

export class SessionDeliveryError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = "SessionDeliveryError"
  }
}

/** No root session yet: the batch stays pending and is retried when one appears. */
export class NoSessionError extends SessionDeliveryError {
  constructor() {
    super("No root OpenCode session is available for this event watch")
    this.name = "NoSessionError"
  }
}

function isSessionArchived(session: SessionInfo): boolean {
  return session.archived === true || session.time.archived !== undefined
}

let seat: {sessionID?: string; pin?: string} = {}

/** The plugin sets this once from the seat env; tests set it explicitly. */
export function configureSeatIdentity(identity: {sessionID?: string | undefined; pin?: string | undefined}): void {
  seat = {
    ...(identity.sessionID === undefined || identity.sessionID.trim() === "" ? {} : {sessionID: identity.sessionID.trim()}),
    ...(identity.pin === undefined || identity.pin.trim() === "" ? {} : {pin: identity.pin.trim()}),
  }
}

export function seatPin(): string | undefined {
  return seat.pin
}

function seatIdentity(): {sessionID?: string; pin?: string} {
  return seat
}

async function selectSession(gateway: SessionGateway, directory: string, signal?: AbortSignal): Promise<SessionInfo> {
  const page = await withAbort(gateway.list({ directory, limit: 50 }, signal === undefined ? undefined : { signal }), signal)
  const candidates = page.data.filter((session) =>
    session.parentID === undefined
    && !isSessionArchived(session)
    && session.location.directory === directory,
  )
  const seat = seatIdentity()
  if (seat.sessionID !== undefined) {
    const own = candidates.find(session => session.id === seat.sessionID)
    if (own === undefined) throw new NoSessionError()
    return own
  }
  if (seat.pin !== undefined) {
    const own = candidates.find(session => session.metadata?.pin === seat.pin || session.agent === seat.pin)
    if (own === undefined) throw new NoSessionError()
    return own
  }
  const selected = candidates.sort((left, right) => {
    const leftBusy = left.time.busy === undefined ? 0 : left.time.busy
    const rightBusy = right.time.busy === undefined ? 0 : right.time.busy
    return rightBusy - leftBusy || right.time.updated - left.time.updated
  })[0]
  if (!selected) throw new NoSessionError()
  return selected
}

function isSessionNotFound(error: unknown): error is { _tag: "SessionNotFoundError" } {
  return typeof error === "object" && error !== null && "_tag" in error && error._tag === "SessionNotFoundError"
}

function validateSession(session: SessionInfo, directory: string): SessionInfo {
  if (isSessionArchived(session)) throw new SessionDeliveryError("The bound OpenCode session is archived")
  if (session.location.directory !== directory) {
    throw new SessionDeliveryError("The bound OpenCode session belongs to a different project")
  }
  return session
}

async function bindSelected(gateway: SessionGateway, store: WatchStorePort, directory: string, expected?: string, signal?: AbortSignal): Promise<SessionInfo> {
  const selected = await selectSession(gateway, directory, signal)
  const sessionID = expected === undefined
    ? (await store.bindSessionID(selected.id) ? selected.id : store.sessionID)
    : await store.replaceSessionID(expected, selected.id)
  if (sessionID === selected.id) return selected
  if (sessionID === undefined) throw new SessionDeliveryError("The OpenCode session binding was lost")
  return validateSession(await withAbort(gateway.get({ sessionID }, signal === undefined ? undefined : { signal }), signal), directory)
}

async function resolveSession(gateway: SessionGateway, store: WatchStorePort, directory: string, signal?: AbortSignal): Promise<SessionInfo> {
  const bound = store.sessionID
  if (bound === undefined) return bindSelected(gateway, store, directory, undefined, signal)

  let session: SessionInfo
  try {
    session = await withAbort(gateway.get({ sessionID: bound }, signal === undefined ? undefined : { signal }), signal)
  } catch (error) {
    signal?.throwIfAborted()
    if (!isSessionNotFound(error)) throw error
    return bindSelected(gateway, store, directory, bound, signal)
  }

  if (isSessionArchived(session)) return bindSelected(gateway, store, directory, bound, signal)
  return validateSession(session, directory)
}

async function validateInflightSession(gateway: SessionGateway, sessionID: string, directory: string, signal?: AbortSignal): Promise<SessionInfo> {
  let session: SessionInfo
  try {
    session = await withAbort(gateway.get({ sessionID }, signal === undefined ? undefined : { signal }), signal)
  } catch (error) {
    signal?.throwIfAborted()
    if (!isSessionNotFound(error)) throw error
    throw new SessionDeliveryError("The in-flight OpenCode session was deleted; the event batch remains pending", { cause: error })
  }
  if (isSessionArchived(session)) {
    throw new SessionDeliveryError("The in-flight OpenCode session is archived; the event batch remains pending")
  }
  if (session.location.directory !== directory) {
    throw new SessionDeliveryError("The in-flight OpenCode session belongs to a different project; the event batch remains pending")
  }
  return session
}

async function resolveBatchSession(gateway: SessionGateway, store: WatchStorePort, directory: string, lease: BatchLease, signal?: AbortSignal): Promise<SessionInfo> {
  if (lease.sessionID !== undefined) return validateInflightSession(gateway, lease.sessionID, directory, signal)
  const selected = await resolveSession(gateway, store, directory, signal)
  if (await store.bindBatchSessionID(lease.id, selected.id)) return selected
  const bound = await store.beginBatch()
  if (bound?.id !== lease.id || bound.sessionID === undefined) {
    throw new SessionDeliveryError("The in-flight MCP event batch lost its session binding")
  }
  return validateInflightSession(gateway, bound.sessionID, directory, signal)
}

function messageID(batchID: string): string {
  return `msg_mcp_${batchID.slice(0, 48)}`
}

export async function deliverBatch(
  gateway: SessionGateway,
  store: WatchStorePort,
  directory: string,
  fallbackPayload: PayloadMode,
  signal?: AbortSignal,
): Promise<string | undefined> {
  signal?.throwIfAborted()
  const lease = await store.beginBatch()
  if (!lease) return undefined
  const pending = lease.items

  const session = await resolveBatchSession(gateway, store, directory, lease, signal)
  const sessionID = session.id

  const definition = lease.definition
  const events = pending.flatMap((item) => item.observation.type === "event" ? [item.observation.event] : [])
  const metadata = {
    source: "mcp-events",
    server: definition.server,
    watch: definition.id,
    count: pending.length,
    eventIds: events.map((event) => event.eventId),
    eventNames: [...new Set(events.map((event) => event.name))],
    cursor: lease.cursor,
  }
  const id = messageID(lease.id)

  try {
    await withAbort(gateway.synthetic({
      sessionID,
      id,
      text: renderBatch(pending, definition, definition.payload ?? fallbackPayload, id),
      description: batchDescription(pending),
      metadata,
      delivery: definition.sessionDelivery,
      resume: true,
    }, signal === undefined ? undefined : { signal }), signal)
  } catch (error) {
    signal?.throwIfAborted()
    throw new SessionDeliveryError("OpenCode did not admit the MCP event batch", { cause: error })
  }

  signal?.throwIfAborted()
  await store.acknowledgeBatch(lease.id)
  return sessionID
}
