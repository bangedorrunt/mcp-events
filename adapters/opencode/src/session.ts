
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
  time: { busy?: number; idle?: number; updated: number; archived?: number }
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

export interface InboxDeliveryWatch {
  wait(inboxID: string): Promise<boolean>
  close(): void
}

export interface InboxEvent {
  readonly type: string
  readonly data?: { readonly sessionID?: string; readonly inboxID?: string }
}

export interface InboxEventStream {
  subscribe(input: { types: readonly ["session.inbox.delivered"]; signal?: AbortSignal }): AsyncIterable<InboxEvent>
}

export interface SessionGateway {
  list(input: { directory: string; limit: number }, options?: { signal?: AbortSignal }): Promise<{ data: readonly SessionInfo[] }>
  get(input: { sessionID: string }, options?: { signal?: AbortSignal }): Promise<SessionInfo>
  synthetic(input: SyntheticInput, options?: { signal?: AbortSignal }): Promise<unknown>
  waitDelivered?(input: { sessionID: string; signal?: AbortSignal }): InboxDeliveryWatch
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

export const DELIVERY_CONFIRM_MS = 10_000

/** A session with a turn in flight has `busy` newer than its last `idle`. */
function isBusy(session: SessionInfo): boolean {
  const { busy, idle } = session.time
  return busy !== undefined && (idle === undefined || busy > idle)
}

/** An admitted inbox item is not a turn. Wait for OpenCode's own delivered
 * event, bounded; a timeout leaves the batch pending so the doorbell rings. */
export function inboxDeliveryWatch(
  events: InboxEventStream,
  sessionID: string,
  signal: AbortSignal | undefined,
  timeoutMs = DELIVERY_CONFIRM_MS,
): InboxDeliveryWatch {
  const seen = new Set<string>()
  const controller = new AbortController()
  let closed = false
  let wanted: string | undefined
  let settle: ((delivered: boolean) => void) | undefined
  const check = () => {
    if (settle === undefined) return
    if (wanted !== undefined && seen.has(wanted)) {
      settle(true)
      settle = undefined
    } else if (closed || controller.signal.aborted) {
      settle(false)
      settle = undefined
    }
  }
  const abort = () => {
    controller.abort()
    check()
  }
  if (signal?.aborted) abort()
  else signal?.addEventListener("abort", abort, { once: true })
  const timer = setTimeout(() => {
    closed = true
    abort()
  }, timeoutMs)
  void (async () => {
    try {
      for await (const event of events.subscribe({ types: ["session.inbox.delivered"], signal: controller.signal })) {
        if (event.type !== "session.inbox.delivered") continue
        if (event.data?.sessionID !== sessionID || event.data.inboxID === undefined) continue
        seen.add(event.data.inboxID)
        check()
      }
    } catch {
      // A closed stream or an aborted watch resolves the waiter below.
    }
    closed = true
    check()
  })()
  return {
    wait(inboxID) {
      wanted = inboxID
      return new Promise<boolean>((resolve) => {
        settle = resolve
        check()
      })
    },
    close() {
      closed = true
      clearTimeout(timer)
      signal?.removeEventListener("abort", abort)
      abort()
    },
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
  const seat = seatIdentity()
  // The seat env names this process's current session. A stored binding from
  // a previous relaunch (or another pin) must never outrank it.
  if (bound !== undefined && seat.sessionID !== undefined && bound !== seat.sessionID) {
    return bindSelected(gateway, store, directory, bound, signal)
  }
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
  const owner = session.metadata?.pin ?? session.agent
  if (seat.pin !== undefined && owner !== undefined && owner !== seat.pin) {
    return bindSelected(gateway, store, directory, bound, signal)
  }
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
  // An idle seat has no turn to queue behind: a queued synthetic waits for a
  // wake that never comes. Steer it so the hand-over starts the turn now.
  const busy = isBusy(session)
  const delivery = definition.sessionDelivery === "steer" || !busy ? "steer" : "queue"
  const watch = busy
    ? undefined
    : gateway.waitDelivered?.({ sessionID, ...(signal === undefined ? {} : { signal }) })
  let admitted: unknown

  try {
    admitted = await withAbort(gateway.synthetic({
      sessionID,
      id,
      text: renderBatch(pending, definition, definition.payload ?? fallbackPayload, id),
      description: batchDescription(pending),
      metadata,
      delivery,
      resume: true,
    }, signal === undefined ? undefined : { signal }), signal)
    signal?.throwIfAborted()
    if (watch !== undefined) {
      const inboxID = typeof admitted === "object" && admitted !== null && "id" in admitted && typeof admitted.id === "string"
        ? admitted.id
        : id
      const delivered = await watch.wait(inboxID)
      signal?.throwIfAborted()
      if (!delivered) {
        throw new SessionDeliveryError("OpenCode admitted the MCP event batch but no turn started")
      }
    }
  } catch (error) {
    signal?.throwIfAborted()
    if (error instanceof SessionDeliveryError) throw error
    throw new SessionDeliveryError("OpenCode did not admit the MCP event batch", { cause: error })
  } finally {
    watch?.close()
  }

  await store.acknowledgeBatch(lease.id)
  return sessionID
}
