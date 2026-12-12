import { withAbort } from "./async.js"
import { createHash, randomUUID } from "node:crypto"
import { homedir } from "node:os"
import { join, resolve } from "node:path"
import type { DeliveryMode, Options } from "./config.js"
import {
  EventsClient,
  EventsWire,
  canonical,
  createWebhookIdentity,
  reconnectDelayMs,
  retryable,
  webhookIdentitySchema,
  type ClientModel,
  type EventDescriptor,
  type Observation,
  type ObservationDescriptor,
  type TransportRunner,
  type WebhookIdentity,
  type WebhookReceiverPort,
} from "@mcp-events/core"
import { failureDiagnostic, webhookDiagnostic } from "./diagnostics.js"
import { deliverBatch, NoSessionError, seatPin, type SessionGateway } from "./session.js"
import { recordDelivery, rungDirForStateDir } from "./delivery-log.js"
import { SecretStore } from "./secrets.js"
import { StateError, WatchStore, watchStateKey, type JsonValue, type MemoryStorage, type ResolvedWatchDefinition, type StoreLimits } from "./state.js"
import type { StateStore } from "@mcp-events/core"
import { createReceiver, createServerTransport } from "./transport.js"

export interface ManagerContext {
  storage: MemoryStorage
  session: SessionGateway
}

export type WatchInput = {
  server: string
  name: string
  arguments: Record<string, JsonValue>
  mode?: DeliveryMode
  sessionID?: string
  sessionDelivery?: "queue" | "steer"
  payload?: "hint" | "full"
  ttlMs?: number | null
  maxAgeMs?: number
  maxEvents?: number
}

export type WatchSummary = {
  id: string
  server: string
  name: string
  mode: DeliveryMode
  status: WatchStore["status"]
  cursor: string | null
  pending: number
  sessionID?: string
  diagnostic?: string
}

type RuntimeWatch = {
  store: WatchStore
  runner: TransportRunner | undefined
  starting: Promise<void> | undefined
  accepting: boolean
  flushTimer: NodeJS.Timeout | undefined
  flushing: Promise<void> | undefined
  flushController: AbortController | undefined
  deferredCursor: string | null | undefined
  retryAttempt: number
  startRetryTimer: NodeJS.Timeout | undefined
  diagnostic: string | undefined
  runtimeStopped: boolean
  lifecycle: Promise<void>
}

type Connection = { client: EventsClient; ready: Promise<void> }

export class WatchRequestError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = "WatchRequestError"
  }
}

function preferredMode(event: EventDescriptor, webhook: boolean): DeliveryMode {
  if (event.delivery.includes("push")) return "push"
  if (event.delivery.includes("poll")) return "poll"
  if (webhook && event.delivery.includes("webhook")) return "webhook"
  throw new WatchRequestError("This event has no delivery mode supported by the plugin")
}

export function defaultStateDir(directory: string, configured: string | undefined): string {
  if (configured) return resolve(directory, configured)
  const configHome = process.env.XDG_CONFIG_HOME ?? join(homedir(), ".config")
  const project = createHash("sha256").update(directory).digest("hex").slice(0, 16)
  return join(configHome, "opencode", "mcp-events", project)
}

export class WatchManager {
  readonly watches = new Map<string, RuntimeWatch>()
  readonly warnings: string[] = []
  private readonly connections = new Map<string, Connection>()
  private readonly pendingRedelivery = new Map<string, Observation[]>()
  private readonly flushingRedelivery = new Set<string>()
  private readonly secrets: SecretStore
  private readonly stateDir: string
  private coreStore: StateStore | undefined
  private receiver: WebhookReceiverPort | undefined
  private receiverPromise: Promise<WebhookReceiverPort> | undefined
  private closed = false
  private started = false
  private startup: Promise<void> | undefined
  private stopping: Promise<void> | undefined
  private closing: Promise<void> | undefined
  private readonly lifetime = new AbortController()

  constructor(
    readonly options: Options,
    readonly directory: string,
    private readonly context: ManagerContext,
    private readonly onChange?: (watch: WatchSummary) => void | Promise<void>,
    private readonly configMissing = false,
  ) {
    this.stateDir = defaultStateDir(directory, options.stateDir)
    this.secrets = new SecretStore(this.stateDir)
  }

  private limits(): StoreLimits {
    return {
      maxPendingItems: this.options.maxPendingItems,
      maxPendingBytes: this.options.maxPendingBytes,
      maxSeenEventIds: this.options.maxSeenEventIds,
    }
  }

  private async store(): Promise<StateStore> {
    if (this.coreStore) return this.coreStore
    this.coreStore = await WatchStore.openShared(this.stateDir, this.limits())
    return this.coreStore
  }

  private notify(entry: RuntimeWatch) {
    const summary = this.summary(entry.store.definition.id)
    if (summary) void Promise.resolve().then(() => this.onChange?.(summary)).catch(() => {})
  }

  private async ensureReceiver(): Promise<WebhookReceiverPort> {
    if (!this.options.webhook) throw new WatchRequestError("Webhook delivery requires receiver options")
    if (this.receiver) return this.receiver
    this.receiverPromise ??= (async () => {
      const receiver = await createReceiver(this.options.webhook!, this.directory)
      await receiver.start()
      if (this.closed) {
        await receiver.close()
        throw new WatchRequestError("The MCP Events plugin is closed")
      }
      this.receiver = receiver
      return receiver
    })()
    try {
      return await this.receiverPromise
    } catch (error) {
      this.receiverPromise = undefined
      throw error
    }
  }

  private async connection(server: string): Promise<Connection> {
    if (this.closed) throw new WatchRequestError("The MCP Events plugin is closed")
    const config = this.options.servers[server]
    if (!config) throw new WatchRequestError(`Unknown event server: ${server}`)
    const existing = this.connections.get(server)
    if (existing) return existing
    if (this.closed) throw new WatchRequestError("The MCP Events plugin is closed")
    const receiver: WebhookReceiverPort | undefined = this.options.webhook ? {
      start: async () => {
        const active = await this.ensureReceiver()
        await active.start()
      },
      register: (...args) => {
        if (!this.receiver) throw new WatchRequestError("The webhook receiver is not running")
        return this.receiver.register(...args)
      },
      address: () => this.receiver?.address(),
      close: async () => { await this.receiver?.close() },
    } : undefined
    const client = new EventsClient(
      new EventsWire(() => createServerTransport(config, this.directory)),
      { ...this.options.client, ...(receiver === undefined ? {} : { webhookReceiver: receiver }) },
    )
    const created: Connection = {
      client,
      ready: client.connect().then(() => {
        void client.catalogUpdates?.closed.catch(() => {
          if (!this.closed && this.connections.get(server)?.client === client) {
            this.warnings.push(`Catalog updates stopped for ${server}; watch schemas may be stale.`)
          }
        })
      }).catch(async (error) => {
        if (this.connections.get(server)?.client === client) this.connections.delete(server)
        await client.close().catch(() => {})
        throw error
      }),
    }
    const existingAfterCreate = this.connections.get(server)
    if (existingAfterCreate) {
      await client.close()
      void created.ready.catch(() => {})
      return existingAfterCreate
    }
    this.connections.set(server, created)
    return created
  }

  private async loadStored(): Promise<void> {
    const core = await this.store()
    if (this.closed) return
    for (const rec of core.readWatches().watches) {
      try {
        const ws = await WatchStore.load(this.context.storage, rec.id, this.limits(), this.stateDir, core, this.directory)
        if (!ws) continue
        if (this.watches.has(ws.definition.id)) {
          this.warnings.push(`Stored watch "${ws.definition.id}" conflicts with another state key; it was not started.`)
          continue
        }
        this.watches.set(ws.definition.id, {
          store: ws,
          runner: undefined,
          starting: undefined,
          accepting: false,
          flushTimer: undefined,
          flushing: undefined,
          flushController: undefined,
          deferredCursor: undefined,
          retryAttempt: 0,
          startRetryTimer: undefined,
          diagnostic: ws.lastError,
          runtimeStopped: false,
          lifecycle: Promise.resolve(),
        })
      } catch (error) {
        this.warnings.push(`Stored watch state ${rec.id} could not be loaded. ${failureDiagnostic(error)}`)
      }
    }
  }

  private async createConfigured(input: WatchInput & { id: string }, configured = false): Promise<RuntimeWatch> {
    if (this.closed) throw new WatchRequestError("The MCP Events plugin is closed")
    const definition: ResolvedWatchDefinition = {
      id: input.id,
      server: input.server,
      name: input.name,
      arguments: input.arguments,
      mode: input.mode ?? "push",
      autoMode: input.mode === undefined,
      configured,
      modeConfigured: input.mode !== undefined,
      sessionDelivery: input.sessionDelivery ?? "queue",
      maxEvents: input.maxEvents ?? 50,
      ...(input.sessionID === undefined ? {} : { sessionID: input.sessionID }),
      ...(input.payload === undefined ? {} : { payload: input.payload }),
      ...(input.ttlMs === undefined ? {} : { ttlMs: input.ttlMs }),
      ...(input.maxAgeMs === undefined ? {} : { maxAgeMs: input.maxAgeMs }),
    }
    const key = watchStateKey(this.directory, input.id)
    const core = await this.store()
    const store = await WatchStore.create(this.context.storage, key, this.directory, definition, this.limits(), this.stateDir, core)
    if (this.closed) {
      await store.destroy()
      throw new WatchRequestError("The MCP Events plugin is closed")
    }
    const entry: RuntimeWatch = {
      store,
      runner: undefined,
      starting: undefined,
      accepting: false,
      flushTimer: undefined,
      flushing: undefined,
      flushController: undefined,
      deferredCursor: undefined,
      retryAttempt: 0,
      startRetryTimer: undefined,
      diagnostic: undefined,
      runtimeStopped: false,
      lifecycle: Promise.resolve(),
    }
    this.watches.set(input.id, entry)
    return entry
  }

  private reconcileConfigured(entry: RuntimeWatch, input: WatchInput & { id: string }) {
    const stored = entry.store.definition
    if (stored.configured === false) {
      throw new WatchRequestError(`Watch ID "${input.id}" belongs to a conversational watch`)
    }
    const modeConfigured = input.mode !== undefined
    // A reload that omits sessionID re-adopts the stored binding (bd-mzap5
    // S17): only an explicitly named *different* session is a mismatch.
    const sessionMismatch = input.sessionID !== undefined && stored.sessionID !== input.sessionID
    const mismatch = stored.server !== input.server
      || stored.name !== input.name
      || canonical(stored.arguments) !== canonical(input.arguments)
      || stored.sessionDelivery !== input.sessionDelivery
      || stored.maxEvents !== input.maxEvents
      || (stored.modeConfigured !== undefined && stored.modeConfigured !== modeConfigured)
      || (modeConfigured && stored.mode !== input.mode)
      || sessionMismatch
      || stored.payload !== input.payload
      || stored.ttlMs !== input.ttlMs
      || stored.maxAgeMs !== input.maxAgeMs
    if (mismatch) {
      throw new WatchRequestError(`Configured watch "${input.id}" differs from its stored definition; remove the stored watch or restore the previous configuration`)
    }
  }

  start(): Promise<void> {
    if (this.startup) return this.startup
    if (this.closed) return Promise.reject(new WatchRequestError("The MCP Events plugin is closed"))
    const startup = this.startInternal().then(() => { this.started = true })
    this.startup = startup.finally(() => { this.startup = undefined })
    return this.startup
  }

  private async startInternal(): Promise<void> {
    await this.loadStored()
    if (this.closed) return
    const configuredIDs = new Set(this.options.watches.map((configured) => configured.id))
    for (const entry of this.watches.values()) {
      if (this.closed) return
      const definition = entry.store.definition
      if (definition.configured !== undefined) continue
      const configured = configuredIDs.has(definition.id) || !definition.id.startsWith("watch_")
      await entry.store.updateDefinition({ configured })
    }
    for (const configured of this.options.watches) {
      if (this.closed) return
      const input: WatchInput & { id: string } = {
        id: configured.id,
        server: configured.server,
        name: configured.name,
        arguments: configured.arguments,
        sessionDelivery: configured.sessionDelivery,
        maxEvents: configured.maxEvents,
        ...(configured.mode === undefined ? {} : { mode: configured.mode }),
        ...(configured.sessionID === undefined ? {} : { sessionID: configured.sessionID }),
        ...(configured.payload === undefined ? {} : { payload: configured.payload }),
        ...(configured.ttlMs === undefined ? {} : { ttlMs: configured.ttlMs }),
        ...(configured.maxAgeMs === undefined ? {} : { maxAgeMs: configured.maxAgeMs }),
      }
      configuredIDs.add(configured.id)
      const existing = this.watches.get(configured.id)
      if (existing) {
        this.reconcileConfigured(existing, input)
        continue
      }
      await this.createConfigured(input, true)
    }
    if (!this.configMissing) {
      for (const entry of this.watches.values()) {
        if (this.closed) return
        if (entry.store.definition.configured === true && !configuredIDs.has(entry.store.definition.id)) {
          // Configured watches follow the current config; this stop is not a user stop.
          await this.stopEntry(entry, false)
          entry.runtimeStopped = true
        }
      }
    }
    await Promise.all([...this.watches.values()].map((entry) => this.startEntry(entry, this.lifetime.signal)))
  }

  private descriptor(client: EventsClient, name: string): EventDescriptor {
    const descriptor = client.list().find((event) => event.name === name)
    if (!descriptor) throw new WatchRequestError(`Event "${name}" is not in the current server catalog`)
    return descriptor
  }

  private async webhookIdentity(entry: RuntimeWatch): Promise<WebhookIdentity> {
    const key = watchStateKey(this.directory, entry.store.definition.id)
    const stored = await this.secrets.read(key)
    if (stored !== undefined) {
      const parsed = webhookIdentitySchema.safeParse(stored)
      if (!parsed.success) throw new StateError("Stored webhook identity is invalid")
      return parsed.data
    }
    const identity = createWebhookIdentity()
    await this.secrets.write(key, identity)
    return identity
  }

  private serializeEntry<T>(entry: RuntimeWatch, operation: () => Promise<T>): Promise<T> {
    const run = entry.lifecycle.then(operation, operation)
    entry.lifecycle = run.then(() => undefined, () => undefined)
    return run
  }

  private scheduleStartRetry(entry: RuntimeWatch, error: unknown): boolean {
    if (this.closed || entry.store.stopped || entry.runtimeStopped) return false
    if (!retryable(error)) return false
    const delay = reconnectDelayMs(entry.retryAttempt, 1000)
    entry.retryAttempt += 1
    entry.diagnostic = failureDiagnostic(error)
    entry.accepting = true
    clearTimeout(entry.startRetryTimer)
    entry.startRetryTimer = setTimeout(() => {
      entry.startRetryTimer = undefined
      if (this.closed || entry.store.stopped || entry.runtimeStopped) return
      void this.serializeEntry(entry, () => this.startEntry(entry)).catch(() => {})
    }, delay)
    void entry.store.setStatus("retrying", entry.diagnostic).catch(() => {})
    this.notify(entry)
    return true
  }

  private startEntry(entry: RuntimeWatch, signal?: AbortSignal): Promise<void> {
    if (entry.starting) return entry.starting
    if (this.closed || entry.store.stopped || entry.runtimeStopped) return Promise.resolve()
    if (signal?.aborted) return Promise.reject(signal.reason)
    if (entry.runner && entry.runner.status !== "stopped") return Promise.resolve()
    clearTimeout(entry.startRetryTimer)
    entry.startRetryTimer = undefined
    entry.accepting = true
    entry.starting = (async () => {
      const id = entry.store.definition.id
      const prev = entry.runner
      entry.runner = undefined
      entry.store.detachTransport()
      if (prev) await prev.close().catch(() => {})
      try {
        await withAbort(entry.store.setStatus("starting"), signal)
        const connection = await withAbort(this.connection(entry.store.definition.server), signal)
        await withAbort(connection.ready, signal)
        if (this.closed || !entry.accepting || entry.store.stopped) return
        if (entry.runner) await withAbort(connection.client.refresh(), signal)
        const definition = entry.store.definition
        const descriptor = this.descriptor(connection.client, definition.name)
        const mode = definition.autoMode
          ? preferredMode(descriptor, Boolean(this.options.webhook))
          : definition.mode
        if (mode !== definition.mode || definition.autoMode) {
          await withAbort(entry.store.updateDefinition({ mode, autoMode: false }), signal)
        }
        if (mode === "webhook") await withAbort(this.ensureReceiver(), signal)
        const current = entry.store.definition
        const identity = current.mode === "webhook" ? await withAbort(this.webhookIdentity(entry), signal) : undefined
        entry.store.setClientArms({
          onDeliver: observation => this.deliverObservation(entry, observation),
          onCheckpoint: cursor => this.checkpointWrite(entry, cursor),
          onNotifyStatus: status => this.notifyClientStatus(entry, status),
        })
        const runner = connection.client.createRunner(
          {
            watchId: id,
            mode: current.mode,
            name: current.name,
            args: current.arguments,
            cursor: entry.store.cursor,
            maxEvents: current.maxEvents,
            ...(current.maxAgeMs === undefined ? {} : { maxAgeMs: current.maxAgeMs }),
            ...(current.ttlMs === undefined ? {} : { ttlMs: current.ttlMs }),
            ...(identity === undefined ? {} : { webhook: { identity } }),
          },
          msg => entry.store.dispatchClient(msg),
        )
        entry.runner = runner
        await entry.store.attachTransport(runner)
        await runner.start()
        void runner.closed.then(
          () => {},
          error => {
            if (this.closed || !entry.accepting || entry.store.stopped || entry.runner !== runner) return
            entry.runner = undefined
            entry.store.detachTransport()
            void runner.close().catch(() => {})
            if (this.scheduleStartRetry(entry, error)) return
            entry.accepting = false
            entry.diagnostic = failureDiagnostic(error instanceof Error ? error : new Error(String(error)))
            void entry.store.setStatus("failed", entry.diagnostic).catch(() => undefined).finally(() => this.notify(entry))
          },
        )
        const settled = await withAbort(entry.store.clientSettled(), signal).catch(() => undefined)
        if (this.closed || !entry.accepting || entry.store.stopped || entry.runner !== runner) return
        if (!settled || settled.status.state === "failed") {
          const reason = settled?.status.state === "failed" ? settled.status.reason : "client did not become active"
          const closing = entry.runner
          entry.runner = undefined
          entry.store.detachTransport()
          if (closing) await closing.close().catch(() => {})
          if (settled?.status.state !== "failed" && this.scheduleStartRetry(entry, new Error(reason))) return
          entry.accepting = false
          entry.diagnostic = reason
          await entry.store.setStatus("failed", reason).catch(() => {})
          this.notify(entry)
          return
        }
        entry.retryAttempt = 0
        entry.diagnostic = undefined
        await withAbort(entry.store.setStatus("active", undefined), signal)
        this.scheduleFlush(entry)
        this.notify(entry)
        return
      } catch (error) {
        const runner = entry.runner
        entry.runner = undefined
        entry.store.detachTransport()
        if (runner) await runner.close().catch(() => {})
        if (signal?.aborted) throw error
        if (this.closed || entry.store.stopped || !entry.accepting) return
        if (this.scheduleStartRetry(entry, error)) return
        entry.accepting = false
        entry.diagnostic = failureDiagnostic(error)
        await entry.store.setStatus("failed", entry.diagnostic)
        this.notify(entry)
      }
    })().finally(() => {
      entry.starting = undefined
    })
    return entry.starting
  }

  private async accept(entry: RuntimeWatch, observation: Observation): Promise<void> {
    if (this.closed || !entry.accepting) throw new WatchRequestError("Watch stopped")
    if (observation.type === "status") {
      if (observation.status === "retrying") await entry.store.setStatus("retrying")
      if (observation.status === "stopped") {
        entry.accepting = false
        await entry.store.setStatus("stopped")
      }
      if (observation.status === "source-error") entry.diagnostic = failureDiagnostic(observation.error)
      if (observation.status === "webhook-delivery") entry.diagnostic = webhookDiagnostic(observation.deliveryStatus)
      this.notify(entry)
      return
    }
    await entry.store.accept(observation)
    if (observation.type === "event") {
      const mailId = (observation.event.data as { mailId?: unknown } | undefined)?.mailId
      recordDelivery({
        ts: observation.event.timestamp,
        watch: entry.store.definition.id,
        name: observation.event.name,
        event_id: observation.event.eventId,
        cursor: observation.event.cursor ?? null,
        mail_id: typeof mailId === "string" ? mailId : null,
        rungDir: rungDirForStateDir(this.stateDir),
      })
    }
    entry.diagnostic = undefined
    this.scheduleFlush(entry)
    this.notify(entry)
  }

  private mailOwnerMismatch(obs: ObservationDescriptor): string | undefined {
    if (obs.kind !== "event" || obs.name !== "mail.addressed") return undefined
    const pin = seatPin()
    if (pin === undefined || pin === "") return undefined
    const data = (obs.data ?? {}) as { recipient_pin?: unknown; action?: unknown }
    const owner = typeof data.recipient_pin === "string"
      ? data.recipient_pin
      : typeof data.action === "string"
        ? /--as\s+(\S+)/.exec(data.action)?.[1]
        : undefined
    return owner !== undefined && owner !== pin ? owner : undefined
  }

  private async deliverObservation(entry: RuntimeWatch, obs: ObservationDescriptor): Promise<void> {
    if (this.closed || !entry.accepting) return
    const foreign = this.mailOwnerMismatch(obs)
    if (foreign !== undefined) {
      entry.diagnostic = `dropped mail.addressed for ${foreign}; this watch is ${seatPin()}`
      this.notify(entry)
      return
    }
    if (obs.kind === "status") {
      const detail = (obs.detail ?? {}) as {status?: string; error?: unknown; deliveryStatus?: unknown}
      if (detail.status === "source-error" || detail.status === "webhook-delivery") {
        await this.deliverWithRetry(entry, {type: "status", ...detail} as Observation)
      }
      return
    }
    if (obs.kind === "gap") {
      await this.deliverWithRetry(entry, {type: "gap", cursor: obs.cursor ?? null})
      return
    }
    await this.deliverWithRetry(entry, {
      type: "event",
      event: {
        eventId: obs.eventId ?? "",
        name: obs.name ?? entry.store.definition.name,
        timestamp: obs.timestampMs !== undefined ? new Date(obs.timestampMs).toISOString() : new Date().toISOString(),
        data: (obs.data ?? {}) as Record<string, unknown>,
        cursor: obs.cursor ?? null,
      },
    })
  }

  private async deliverWithRetry(entry: RuntimeWatch, observation: Observation): Promise<void> {
    const id = entry.store.definition.id
    const pending = this.pendingRedelivery.get(id)
    if (pending !== undefined && pending.length > 0) {
      pending.push(observation)
      await this.flushPending(entry)
      return
    }
    try {
      await this.accept(entry, observation)
    } catch (error) {
      if (retryable(error) && !this.closed && entry.accepting) {
        const queue = this.pendingRedelivery.get(id) ?? []
        queue.push(observation)
        this.pendingRedelivery.set(id, queue)
        await this.flushPending(entry)
        return
      }
      throw error
    }
  }

  private async flushPending(entry: RuntimeWatch): Promise<void> {
    const id = entry.store.definition.id
    if (this.flushingRedelivery.has(id)) return
    this.flushingRedelivery.add(id)
    try {
      const pending = this.pendingRedelivery.get(id)
      if (!pending || pending.length === 0) return
      while (pending.length > 0) {
        if (this.closed || !entry.accepting) return
        try {
          await this.accept(entry, pending[0]!)
          pending.shift()
        } catch (error) {
          if (retryable(error)) return
          throw error
        }
      }
    } finally {
      this.flushingRedelivery.delete(id)
    }
  }

  private async checkpointWrite(entry: RuntimeWatch, cursor: string | null): Promise<void> {
    if (this.closed || !entry.accepting) return
    await this.flushPending(entry)
    if ((this.pendingRedelivery.get(entry.store.definition.id)?.length ?? 0) > 0) return
    // A cursor only becomes ours once its events are delivered. Until a
    // root session exists the batch stays pending and the cursor waits.
    if (entry.store.pendingCount > 0) {
      entry.deferredCursor = cursor
      return
    }
    await entry.store.setCursor(cursor)
  }

  private async notifyClientStatus(entry: RuntimeWatch, status: ClientModel["status"]): Promise<void> {
    if (status.state === "active") {
      if (this.closed || !entry.accepting) return
      entry.retryAttempt = 0
      entry.diagnostic = undefined
      try {
        await entry.store.setStatus("active")
      } catch (error) {
        entry.accepting = false
        entry.diagnostic = failureDiagnostic(error)
        const runner = entry.runner
        entry.runner = undefined
        entry.store.detachTransport()
        if (runner) await runner.close().catch(() => {})
        await entry.store.setStatus("failed", entry.diagnostic).catch(() => {})
        this.notify(entry)
        return
      }
      this.scheduleFlush(entry)
      this.notify(entry)
    } else if (status.state === "retrying") {
      if (this.closed || !entry.accepting) return
      entry.diagnostic = entry.store.clientFailure
      await entry.store.setStatus("retrying", entry.diagnostic).catch(() => {})
      this.notify(entry)
    } else if (status.state === "failed") {
      if (this.closed || !entry.accepting) return
      entry.accepting = false
      entry.diagnostic = status.reason
      await entry.store.setStatus("failed", status.reason).catch(() => {})
      this.notify(entry)
    }
  }

  private scheduleFlush(entry: RuntimeWatch, delay = this.options.batchMs) {
    if (this.closed || entry.flushing || entry.flushTimer) return
    entry.flushTimer = setTimeout(() => {
      entry.flushTimer = undefined
      void this.flush(entry)
    }, delay)
  }

  private async flush(entry: RuntimeWatch): Promise<void> {
    if (this.closed || entry.flushing || entry.store.pendingCount === 0) return
    const controller = new AbortController()
    entry.flushController = controller
    const timeout = setTimeout(() => controller.abort(new Error("MCP event delivery timed out")), this.options.deliveryTimeoutMs)
    entry.flushing = (async () => {
      let retry = false
      let waitingForSession = false
      try {
        await deliverBatch(this.context.session, entry.store, this.directory, this.options.payload, controller.signal)
        if (entry.deferredCursor !== undefined && entry.store.pendingCount === 0) {
          await entry.store.setCursor(entry.deferredCursor)
          entry.deferredCursor = undefined
        }
        entry.retryAttempt = 0
        entry.diagnostic = undefined
        if (!entry.store.stopped && entry.accepting) await entry.store.setStatus("active")
        await this.flushPending(entry)
      } catch (error) {
        retry = true
        entry.diagnostic = failureDiagnostic(error)
        waitingForSession = error instanceof NoSessionError
        if (!waitingForSession) entry.retryAttempt += 1
        const exhausted = entry.retryAttempt > this.options.maxDeliveryRetries
        if (exhausted) entry.accepting = false
        if (!entry.store.stopped && entry.accepting) {
          await entry.store.setStatus("retrying", waitingForSession ? "waiting for a root OpenCode session" : entry.diagnostic)
        } else if (exhausted && !entry.store.stopped) {
          await entry.store.setStatus("failed", entry.diagnostic).catch(() => {})
        }
      } finally {
        clearTimeout(timeout)
        if (entry.flushController === controller) entry.flushController = undefined
        entry.flushing = undefined
        this.notify(entry)
        if (retry && entry.accepting && !entry.store.stopped && entry.store.pendingCount > 0) {
          this.scheduleFlush(entry, waitingForSession ? 1000 : Math.min(30_000, 1000 * 2 ** entry.retryAttempt))
        }
      }
    })().catch(() => {})
    await entry.flushing
  }

  async discover(server?: string, signal?: AbortSignal): Promise<Array<{ server: string; events?: EventDescriptor[]; unavailable?: string[]; error?: string }>> {
    signal?.throwIfAborted()
    const names = server ? [server] : Object.keys(this.options.servers)
    return Promise.all(names.map(async (name) => {
      try {
        const connection = await withAbort(this.connection(name), signal)
        await withAbort(connection.ready, signal)
        const events = await withAbort(connection.client.refresh(), signal)
        return { server: name, events, unavailable: connection.client.catalogIssues.map((issue) => issue.name) }
      } catch (error) {
        return { server: name, error: failureDiagnostic(error) }
      }
    }))
  }

  private duplicate(input: WatchInput & { mode: DeliveryMode }): RuntimeWatch | undefined {
    const key = canonical([input.server, input.name, input.arguments, input.mode])
    return [...this.watches.values()].find((entry) => {
      const definition = entry.store.definition
      return entry.accepting && canonical([definition.server, definition.name, definition.arguments, definition.mode]) === key
    })
  }

  async create(input: WatchInput, signal?: AbortSignal): Promise<WatchSummary> {
    if (this.closed) throw new WatchRequestError("The MCP Events plugin is closed")
    signal?.throwIfAborted()
    if (!this.started) await withAbort(this.start(), signal)
    const connection = await withAbort(this.connection(input.server), signal)
    await withAbort(connection.ready, signal)
    const descriptor = this.descriptor(connection.client, input.name)
    const mode = input.mode ?? preferredMode(descriptor, Boolean(this.options.webhook))
    if (mode === "webhook") await withAbort(this.ensureReceiver(), signal)
    const resolved = { ...input, mode }
    const existing = this.duplicate(resolved)
    if (existing) {
      if (input.sessionID !== undefined && !(await withAbort(existing.store.bindSessionID(input.sessionID), signal))) {
        throw new WatchRequestError("This subscription is already bound to a different session")
      }
      return this.summary(existing.store.definition.id)!
    }
    const id = `watch_${randomUUID()}`
    const entry = await withAbort(this.createConfigured({ ...resolved, id }), signal)
    try {
      await withAbort(this.startEntry(entry, signal), signal)
      const summary = this.summary(id)
      if (this.closed || !summary || summary.status === "failed") {
        throw new WatchRequestError(this.closed ? "The MCP Events plugin is closed" : entry.diagnostic ?? "The event watch did not start")
      }
      return summary
    } catch (error) {
      await this.stopEntry(entry, false).catch(() => {})
      if (entry.store.pendingCount === 0) {
        this.watches.delete(id)
        await entry.store.destroy().catch(() => {})
      }
      throw error
    }
  }

  async update(id: string, patch: Pick<WatchInput, "sessionDelivery" | "payload" | "maxEvents" | "maxAgeMs" | "ttlMs">, signal?: AbortSignal): Promise<WatchSummary> {
    const entry = this.watches.get(id)
    if (!entry) throw new WatchRequestError(`Unknown watch: ${id}`)
    signal?.throwIfAborted()
    return this.serializeEntry(entry, async () => {
      signal?.throwIfAborted()
      const clean: Partial<Pick<ResolvedWatchDefinition, "sessionDelivery" | "payload" | "maxEvents" | "maxAgeMs" | "ttlMs">> = {}
      if (patch.sessionDelivery !== undefined) clean.sessionDelivery = patch.sessionDelivery
      if (patch.payload !== undefined) clean.payload = patch.payload
      if (patch.maxEvents !== undefined) clean.maxEvents = patch.maxEvents
      if (patch.maxAgeMs !== undefined) clean.maxAgeMs = patch.maxAgeMs
      if (patch.ttlMs !== undefined) clean.ttlMs = patch.ttlMs
      await withAbort(entry.store.updateDefinition(clean), signal)
      const transportUpdate = patch.maxEvents !== undefined || patch.maxAgeMs !== undefined || patch.ttlMs !== undefined
      if (transportUpdate && !entry.store.stopped) await withAbort(this.restartRunning(entry, signal), signal)
      this.scheduleFlush(entry)
      this.notify(entry)
      return this.summary(id)!
    })
  }

  async stop(id: string, persist = true, signal?: AbortSignal): Promise<WatchSummary> {
    const entry = this.watches.get(id)
    if (!entry) throw new WatchRequestError(`Unknown watch: ${id}`)
    signal?.throwIfAborted()
    return this.serializeEntry(entry, async () => {
      signal?.throwIfAborted()
      await this.stopEntry(entry, persist)
      entry.runtimeStopped = true
      return this.summary(id)!
    })
  }

  private async stopEntry(entry: RuntimeWatch, persist: boolean): Promise<void> {
    let failure: unknown
    if (persist) {
      try { await entry.store.setStopped(true) }
      catch (error) { failure = error }
    }
    try {
      clearTimeout(entry.startRetryTimer)
      entry.startRetryTimer = undefined
      const runner = entry.runner
      entry.runner = undefined
      entry.store.detachTransport()
      this.pendingRedelivery.delete(entry.store.definition.id)
      if (runner) await runner.close().catch(() => {})
      await entry.starting
      const late = this.watches.get(entry.store.definition.id)?.runner
      entry.runner = undefined
      if (late) await late.close().catch(() => {})
      await entry.store.setStatus("stopped")
    } catch (error) {
      failure ??= error
    }
    entry.accepting = false
    this.scheduleFlush(entry)
    this.notify(entry)
    if (failure !== undefined) throw failure
  }

  private async restartRunning(entry: RuntimeWatch, signal?: AbortSignal): Promise<void> {
    const runner = entry.runner
    entry.runner = undefined
    entry.store.detachTransport()
    await withAbort((async () => { if (runner) await runner.close().catch(() => {}) })(), signal)
    await withAbort(entry.starting ?? Promise.resolve(), signal)
    await this.startEntry(entry, signal)
  }

  async restart(id: string, signal?: AbortSignal): Promise<WatchSummary> {
    const entry = this.watches.get(id)
    if (!entry) throw new WatchRequestError(`Unknown watch: ${id}`)
    signal?.throwIfAborted()
    return this.serializeEntry(entry, async () => {
      signal?.throwIfAborted()
      await withAbort(entry.store.setStopped(false), signal)
      entry.runtimeStopped = false
      entry.retryAttempt = 0
      await this.restartRunning(entry, signal)
      return this.summary(id)!
    })
  }

  summary(id: string): WatchSummary | undefined {
    const entry = this.watches.get(id)
    if (!entry) return undefined
    const definition = entry.store.definition
    return {
      id: definition.id,
      server: definition.server,
      name: definition.name,
      mode: definition.mode,
      status: entry.store.status,
      cursor: entry.store.cursor,
      pending: entry.store.pendingCount,
      ...(entry.store.sessionID === undefined ? {} : { sessionID: entry.store.sessionID }),
      ...(entry.diagnostic === undefined ? {} : { diagnostic: entry.diagnostic }),
    }
  }

  list(): WatchSummary[] {
    return [...this.watches.keys()].flatMap((id) => {
      const summary = this.summary(id)
      return summary ? [summary] : []
    })
  }

  statusText(): string {
    const lines = this.list().map((watch) =>
      `${watch.id}: ${watch.status} — ${watch.server} / ${watch.name} (${watch.mode}); ${watch.pending} pending${watch.diagnostic ? `; ${watch.diagnostic}` : ""}`,
    )
    return [`MCP Events: ${this.list().length} watch(es).`, ...lines, ...this.warnings].join("\n")
  }

  private async closeConnections(): Promise<void> {
    if (this.stopping) return this.stopping
    const clients = [...this.connections.values()]
    this.connections.clear()
    const receiver = this.receiver
    this.receiver = undefined
    this.stopping = (async () => {
      await Promise.allSettled(clients.map(({ client }) => client.close()))
      await receiver?.close().catch(() => {})
    })().finally(() => {
      this.stopping = undefined
    })
    return this.stopping
  }

  close(): Promise<void> {
    if (this.closing) return this.closing
    this.closed = true
    this.lifetime.abort(new WatchRequestError("The MCP Events plugin is closed"))
    const startup = this.startup
    this.closing = (async () => {
      if (startup) await startup.catch(() => {})
      for (const entry of this.watches.values()) {
        entry.accepting = false
        entry.flushController?.abort(new WatchRequestError("The MCP Events plugin is closed"))
        clearTimeout(entry.flushTimer)
        entry.flushTimer = undefined
        clearTimeout(entry.startRetryTimer)
        entry.startRetryTimer = undefined
        this.pendingRedelivery.delete(entry.store.definition.id)
      }
      await Promise.allSettled([...this.watches.values()].map((entry) => {
        const runner = entry.runner
        entry.runner = undefined
        entry.store.detachTransport()
        return runner?.close().catch(() => {})
      }))
      await this.closeConnections()
      await Promise.allSettled([...this.watches.values()].flatMap((entry) => [
        ...(entry.starting ? [entry.starting] : []),
        ...(entry.flushing ? [entry.flushing] : []),
        entry.lifecycle,
      ]))
      await this.receiverPromise?.catch(() => {})
      await Promise.allSettled([...this.watches.values()].map((entry) => {
        const runner = entry.runner
        entry.runner = undefined
        entry.store.detachTransport()
        return runner?.close().catch(() => {})
      }))
      await this.closeConnections()
    })()
    return this.closing
  }
}

