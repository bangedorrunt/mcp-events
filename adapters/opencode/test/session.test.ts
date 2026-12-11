import { describe, expect, it, vi, type Mock } from "vitest"
import { configureSeatIdentity, deliverBatch, inboxDeliveryWatch, type InboxEvent, type InboxEventStream, type SessionGateway, type SessionInfo, type WatchStorePort } from "../src/session.js"

const sessions: SessionInfo[] = [
  {
    id: "ses_busy",
    time: { busy: 200, updated: 200 },
    location: { directory: "/project" },
  },
  {
    id: "ses_idle",
    time: { updated: 300 },
    location: { directory: "/project" },
  },
]

function store(sessionID?: string): WatchStorePort {
  let bound = sessionID
  let batchSessionID: string | undefined
  const bindSessionID = vi.fn(async (id: string) => {
    if (bound !== undefined) return bound === id
    bound = id
    return true
  })
  const replaceSessionID = vi.fn(async (expected: string, replacement: string) => {
    if (bound !== undefined && bound !== expected) return bound
    bound = replacement
    return replacement
  })
  const bindBatchSessionID = vi.fn(async (_batchID: string, id: string) => {
    if (batchSessionID !== undefined) return batchSessionID === id
    batchSessionID = id
    return true
  })
  return {
    definition: {
      id: "watch-a",
      server: "weather",
      name: "weather.alert",
      arguments: {},
      mode: "push",
      sessionDelivery: "queue",
      maxEvents: 50,
    },
    cursor: "cursor-1",
    get sessionID() { return bound },
    beginBatch: async () => ({
      id: "a".repeat(64),
      definition: {
        id: "watch-a",
        server: "weather",
        name: "weather.alert",
        arguments: {},
        mode: "push" as const,
        sessionDelivery: "queue" as const,
        maxEvents: 50,
      },
      cursor: "cursor-1",
      ...(batchSessionID === undefined ? {} : { sessionID: batchSessionID }),
      items: [
        {
          id: "event:evt-1",
          observation: {
            type: "event" as const,
            event: {
              eventId: "evt-1",
              name: "weather.alert",
              timestamp: "2026-11-26T10:00:00Z",
              data: { private: "body" },
              cursor: "cursor-1",
            },
          },
        },
      ],
    }),
    bindSessionID,
    replaceSessionID,
    bindBatchSessionID,
    acknowledgeBatch: vi.fn(async () => {}),
  }
}

function stream(events: InboxEvent[]): InboxEventStream {
  return {
    subscribe: async function* () {
      for (const event of events) yield event
    },
  }
}

describe("inboxDeliveryWatch", () => {
  it("resolves true only for this session's delivered inbox item", async () => {
    const watch = inboxDeliveryWatch(
      stream([
        { type: "session.inbox.delivered", data: { sessionID: "ses_other", inboxID: "msg_other" } },
        { type: "session.inbox.delivered", data: { sessionID: "ses_seat", inboxID: "msg_seat" } },
      ]),
      "ses_seat",
      undefined,
    )
    expect(await watch.wait("msg_seat")).toBe(true)
    watch.close()
  })

  it("resolves false when the item is never delivered", async () => {
    const watch = inboxDeliveryWatch(stream([]), "ses_seat", undefined, 5)
    expect(await watch.wait("msg_missing")).toBe(false)
    watch.close()
  })

  it("resolves false when the stream ignores the timeout", async () => {
    const stalled: InboxEventStream = {
      subscribe: () => ({
        [Symbol.asyncIterator]: () => ({ next: () => new Promise<IteratorResult<InboxEvent>>(() => {}) }),
      }),
    }
    const watch = inboxDeliveryWatch(stalled, "ses_seat", undefined, 5)
    expect(await watch.wait("msg_missing")).toBe(false)
    watch.close()
  })
})

describe("deliverBatch", () => {
  it("targets the busy root session and admits one queued synthetic message", async () => {
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const gateway: SessionGateway = {
      list: async () => ({ data: sessions }),
      get: async ({ sessionID }) => {
        const session = sessions.find((item) => item.id === sessionID)
        if (!session) throw new Error("missing session")
        return session
      },
      synthetic,
    }
    const state = store()

    expect(await deliverBatch(gateway, state, "/project", "hint")).toBe("ses_busy")

    expect(state.bindSessionID).toHaveBeenCalledWith("ses_busy")
    expect(synthetic).toHaveBeenCalledOnce()
    expect(synthetic.mock.calls[0]?.[0]).toMatchObject({
      sessionID: "ses_busy",
      delivery: "queue",
      resume: true,
      metadata: { source: "mcp-events", eventIds: ["evt-1"] },
    })
    expect(synthetic.mock.calls[0]?.[0]?.id).toMatch(/^msg_mcp_[a-f0-9]+$/)
    expect(synthetic.mock.calls[0]?.[0]?.text).not.toContain("body")
    expect(state.acknowledgeBatch).toHaveBeenCalledWith("a".repeat(64))
  })

  it("does not acknowledge an idle hand-over that never starts a turn", async () => {
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_admitted" }))
    const close = vi.fn()
    const gateway: SessionGateway = {
      list: async () => ({ data: [sessions[1]!] }),
      get: async ({ sessionID }) => ({ ...sessions[1]!, id: sessionID }),
      synthetic,
      waitDelivered: () => ({ wait: async () => false, close }),
    }
    const state = store()

    await expect(deliverBatch(gateway, state, "/project", "hint")).rejects.toThrow("no turn started")
    expect(state.acknowledgeBatch).not.toHaveBeenCalled()
    expect(close).toHaveBeenCalledOnce()
  })

  it("acknowledges an idle hand-over only after its inbox item is delivered", async () => {
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_admitted" }))
    const wait = vi.fn(async (id: string) => id === "msg_admitted")
    const gateway: SessionGateway = {
      list: async () => ({ data: [sessions[1]!] }),
      get: async ({ sessionID }) => ({ ...sessions[1]!, id: sessionID }),
      synthetic,
      waitDelivered: () => ({ wait, close: vi.fn() }),
    }
    const state = store()

    expect(await deliverBatch(gateway, state, "/project", "hint")).toBe("ses_idle")
    expect(wait).toHaveBeenCalledWith("msg_admitted")
    expect(state.acknowledgeBatch).toHaveBeenCalledWith("a".repeat(64))
  })

  it("steers an idle session so the wake starts a turn", async () => {
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const gateway: SessionGateway = {
      list: async () => ({ data: [sessions[1]!] }),
      get: async ({ sessionID }) => ({ ...sessions[1]!, id: sessionID }),
      synthetic,
      waitDelivered: () => ({ wait: async () => true, close: vi.fn() }),
    }

    expect(await deliverBatch(gateway, store(), "/project", "hint")).toBe("ses_idle")
    expect(synthetic.mock.calls[0]?.[0]?.delivery).toBe("steer")
  })

  it("does not attempt durable admission when the signal is already aborted", async () => {
    const controller = new AbortController()
    const reason = new Error("delivery cancelled")
    controller.abort(reason)
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const gateway: SessionGateway = {
      list: async () => ({ data: sessions }),
      get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
      synthetic,
    }
    const state = store("ses_saved")

    await expect(deliverBatch(gateway, state, "/project", "hint", controller.signal)).rejects.toBe(reason)
    expect(synthetic).not.toHaveBeenCalled()
    expect(state.acknowledgeBatch).not.toHaveBeenCalled()
  })

  it.each(["deleted", "archived"] as const)("recovers a %s bound session inside the same project", async (kind) => {
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const replacement: SessionInfo = { id: "ses_replacement", time: { updated: 1 }, location: { directory: "/project" } }
    const gateway: SessionGateway = {
      list: async () => ({ data: [replacement] }),
      get: async ({ sessionID }) => {
        if (kind === "deleted") throw { _tag: "SessionNotFoundError", sessionID, message: `Session not found: ${sessionID}` }
        return { id: sessionID, archived: true, time: { updated: 1 }, location: { directory: "/project" } }
      },
      synthetic,
    }
    const state = store("ses_unavailable")

    expect(await deliverBatch(gateway, state, "/project", "hint")).toBe("ses_replacement")
    expect(state.replaceSessionID).toHaveBeenCalledWith("ses_unavailable", "ses_replacement")
    expect(synthetic.mock.calls[0]?.[0]?.sessionID).toBe("ses_replacement")
  })

  it("ignores sessions archived through OpenCode time metadata when selecting", async () => {
    const archived: SessionInfo = {
      id: "ses_archived",
      time: { busy: 999, updated: 999, archived: 1 },
      location: { directory: "/project" },
    }
    const available: SessionInfo = { id: "ses_available", time: { updated: 1 }, location: { directory: "/project" } }
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const gateway: SessionGateway = {
      list: async () => ({ data: [archived, available] }),
      get: async ({ sessionID }) => {
        if (sessionID === available.id) return available
        throw new Error(`Unexpected session: ${sessionID}`)
      },
      synthetic,
    }

    expect(await deliverBatch(gateway, store(), "/project", "hint")).toBe(available.id)
    expect(synthetic.mock.calls[0]?.[0]?.sessionID).toBe(available.id)
  })

  it("recovers a bound session archived through OpenCode time metadata", async () => {
    const archived: SessionInfo = {
      id: "ses_archived",
      time: { updated: 1, archived: 1 },
      location: { directory: "/project" },
    }
    const replacement: SessionInfo = { id: "ses_replacement", time: { updated: 2 }, location: { directory: "/project" } }
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const gateway: SessionGateway = {
      list: async () => ({ data: [replacement] }),
      get: async ({ sessionID }) => sessionID === archived.id ? archived : replacement,
      synthetic,
    }
    const state = store(archived.id)

    expect(await deliverBatch(gateway, state, "/project", "hint")).toBe(replacement.id)
    expect(state.replaceSessionID).toHaveBeenCalledWith(archived.id, replacement.id)
    expect(synthetic.mock.calls[0]?.[0]?.sessionID).toBe(replacement.id)
  })

  it("resolves a stale binding to this seat's session, never another pin's newest", async () => {
    configureSeatIdentity({ sessionID: "ses_seat", pin: "PinB" })
    try {
      const seat: SessionInfo = { id: "ses_seat", time: { updated: 1 }, location: { directory: "/project" } }
      const other: SessionInfo = { id: "ses_other", time: { updated: 999 }, location: { directory: "/project" } }
      const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
      const gateway: SessionGateway = {
        list: async () => ({ data: [other, seat] }),
        get: async ({ sessionID }) => {
          if (sessionID === seat.id) return seat
          if (sessionID === other.id) return other
          throw { _tag: "SessionNotFoundError", sessionID, message: `Session not found: ${sessionID}` }
        },
        synthetic,
      }
      const state = store("ses_stale")

      expect(await deliverBatch(gateway, state, "/project", "hint")).toBe("ses_seat")
      expect(state.replaceSessionID).toHaveBeenCalledWith("ses_stale", "ses_seat")
      expect(synthetic.mock.calls[0]?.[0]?.sessionID).toBe("ses_seat")
    } finally {
      configureSeatIdentity({})
    }
  })

  it("rebinds a live-but-stale binding to this seat's current session", async () => {
    configureSeatIdentity({ sessionID: "ses_current", pin: "PinA" })
    try {
      const stale: SessionInfo = { id: "ses_stale", metadata: { pin: "PinA" }, time: { updated: 9 }, location: { directory: "/project" } }
      const current: SessionInfo = { id: "ses_current", metadata: { pin: "PinA" }, time: { updated: 1 }, location: { directory: "/project" } }
      const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
      const gateway: SessionGateway = {
        list: async () => ({ data: [stale, current] }),
        get: async ({ sessionID }) => sessionID === current.id ? current : stale,
        synthetic,
      }
      const state = store("ses_stale")

      expect(await deliverBatch(gateway, state, "/project", "hint")).toBe("ses_current")
      expect(state.replaceSessionID).toHaveBeenCalledWith("ses_stale", "ses_current")
      expect(synthetic.mock.calls[0]?.[0]?.sessionID).toBe("ses_current")
    } finally {
      configureSeatIdentity({})
    }
  })

  it("keeps a tool binding that wins while initial session selection is pending", async () => {
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const selected: SessionInfo = { id: "ses_selected", time: { updated: 1 }, location: { directory: "/project" } }
    const winner: SessionInfo = { id: "ses_tool", time: { updated: 2 }, location: { directory: "/project" } }
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const gateway: SessionGateway = {
      list: async () => {
        entered.resolve()
        await release.promise
        return { data: [selected] }
      },
      get: async ({ sessionID }) => {
        if (sessionID === winner.id) return winner
        throw new Error(`Unexpected session: ${sessionID}`)
      },
      synthetic,
    }
    const state = store()
    const delivering = deliverBatch(gateway, state, "/project", "hint")
    await entered.promise
    expect(await state.bindSessionID(winner.id)).toBe(true)
    release.resolve()

    expect(await delivering).toBe(winner.id)
    expect(state.sessionID).toBe(winner.id)
    expect(synthetic.mock.calls[0]?.[0]?.sessionID).toBe(winner.id)
  })

  it("does not overwrite a replacement binding that wins during recovery", async () => {
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const selected: SessionInfo = { id: "ses_selected", time: { updated: 1 }, location: { directory: "/project" } }
    const winner: SessionInfo = { id: "ses_other", time: { updated: 2 }, location: { directory: "/project" } }
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const gateway: SessionGateway = {
      list: async () => {
        entered.resolve()
        await release.promise
        return { data: [selected] }
      },
      get: async ({ sessionID }) => {
        if (sessionID === "ses_dead") throw { _tag: "SessionNotFoundError", sessionID, message: "missing" }
        if (sessionID === winner.id) return winner
        throw new Error(`Unexpected session: ${sessionID}`)
      },
      synthetic,
    }
    const state = store("ses_dead")
    const delivering = deliverBatch(gateway, state, "/project", "hint")
    await entered.promise
    expect(await state.replaceSessionID("ses_dead", winner.id)).toBe(winner.id)
    release.resolve()

    expect(await delivering).toBe(winner.id)
    expect(state.sessionID).toBe(winner.id)
    expect(synthetic.mock.calls[0]?.[0]?.sessionID).toBe(winner.id)
  })

  it("keeps the saved binding when a session lookup fails for another reason", async () => {
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const list = vi.fn(async () => ({ data: sessions }))
    const state = store("ses_saved")
    const gateway: SessionGateway = {
      list,
      get: async () => { throw new Error("host unavailable") },
      synthetic,
    }

    await expect(deliverBatch(gateway, state, "/project", "hint")).rejects.toThrow("host unavailable")
    expect(state.sessionID).toBe("ses_saved")
    expect(state.replaceSessionID).not.toHaveBeenCalled()
    expect(list).not.toHaveBeenCalled()
    expect(synthetic).not.toHaveBeenCalled()
  })

  it("refuses to deliver to a saved session that moved to another project", async () => {
    const synthetic: Mock<SessionGateway["synthetic"]> = vi.fn(async () => ({ id: "msg_test" }))
    const gateway: SessionGateway = {
      list: async () => ({ data: [] }),
      get: async ({ sessionID }) => ({
        id: sessionID,
        time: { updated: 1 },
        location: { directory: "/other-project" },
      }),
      synthetic,
    }

    await expect(deliverBatch(gateway, store("ses_moved"), "/project", "hint")).rejects.toThrow("different project")
    expect(synthetic).not.toHaveBeenCalled()
  })
})
