import { describe, expect, it, vi } from "vitest"
import { deliverBatch, SessionDeliveryError, type SessionGateway, type SessionInfo } from "../src/session.js"
import { WatchStore, watchStateKey, type MemoryStorage, type StorageJsonValue } from "../src/state.js"
import type { Observation } from "../src/core/client.js"

function observation(eventId: string): Observation {
  return {
    type: "event",
    event: {
      eventId,
      name: "test.event",
      timestamp: "2026-11-26T10:00:00Z",
      data: { message: "PRIVATE BODY" },
      cursor: "cursor-1",
    },
  }
}

describe("delivery recovery", () => {
  it("retries the same frozen batch after a lost synthetic response", async () => {
    const values = new Map<string, StorageJsonValue>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key),
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    const store = await WatchStore.create(storage, watchStateKey("/project", "watch-a"), "/project", {
      id: "watch-a",
      server: "fixture",
      name: "test.event",
      arguments: {},
      mode: "poll",
      sessionID: "ses_test",
      sessionDelivery: "queue",
      maxEvents: 50,
    }, {})
    await store.accept(observation("evt-1"))

    const synthetic = vi.fn()
      .mockRejectedValueOnce(new Error("lost response"))
      .mockResolvedValue({ id: "msg_test" })
    const gateway: SessionGateway = {
      list: async () => ({ data: [] }),
      get: async ({ sessionID }) => ({ id: sessionID, time: { updated: 1 }, location: { directory: "/project" } }),
      synthetic,
    }

    await expect(deliverBatch(gateway, store, "/project", "hint")).rejects.toThrow("did not admit")
    await store.accept(observation("evt-2"))
    await deliverBatch(gateway, store, "/project", "hint")

    expect(synthetic.mock.calls[0]?.[0].id).toBe(synthetic.mock.calls[1]?.[0].id)
    expect(synthetic.mock.calls[1]?.[0].text).toContain("evt-1")
    expect(synthetic.mock.calls[1]?.[0].text).not.toContain("evt-2")

    await deliverBatch(gateway, store, "/project", "hint")
    expect(synthetic.mock.calls[2]?.[0].text).toContain("evt-2")
    expect(store.pendingCount).toBe(0)
  })

  it("rejects on abort during a blocked synthetic call without acknowledging the lease", async () => {
    const values = new Map<string, StorageJsonValue>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key),
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    const key = watchStateKey("/project", "watch-a")
    const store = await WatchStore.create(storage, key, "/project", {
      id: "watch-a",
      server: "fixture",
      name: "test.event",
      arguments: {},
      mode: "poll",
      sessionID: "ses_test",
      sessionDelivery: "queue",
      maxEvents: 50,
    }, {})
    await store.accept(observation("evt-1"))
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<unknown>()
    const get = vi.fn(async ({ sessionID }: { sessionID: string }, options?: { signal?: AbortSignal }) => {
      void options
      return {
        id: sessionID,
        time: { updated: 1 },
        location: { directory: "/project" },
      }
    })
    const synthetic = vi.fn((input: unknown, options?: { signal?: AbortSignal }) => {
      void input
      void options
      entered.resolve()
      return release.promise
    })
    const gateway: SessionGateway = {
      list: async () => ({ data: [] }),
      get,
      synthetic,
    }
    const acknowledgeBatch = vi.spyOn(store, "acknowledgeBatch")
    const controller = new AbortController()
    const reason = new Error("delivery cancelled")
    const delivering = deliverBatch(gateway, store, "/project", "hint", controller.signal)
    await entered.promise

    controller.abort(reason)
    release.resolve({ id: "msg_late" })

    await expect(delivering).rejects.toBe(reason)
    expect(get.mock.calls[0]?.[1]).toEqual({ signal: controller.signal })
    expect(synthetic.mock.calls[0]?.[1]).toEqual({ signal: controller.signal })
    expect(acknowledgeBatch).not.toHaveBeenCalled()
    expect(store.pendingCount).toBe(1)
    expect((await store.beginBatch())?.sessionID).toBe("ses_test")
  })

  it("retries an attempted lease on its frozen session after the watch binding changes", async () => {
    const values = new Map<string, StorageJsonValue>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key),
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    const key = watchStateKey("/project", "watch-a")
    await WatchStore.create(storage, key, "/project", {
      id: "watch-a",
      server: "fixture",
      name: "test.event",
      arguments: {},
      mode: "poll",
      sessionDelivery: "queue",
      maxEvents: 50,
    }, {})
    const selected: SessionInfo = { id: "ses_first", time: { updated: 1 }, location: { directory: "/project" } }
    const list = vi.fn(async () => ({ data: [selected] }))
    const synthetic = vi.fn()
      .mockRejectedValueOnce(new Error("lost response"))
      .mockResolvedValue({ id: "msg_test" })
    const gateway: SessionGateway = {
      list,
      get: async ({ sessionID }) => {
        if (sessionID !== selected.id) throw new Error(`Unexpected session: ${sessionID}`)
        return selected
      },
      synthetic,
    }
    const first = await WatchStore.load(storage, key, {})
    await first?.accept(observation("evt-1"))

    await expect(deliverBatch(gateway, first!, "/project", "hint")).rejects.toThrow("did not admit")
    const restored = await WatchStore.load(storage, key, {})
    expect(restored?.sessionID).toBe(selected.id)
    expect((await restored?.beginBatch())?.sessionID).toBe(selected.id)
    await restored?.replaceSessionID(selected.id, "ses_tool")
    list.mockClear()

    expect(await deliverBatch(gateway, restored!, "/project", "hint")).toBe(selected.id)
    expect(list).not.toHaveBeenCalled()
    expect(synthetic.mock.calls[1]?.[0].sessionID).toBe(selected.id)
    expect(restored?.sessionID).toBe("ses_tool")
    expect(restored?.pendingCount).toBe(0)
  })

  it.each([
    { kind: "deleted", message: "in-flight OpenCode session was deleted" },
    { kind: "archived", message: "in-flight OpenCode session is archived" },
    { kind: "moved", message: "in-flight OpenCode session belongs to a different project" },
  ] as const)("keeps an attempted lease pending when its frozen session is $kind", async ({ kind, message }) => {
    const values = new Map<string, StorageJsonValue>()
    const storage: MemoryStorage = {
      get: async (key) => values.get(key),
      set: async (key, value) => { values.set(key, value) },
      remove: async (key) => { values.delete(key) },
      scan: async () => ({ entries: [] }),
    }
    const key = watchStateKey("/project", "watch-a")
    await WatchStore.create(storage, key, "/project", {
      id: "watch-a",
      server: "fixture",
      name: "test.event",
      arguments: {},
      mode: "poll",
      sessionID: "ses_test",
      sessionDelivery: "queue",
      maxEvents: 50,
    }, {})
    const first = await WatchStore.load(storage, key, {})
    await first?.accept(observation("evt-1"))
    let unavailable = false
    const list = vi.fn(async () => ({
      data: [{ id: "ses_replacement", time: { updated: 2 }, location: { directory: "/project" } }],
    }))
    const synthetic = vi.fn().mockRejectedValue(new Error("lost response"))
    const gateway: SessionGateway = {
      list,
      get: async ({ sessionID }) => {
        if (unavailable && kind === "deleted") {
          throw { _tag: "SessionNotFoundError", sessionID, message: "missing" }
        }
        return {
          id: sessionID,
          time: { updated: 1, ...(unavailable && kind === "archived" ? { archived: 1 } : {}) },
          location: { directory: unavailable && kind === "moved" ? "/other-project" : "/project" },
        }
      },
      synthetic,
    }

    await expect(deliverBatch(gateway, first!, "/project", "hint")).rejects.toThrow("did not admit")
    unavailable = true
    list.mockClear()
    const restored = (await WatchStore.load(storage, key, {}))!
    const replaceSessionID = vi.spyOn(restored, "replaceSessionID")
    const retry = deliverBatch(gateway, restored, "/project", "hint")

    await expect(retry).rejects.toBeInstanceOf(SessionDeliveryError)
    await expect(retry).rejects.toThrow(message)
    expect(list).not.toHaveBeenCalled()
    expect(replaceSessionID).not.toHaveBeenCalled()
    expect(synthetic).toHaveBeenCalledOnce()
    expect(restored.sessionID).toBe("ses_test")
    expect(restored.pendingCount).toBe(1)
    expect((await restored.beginBatch())?.sessionID).toBe("ses_test")
  })
})
