import { describe, expect, it, vi } from "vitest"
import { withAbort } from "../src/async.js"

describe("withAbort", () => {
  it("rejects promptly without cancelling the underlying promise", async () => {
    const controller = new AbortController()
    const operation = Promise.withResolvers<string>()
    const waiting = withAbort(operation.promise, controller.signal)
    controller.abort(new Error("stop"))
    await expect(waiting).rejects.toThrow("stop")
    operation.resolve("late")
    await expect(operation.promise).resolves.toBe("late")
  })

  it("preserves an already aborted reason", async () => {
    const controller = new AbortController()
    const reason = new Error("cancelled")
    controller.abort(reason)
    await expect(withAbort(Promise.resolve("unused"), controller.signal)).rejects.toBe(reason)
  })

  it("removes its abort listener after settlement", async () => {
    const controller = new AbortController()
    const remove = vi.spyOn(controller.signal, "removeEventListener")
    await expect(withAbort(Promise.resolve("ok"), controller.signal)).resolves.toBe("ok")
    expect(remove).toHaveBeenCalledWith("abort", expect.any(Function))
  })
})
