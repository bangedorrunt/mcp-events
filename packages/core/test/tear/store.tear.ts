/**
 * Model test for the core state store: two bridges share one store dir, mail
 * events arrive and replay, bridges claim, ack, renew and release batches,
 * the clock moves past the claim ceiling, and the store restarts from disk.
 *
 *   npx tear test packages/core/test/tear/store.tear.ts --runs 300
 *   npx tear test packages/core/test/tear/store.tear.ts --plant-bug --runs 300
 *
 * The same NoRepeat, NoLoss and StaleAck rules as spec/seen_ids.spock, run
 * against the real store.
 */
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { choice, expect, host, test, type Choice } from "@anomaly/tear/mbt";
import { openStateStore, scopedEventPendingId, type StateStore } from "../../src/state/store.js";
import { acquireStateLock, type LockHandle } from "../../src/state/lock.js";

/** The planted bug: a bridge acks its batch by item id, past the claim fence. */
export const BUG = "stale-ack-accepted";

const OWNERS = ["A", "B"] as const;
type Owner = (typeof OWNERS)[number];
const EVENTS = [0, 1, 2] as const;
const CEILING_MS = 1_000;
const LOCK_STALE_MS = 1_000;
const WATCH = "w";

type Op =
  | { op: "observe"; ev: number }
  | { op: "claim"; owner: Owner }
  | { op: "ack"; owner: Owner }
  | { op: "renew"; owner: Owner }
  | { op: "release"; owner: Owner }
  | { op: "lockAcquire"; owner: Owner }
  | { op: "lockRelease"; owner: Owner }
  | { op: "advance"; ms: number }
  | { op: "restart" };

type Obs =
  | { accepted: boolean }
  | { claimed: string[] }
  | { acked: string[] }
  | { ok: boolean }
  | { locked: boolean }
  | "done";

interface Oracle {
  accepted: string[];
  acked: string[];
  /** Each bridge's batch and when it took or renewed it, by the test clock. */
  claims: Partial<Record<Owner, { items: string[]; at: number }>>;
  /** Current state-lock holder, if any (one lock file shared by both bridges). */
  lockHolder: Owner | undefined;
  now: number;
}

const evId = (ev: number) => `e${ev}`;
const itemId = (ev: number) => scopedEventPendingId(WATCH, evId(ev));

class Bench {
  store!: StateStore;
  now = Date.UTC(2026, 0, 1);
  claimIds: Partial<Record<Owner, string>> = {};
  locks: Partial<Record<Owner, LockHandle>> = {};
  constructor(readonly dir: string, readonly bug: boolean) {}

  async open(): Promise<void> {
    this.store = openStateStore({ storeDir: this.dir, adapter: "pi", now: () => new Date(this.now) });
    await this.store.initialize();
  }

  private itemsOf(claimId: string | undefined): string[] {
    const claim = this.store.readPending().inflight?.find((c) => c.id === claimId);
    return claim?.itemIds ?? [];
  }

  async act(a: Op): Promise<Obs> {
    switch (a.op) {
      case "observe": {
        const eventId = evId(a.ev);
        const r = await this.store.storeBeforeAck({
          watchKey: WATCH,
          observation: { type: "event", event: { eventId, name: "mail", timestamp: new Date(this.now).toISOString(), data: {} } },
          cursor: `c${a.ev}`,
          seenEventId: eventId,
        });
        return { accepted: r.accepted };
      }
      case "claim": {
        const items = await this.store.claimPending({ owner: a.owner, max: 2, ceilingMs: CEILING_MS });
        if (items.length > 0) {
          const mine = (this.store.readPending().inflight ?? []).filter((c) => c.owner === a.owner);
          const newest = mine[mine.length - 1];
          if (newest) this.claimIds[a.owner] = newest.id;
        }
        return { claimed: items.map((i) => i.id) };
      }
      case "ack": {
        const claimId = this.claimIds[a.owner];
        if (claimId === undefined) return { acked: [] };
        const items = this.itemsOf(claimId);
        delete this.claimIds[a.owner];
        try {
          if (this.bug) {
            const known = new Set(this.store.readPending().items.map((i) => i.id));
            const ids = items.filter((id) => known.has(id));
            await this.store.acknowledgePending(ids);
            return { acked: ids };
          }
          await this.store.acknowledgeClaim(claimId, { owner: a.owner });
          return { acked: items };
        } catch {
          return { acked: [] };
        }
      }
      case "renew": {
        const claimId = this.claimIds[a.owner];
        if (claimId === undefined) return { ok: false };
        try {
          await this.store.renewClaim(a.owner, claimId, CEILING_MS);
          return { ok: true };
        } catch {
          delete this.claimIds[a.owner];
          return { ok: false };
        }
      }
      case "release": {
        const claimId = this.claimIds[a.owner];
        delete this.claimIds[a.owner];
        if (claimId === undefined) return { ok: false };
        return { ok: await this.store.releaseClaim(claimId, a.owner) };
      }
      case "lockAcquire": {
        // One lock file, both bridges. Heartbeat off: the holder is stalled
        // (its record ages on the fake clock) but its pid is this live
        // process, so a contender must time out, never take over by age.
        if (this.locks[a.owner]) return { locked: true };
        try {
          this.locks[a.owner] = await acquireStateLock(join(this.dir, "state.lock"), {
            now: () => this.now,
            heartbeatMs: 0,
            timeoutMs: 0,
            staleAfterMs: LOCK_STALE_MS,
            pollMs: 1,
          });
          return { locked: true };
        } catch {
          return { locked: false };
        }
      }
      case "lockRelease": {
        const h = this.locks[a.owner];
        if (!h) return { ok: false };
        delete this.locks[a.owner];
        h.release();
        return { ok: true };
      }
      case "advance":
        this.now += a.ms;
        return "done";
      case "restart":
        this.claimIds = {};
        await this.open();
        return "done";
    }
  }
}

export const storeHost = host<Bench, Op, Obs, { pending: string[] }>({
  async open(ctx) {
    const root = ctx.dataDir && ctx.dataDir.length > 0 ? ctx.dataDir : tmpdir();
    const bench = new Bench(mkdtempSync(join(root, "store-")), ctx.bug === BUG);
    await bench.open();
    return bench;
  },
  act: (bench, action) => bench.act(action),
  observe: (bench) => ({ pending: bench.store.readPending().items.map((i) => i.id) }),
});

const live = (s: Oracle, o: Owner) => {
  const c = s.claims[o];
  return c !== undefined && s.now - c.at <= CEILING_MS ? c : undefined;
};

export default test<{ store: Op }, Oracle, { store: typeof storeHost }>({
  id: "events-store",
  description: "store-before-ack, fenced claims and seen ids across restart",
  maxSteps: 24,
  bug: BUG,
  hosts: { store: storeHost },
  state: (): Oracle => ({ accepted: [], acked: [], claims: {}, lockHolder: undefined, now: 0 }),

  choices() {
    const out: Choice<{ store: Op }>[] = [];
    for (const ev of EVENTS) out.push(choice({ store: { op: "observe", ev } }, 2));
    for (const owner of OWNERS) {
      out.push(choice({ store: { op: "claim", owner } }, 2));
      out.push(choice({ store: { op: "ack", owner } }, 2));
      out.push(choice({ store: { op: "renew", owner } }));
      out.push(choice({ store: { op: "release", owner } }));
      out.push(choice({ store: { op: "lockAcquire", owner } }));
      out.push(choice({ store: { op: "lockRelease", owner } }));
    }
    out.push(choice({ store: { op: "advance", ms: 600 } }));
    out.push(choice({ store: { op: "advance", ms: 1_500 } }));
    out.push(choice({ store: { op: "restart" } }));
    return out;
  },

  act(w, action) {
    const a = action.store;
    if (a.op === "advance") w.state.now += a.ms;
    if (a.op === "restart") w.state.claims = {};
    w.hosts.store.send(a);
  },

  reply(w, sent, reply) {
    const s = w.state;
    const a = sent.action;
    switch (a.op) {
      case "observe": {
        const id = itemId(a.ev);
        const first = !s.accepted.includes(id);
        expect((reply as { accepted: boolean }).accepted, "store-once").toEqual(first);
        if (first) s.accepted.push(id);
        return;
      }
      case "claim": {
        const claimed = (reply as { claimed: string[] }).claimed;
        for (const other of OWNERS) {
          if (other === a.owner) continue;
          const held = live(s, other)?.items ?? [];
          const stolen = claimed.filter((id) => held.includes(id));
          expect(stolen, "no-steal").toEqual([]);
        }
        if (claimed.length > 0) s.claims[a.owner] = { items: claimed, at: s.now };
        return;
      }
      case "ack": {
        const acked = (reply as { acked: string[] }).acked;
        for (const id of acked) {
          expect(s.acked.includes(id), `ack-once ${id}`).toEqual(false);
          s.acked.push(id);
        }
        if (acked.length > 0) {
          expect(live(s, a.owner) !== undefined, "ack-needs-live-claim").toEqual(true);
        }
        delete s.claims[a.owner];
        return;
      }
      case "renew":
        if ((reply as { ok: boolean }).ok) {
          const c = s.claims[a.owner];
          expect(c !== undefined && s.now - c.at <= CEILING_MS, "renew-needs-live-claim").toEqual(true);
          if (c) c.at = s.now;
        } else delete s.claims[a.owner];
        return;
      case "release":
        delete s.claims[a.owner];
        return;
      case "lockAcquire": {
        const locked = (reply as { locked: boolean }).locked;
        if (locked) {
          expect(
            s.lockHolder === undefined || s.lockHolder === a.owner,
            "no-live-takeover",
          ).toEqual(true);
          s.lockHolder = a.owner;
        }
        return;
      }
      case "lockRelease":
        if ((reply as { ok: boolean }).ok && s.lockHolder === a.owner) {
          s.lockHolder = undefined;
        }
        return;
      default:
        return;
    }
  },

  check(w) {
    const pending = w.apps.store.store.readPending().items.map((i) => i.id);
    const lost = w.state.accepted.filter((id) => !pending.includes(id) && !w.state.acked.includes(id));
    expect(lost, "no-loss").toEqual([]);
  },
});
