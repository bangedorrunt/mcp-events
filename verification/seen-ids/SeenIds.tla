---- MODULE SeenIds ----
(***************************************************************************)
(* Per-watch seen-id persistence across restart, as the core does it.      *)
(*                                                                           *)
(* Maps to core state (packages/core/src/state/):                           *)
(*   seen      durable seen.json: FIFO of scoped [watch, event] keys         *)
(*             (scopedEventSeenKey; createSeenSet; C-SEEN-BOUNDED)             *)
(*   pending   durable pending.json pre-ack queue (C-STORE-BEFORE-ACK)       *)
(*   buf       volatile accepted-but-not-yet-stored observation: nonempty    *)
(*             only in the broken checkpoint-before-store order              *)
(*   cursor    durable cursors.json: checkpointed AFTER delivery             *)
(*             (setCursor / dropItemsLocked roll cursors forward by seq)     *)
(*   delivered host-side delivery history (never durable in the store)       *)
(*                                                                           *)
(* Correct order (StoreFirst = TRUE, C-STORE-BEFORE-ACK): one Observe step   *)
(* durably persists seen + pending before any checkpoint/ack. The broken     *)
(* order (StoreFirst = FALSE) checkpoints first and stores later: a Crash   *)
(* in between loses the event.                                               *)
(*                                                                           *)
(* PersistSeen = FALSE models "seen set not persisted": Crash wipes seen,    *)
(* so a post-restart Replay of an already-delivered id is re-queued and     *)
(* delivered twice.                                                          *)
(*                                                                           *)
(* Claim layer (fenced ack, StoreClaim ops in state/store.ts): Deliver is    *)
(* split into ClaimOne and AckClaim. A claim holds a pending id away from    *)
(* other consumers; Expire and Crash kill a live claim and return its id to   *)
(* pending (releaseClaim, ceiling expiry, dead pid). At most one claim is     *)
(* live at a time and at most MaxExpiries claims die, so ClaimIds needs       *)
(* MaxExpiries + 1 entries. FencedAck = TRUE accepts an ack only from a live *)
(* claim; FencedAck = FALSE ("stale-ack-accepted") also accepts an ack from a *)
(* dead claim, so the holder that lost its claim delivers an id the next      *)
(* holder then delivers again.                                                *)
(*                                                                           *)
(* Lock layer (state/lock.ts): holder A starts with the state lock; contender *)
(* B waits. Heartbeat refreshes age; Tick ages the record and counts down B's *)
(* wait. LockStaleByPid = TRUE takes the lock only from a dead holder (a      *)
(* stalled but live holder keeps it, B gets a typed timeout).                 *)
(* LockStaleByPid = FALSE takes it once age reaches Horizon, even from a live *)
(* holder, which NoLiveTakeoverInv rejects.                                   *)
(*                                                                           *)
(* Out of scope (covered by unit tests, not this model): FIFO eviction once  *)
(* MaxSeen ids are retained (MaxSeen covers the model universe, so the       *)
(* eviction arm never fires here), legacy bare ids, and the documented     *)
(* one-window redelivery when the host crashes after receiving an event     *)
(* but before acknowledgePending (deliver+ack is atomic here).               *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
    Watches,      \* watch keys, e.g. {"w1", "w2"}
    Events,       \* event ids, e.g. {"e1", "e2"}
    MaxSeen,      \* bound on durable seen ids (C-SEEN-BOUNDED)
    PersistSeen,  \* TRUE: seen survives restart; FALSE: "seen not persisted"
    StoreFirst,   \* TRUE: store seen+pending before checkpoint (correct);
                  \* FALSE: checkpoint before store (broken)
    ClaimIds,     \* claim identities, e.g. {"c1", "c2"}
    MaxExpiries,  \* bound on claims lost to expiry or crash
    FencedAck,    \* TRUE: only a live claim may ack; FALSE: stale-ack-accepted
    Horizon,      \* lock record age at which an age-based takeover fires
    Timeout,      \* ticks a contender waits before the typed lock timeout
    LockStaleByPid \* TRUE: takeover only of a dead holder; FALSE: by age

ASSUME MaxSeen >= 1
ASSUME MaxExpiries >= 0 /\ Horizon >= 1 /\ Timeout >= 1

VARIABLES
    accepted,   \* SUBSET Ids: every upstream observation taken in
    seen,       \* Seq(Ids): durable FIFO of scoped seen keys
    pending,    \* SUBSET Ids: durable pre-ack queue
    buf,        \* SUBSET Ids: volatile, accepted but not yet stored
    delivered,  \* SUBSET Ids: host-side delivery history
    cursor,     \* [Watches -> Events \cup {"none"}]: durable checkpoint
    repeated,   \* BOOLEAN: latched on any second delivery of one id
    claims,     \* [ClaimIds -> [st, items]]: claim records
    expiries,   \* Nat: claims lost so far
    holder,     \* {"none", "A", "B"}: state lock owner record
    alive,      \* BOOLEAN: the record's pid is a live process
    age,        \* 0..Horizon: record age since last heartbeat
    contender,  \* {"waiting", "acquired", "timeout"}: B's acquire attempt
    waited,     \* 0..Timeout: ticks B has waited
    liveTaken   \* BOOLEAN: latched when B took the lock from a live holder

Ids == Watches \X Events
SeenSet == { seen[i] : i \in 1 .. Len(seen) }

FIFOAdd(s, id) ==
    IF id \in SeenSet THEN s
    ELSE IF Len(s) < MaxSeen THEN Append(s, id)
    ELSE Append(Tail(s), id)

TypeOK ==
    /\ accepted \in SUBSET Ids
    /\ pending \in SUBSET Ids
    /\ buf \in SUBSET Ids
    /\ delivered \in SUBSET Ids
    /\ seen \in Seq(Ids)
    /\ Len(seen) <= MaxSeen
    /\ cursor \in [Watches -> Events \cup {"none"}]
    /\ repeated \in BOOLEAN
    /\ claims \in [ClaimIds -> [st : {"free", "live", "dead", "acked"}, items : SUBSET Ids]]
    /\ expiries \in 0 .. MaxExpiries
    /\ holder \in {"none", "A", "B"}
    /\ alive \in BOOLEAN
    /\ age \in 0 .. Horizon
    /\ contender \in {"waiting", "acquired", "timeout"}
    /\ waited \in 0 .. Timeout
    /\ liveTaken \in BOOLEAN

LiveClaims == { c \in ClaimIds : claims[c].st = "live" }
Held == UNION { claims[c].items : c \in LiveClaims }

Init ==
    /\ accepted = {}
    /\ seen = <<>>
    /\ pending = {}
    /\ buf = {}
    /\ delivered = {}
    /\ cursor = [w \in Watches |-> "none"]
    /\ repeated = FALSE
    /\ claims = [c \in ClaimIds |-> [st |-> "free", items |-> {}]]
    /\ expiries = 0
    /\ holder = "A"
    /\ alive = TRUE
    /\ age = 0
    /\ contender = "waiting"
    /\ waited = 0
    /\ liveTaken = FALSE

DeliveryVars == <<accepted, seen, pending, buf, delivered, cursor, repeated, claims, expiries>>
LockVars == <<holder, alive, age, contender, waited, liveTaken>>
vars == <<accepted, seen, pending, buf, delivered, cursor, repeated, claims, expiries, holder, alive, age, contender, waited, liveTaken>>

(* Upstream presents event e on watch w. Correct order stores durably in the  *)
(* same step; broken order checkpoints first and leaves storage volatile.    *)
Observe(w, e) ==
    /\ <<w, e>> \notin accepted
    /\ accepted' = accepted \cup {<<w, e>>}
    /\ IF StoreFirst
       THEN /\ seen' = FIFOAdd(seen, <<w, e>>)
            /\ pending' = pending \cup {<<w, e>>}
            /\ UNCHANGED <<buf, cursor>>
       ELSE /\ buf' = buf \cup {<<w, e>>}
            /\ cursor' = [cursor EXCEPT ![w] = e]
            /\ UNCHANGED <<seen, pending>>
    /\ UNCHANGED <<delivered, repeated, claims, expiries>>
    /\ UNCHANGED LockVars

(* Deferred durable store of a checkpoint-first observation.                 *)
StoreStep(w, e) ==
    /\ ~StoreFirst
    /\ <<w, e>> \in buf
    /\ buf' = buf \ {<<w, e>>}
    /\ seen' = FIFOAdd(seen, <<w, e>>)
    /\ pending' = pending \cup {<<w, e>>}
    /\ UNCHANGED <<accepted, delivered, cursor, repeated, claims, expiries>>
    /\ UNCHANGED LockVars

(* Claim one pending id; one claim is live at a time (claimPending).         *)
ClaimOne(c, id) ==
    /\ claims[c].st = "free"
    /\ LiveClaims = {}
    /\ id \in pending
    /\ pending' = pending \ {id}
    /\ claims' = [claims EXCEPT ![c] = [st |-> "live", items |-> {id}]]
    /\ UNCHANGED <<accepted, seen, buf, delivered, cursor, repeated, expiries>>
    /\ UNCHANGED LockVars

(* Ack: deliver the claimed ids, then checkpoint the cursor. A second        *)
(* delivery of one id latches `repeated`. A fenced ack needs a live claim;   *)
(* the broken variant also accepts a dead one and drops its ids from pending. *)
AckClaim(c) ==
    /\ IF FencedAck THEN claims[c].st = "live" ELSE claims[c].st \in {"live", "dead"}
    /\ LET items == claims[c].items IN
       /\ repeated' = (repeated \/ items \cap delivered # {})
       /\ delivered' = delivered \cup items
       /\ pending' = pending \ items
       /\ cursor' = [w \in Watches |->
              IF \E id \in items : id[1] = w
              THEN CHOOSE x \in { id[2] : id \in items } : TRUE
              ELSE cursor[w]]
    /\ claims' = [claims EXCEPT ![c] = [st |-> IF claims[c].st = "live" THEN "free" ELSE "acked", items |-> {}]]
    /\ UNCHANGED <<accepted, seen, buf, expiries>>
    /\ UNCHANGED LockVars

(* A live claim is lost (releaseClaim, ceiling expiry): its ids return to     *)
(* pending and the holder keeps a dead record.                                *)
Expire(c) ==
    /\ claims[c].st = "live"
    /\ expiries < MaxExpiries
    /\ expiries' = expiries + 1
    /\ pending' = pending \cup claims[c].items
    /\ claims' = [claims EXCEPT ![c].st = "dead"]
    /\ UNCHANGED <<accepted, seen, buf, delivered, cursor, repeated>>
    /\ UNCHANGED LockVars

(* Upstream resends an already-delivered id after restart. Durable seen     *)
(* suppresses it; lost seen re-queues it toward a second delivery.         *)
Replay(w, e) ==
    /\ <<w, e>> \in delivered
    /\ <<w, e>> \notin pending
    /\ <<w, e>> \notin Held
    /\ IF <<w, e>> \in SeenSet
       THEN UNCHANGED vars
       ELSE /\ pending' = pending \cup {<<w, e>>}
            /\ UNCHANGED <<accepted, seen, buf, delivered, cursor, repeated, claims, expiries>>
            /\ UNCHANGED LockVars

(* Restart: volatile buf is lost; durable pending/cursor/accepted survive;  *)
(* seen survives only when persisted. A live claim dies with its process and  *)
(* its ids return to pending.                                                 *)
Crash ==
    /\ expiries + (IF LiveClaims = {} THEN 0 ELSE 1) <= MaxExpiries
    /\ buf' = {}
    /\ seen' = IF PersistSeen THEN seen ELSE <<>>
    /\ pending' = pending \cup Held
    /\ claims' = [c \in ClaimIds |->
           IF claims[c].st = "live" THEN [claims[c] EXCEPT !.st = "dead"] ELSE claims[c]]
    /\ expiries' = expiries + (IF LiveClaims = {} THEN 0 ELSE 1)
    /\ UNCHANGED <<accepted, delivered, cursor, repeated>>
    /\ UNCHANGED LockVars

Min2(a, b) == IF a < b THEN a ELSE b

(* Lock layer. *)
Heartbeat ==
    /\ holder # "none" /\ alive /\ age > 0
    /\ age' = 0
    /\ UNCHANGED <<holder, alive, contender, waited, liveTaken>>
    /\ UNCHANGED DeliveryVars

Tick ==
    /\ \/ age < Horizon
       \/ (contender = "waiting" /\ waited < Timeout)
    /\ age' = Min2(age + 1, Horizon)
    /\ waited' = IF contender = "waiting" THEN Min2(waited + 1, Timeout) ELSE waited
    /\ UNCHANGED <<holder, alive, contender, liveTaken>>
    /\ UNCHANGED DeliveryVars

HolderDies ==
    /\ holder = "A" /\ alive
    /\ alive' = FALSE
    /\ UNCHANGED <<holder, age, contender, waited, liveTaken>>
    /\ UNCHANGED DeliveryVars

HolderReleases ==
    /\ holder = "A" /\ alive
    /\ holder' = "none"
    /\ UNCHANGED <<alive, age, contender, waited, liveTaken>>
    /\ UNCHANGED DeliveryVars

Stale == IF LockStaleByPid THEN ~alive ELSE (~alive \/ age >= Horizon)

Takeover ==
    /\ contender = "waiting" /\ holder = "A" /\ Stale
    /\ liveTaken' = (liveTaken \/ alive)
    /\ holder' = "B" /\ alive' = TRUE /\ age' = 0
    /\ contender' = "acquired"
    /\ UNCHANGED waited
    /\ UNCHANGED DeliveryVars

AcquireFree ==
    /\ contender = "waiting" /\ holder = "none"
    /\ holder' = "B" /\ alive' = TRUE /\ age' = 0
    /\ contender' = "acquired"
    /\ UNCHANGED <<waited, liveTaken>>
    /\ UNCHANGED DeliveryVars

LockTimeout ==
    /\ contender = "waiting" /\ waited = Timeout
    /\ ~(holder = "none") /\ ~Stale
    /\ contender' = "timeout"
    /\ UNCHANGED <<holder, alive, age, waited, liveTaken>>
    /\ UNCHANGED DeliveryVars

Next ==
    \/ Crash
    \/ \E w \in Watches, e \in Events :
        Observe(w, e) \/ StoreStep(w, e) \/ Replay(w, e)
    \/ \E c \in ClaimIds : AckClaim(c) \/ Expire(c)
    \/ \E c \in ClaimIds, id \in Ids : ClaimOne(c, id)
    \/ Heartbeat \/ Tick \/ HolderDies \/ HolderReleases
    \/ Takeover \/ AcquireFree \/ LockTimeout

FairClaim == \E c \in ClaimIds, id \in Ids : ClaimOne(c, id)
FairAck == \E c \in ClaimIds : AckClaim(c)
FairStore == \E w \in Watches, e \in Events : StoreStep(w, e)

Spec == Init /\ [][Next]_vars
    /\ WF_vars(FairClaim) /\ WF_vars(FairAck) /\ WF_vars(FairStore)
    /\ WF_vars(Tick) /\ WF_vars(Takeover) /\ WF_vars(AcquireFree) /\ WF_vars(LockTimeout)

(* NoRepeat: no event delivered twice across a restart.                     *)
NoRepeatInv == ~repeated

(* NoLoss (safety half): an accepted event is always either delivered or    *)
(* still retained on the path to delivery (pending, held by a live claim). The only step that removes an   *)
(* id from retention without delivering it is Crash clearing volatile buf,  *)
(* which the correct order never fills. Delivery itself is driven by        *)
(* NoLossLive below.                                                         *)
NoLossSafeInv == accepted \subseteq (delivered \cup pending \cup buf \cup Held)

(* A stalled but live holder is never taken over: the lock leaves a holder    *)
(* only when its pid is dead or it releases.                                  *)
NoLiveTakeoverInv == ~liveTaken

(* Contenders get an answer: the lock or a typed timeout, never a hang.       *)
LockContenderResolves == (contender = "waiting") ~> (contender \in {"acquired", "timeout"})

(* NoLoss (liveness half): every accepted event is eventually delivered.    *)
NoLossLive == \A w \in Watches, e \in Events :
    (<<w, e>> \in accepted) ~> (<<w, e>> \in delivered)

====
