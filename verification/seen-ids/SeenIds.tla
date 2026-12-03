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
    StoreFirst    \* TRUE: store seen+pending before checkpoint (correct);
                  \* FALSE: checkpoint before store (broken)

ASSUME MaxSeen >= 1

VARIABLES
    accepted,   \* SUBSET Ids: every upstream observation taken in
    seen,       \* Seq(Ids): durable FIFO of scoped seen keys
    pending,    \* SUBSET Ids: durable pre-ack queue
    buf,        \* SUBSET Ids: volatile, accepted but not yet stored
    delivered,  \* SUBSET Ids: host-side delivery history
    cursor,     \* [Watches -> Events \cup {"none"}]: durable checkpoint
    repeated    \* BOOLEAN: latched on any second delivery of one id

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

Init ==
    /\ accepted = {}
    /\ seen = <<>>
    /\ pending = {}
    /\ buf = {}
    /\ delivered = {}
    /\ cursor = [w \in Watches |-> "none"]
    /\ repeated = FALSE

vars == <<accepted, seen, pending, buf, delivered, cursor, repeated>>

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
    /\ UNCHANGED <<delivered, repeated>>

(* Deferred durable store of a checkpoint-first observation.                 *)
StoreStep(w, e) ==
    /\ ~StoreFirst
    /\ <<w, e>> \in buf
    /\ buf' = buf \ {<<w, e>>}
    /\ seen' = FIFOAdd(seen, <<w, e>>)
    /\ pending' = pending \cup {<<w, e>>}
    /\ UNCHANGED <<accepted, delivered, cursor, repeated>>

(* Deliver from the durable queue, then checkpoint the cursor. A second      *)
(* delivery of one id latches `repeated`.                                   *)
Deliver(w, e) ==
    /\ <<w, e>> \in pending
    /\ pending' = pending \ {<<w, e>>}
    /\ IF <<w, e>> \in delivered
       THEN /\ repeated' = TRUE
            /\ UNCHANGED delivered
       ELSE /\ delivered' = delivered \cup {<<w, e>>}
            /\ UNCHANGED repeated
    /\ cursor' = [cursor EXCEPT ![w] = e]
    /\ UNCHANGED <<accepted, seen, buf>>

(* Upstream resends an already-delivered id after restart. Durable seen     *)
(* suppresses it; lost seen re-queues it toward a second delivery.         *)
Replay(w, e) ==
    /\ <<w, e>> \in delivered
    /\ <<w, e>> \notin pending
    /\ IF <<w, e>> \in SeenSet
       THEN UNCHANGED vars
       ELSE /\ pending' = pending \cup {<<w, e>>}
            /\ UNCHANGED <<accepted, seen, buf, delivered, cursor, repeated>>

(* Restart: volatile buf is lost; durable pending/cursor/accepted survive;  *)
(* seen survives only when persisted.                                        *)
Crash ==
    /\ buf' = {}
    /\ seen' = IF PersistSeen THEN seen ELSE <<>>
    /\ UNCHANGED <<accepted, pending, delivered, cursor, repeated>>

Next ==
    \/ Crash
    \/ \E w \in Watches, e \in Events :
        Observe(w, e) \/ StoreStep(w, e) \/ Deliver(w, e) \/ Replay(w, e)

FairDeliver == \E w \in Watches, e \in Events : Deliver(w, e)
FairStore == \E w \in Watches, e \in Events : StoreStep(w, e)

Spec == Init /\ [][Next]_vars /\ WF_vars(FairDeliver) /\ WF_vars(FairStore)

(* NoRepeat: no event delivered twice across a restart.                     *)
NoRepeatInv == ~repeated

(* NoLoss (safety half): an accepted event is always either delivered or    *)
(* still retained on the path to delivery. The only step that removes an   *)
(* id from retention without delivering it is Crash clearing volatile buf,  *)
(* which the correct order never fills. Delivery itself is driven by        *)
(* NoLossLive below.                                                         *)
NoLossSafeInv == accepted \subseteq (delivered \cup pending \cup buf)

(* NoLoss (liveness half): every accepted event is eventually delivered.    *)
NoLossLive == \A w \in Watches, e \in Events :
    (<<w, e>> \in accepted) ~> (<<w, e>> \in delivered)

====
