---------------------------- MODULE Delivery ----------------------------
(* How event batches move from the bridge's inbox into a Claude Code session.

   Code map (claude-mcp-events):
     inbox, offered        src/delivery-core.ts  (DeliveryModel, step)
     Accept                manager.ts accept()  -> step 'accept'
     ModNext / PushStart   step 'offer'  (next_batch in lease mode, flushChannel in channel mode)
     ModAck / PushOk       step 'ack'
     ModHoldBusy, ModRelease, PushFail   step 'release'
     ReadEvents            step 'drain'  (the read_events tool)
     mod.phase             plugins/mcp-events/hooks/register.ts (PumpModel.phase)
     Crash                 the bridge process restarts; only the inbox is durable
     ModRestart            the mod reloads; a prompt it queued still enters (ghost)

   Variant selects the code under check ("code") or a known-bad design, so each
   property can be seen to fail. *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Events, Order, MaxBatch, Mode, MaxCrashes, MaxTurns, MaxDrops, Variant

ASSUME Mode \in {"lease", "channel"}
ASSUME Variant \in {"code", "drain-cancels-offer", "claim-before-push", "ack-on-drop"}

NoBatch == [id |-> 0, items |-> <<>>]
Idle == [phase |-> "idle", batch |-> NoBatch]

VARIABLES source, inbox, offered, nextId, mod, ghost, busy, push, seen, crashes, turns, drops, settledId

(* settledId is the batch the last ack_batch call or channel write named, so a
   recorded run shows which batch each settle was for, stale or not. *)
vars == <<source, inbox, offered, nextId, mod, ghost, busy, push, seen, crashes, turns, drops, settledId>>

Range(s) == {s[i] : i \in 1..Len(s)}
Min(a, b) == IF a < b THEN a ELSE b
Take(s, n) == SubSeq(s, 1, Min(Len(s), n))
Skip(s, n) == SubSeq(s, Min(Len(s), n) + 1, Len(s))
IsPrefix(p, s) == Len(p) <= Len(s) /\ SubSeq(s, 1, Len(p)) = p
See(items) == [e \in Events |-> IF e \in Range(items) THEN Min(seen[e] + 1, 2) ELSE seen[e]]

TypeOK ==
  /\ inbox \in Seq(Events) /\ source \in Seq(Events)
  /\ offered.id \in Nat /\ push.id \in Nat
  /\ mod.phase \in {"idle", "holding", "queued", "entered", "dropped"}
  /\ busy \in BOOLEAN
  /\ seen \in [Events -> 0..2]
  /\ settledId \in Nat

Init ==
  /\ source = Order /\ inbox = <<>> /\ offered = NoBatch /\ nextId = 0
  /\ mod = Idle /\ ghost = NoBatch /\ busy = FALSE /\ push = NoBatch /\ seen = [e \in Events |-> 0]
  /\ crashes = 0 /\ turns = 0 /\ drops = 0 /\ settledId = 0

(* step 'offer': hand out the current offer again, or offer a new inbox prefix. *)
Offer == IF offered # NoBatch THEN offered ELSE [id |-> nextId + 1, items |-> Take(inbox, MaxBatch)]
OfferChanges(b) == /\ offered' = b /\ nextId' = IF offered # NoBatch THEN nextId ELSE nextId + 1

(* step 'ack': drop the offered prefix from the inbox; a stale id changes nothing. *)
Ack(id) == IF offered.id = id /\ offered # NoBatch
             THEN /\ inbox' = Skip(inbox, Len(offered.items)) /\ offered' = NoBatch
             ELSE UNCHANGED <<inbox, offered>>

(* step 'release': forget the offer; its events stay at the head of the inbox. *)
Release(id) == /\ offered' = IF offered.id = id THEN NoBatch ELSE offered
               /\ UNCHANGED inbox

Accept ==
  /\ source # <<>>
  /\ inbox' = Append(inbox, Head(source)) /\ source' = Tail(source)
  /\ UNCHANGED <<offered, nextId, mod, ghost, busy, push, seen, crashes, turns, drops, settledId>>

(* The mod polls next_batch only while no main turn runs. *)
ModNext ==
  /\ Mode = "lease" /\ mod.phase = "idle" /\ ~busy
  /\ (offered # NoBatch \/ inbox # <<>>)
  /\ OfferChanges(Offer)
  /\ mod' = [phase |-> "holding", batch |-> Offer]
  /\ UNCHANGED <<ghost, source, inbox, busy, push, seen, crashes, turns, drops, settledId>>

ModHoldBusy ==
  /\ mod.phase = "holding" /\ busy
  /\ Release(mod.batch.id) /\ mod' = Idle
  /\ settledId' = mod.batch.id
  /\ UNCHANGED <<ghost, source, nextId, busy, push, seen, crashes, turns, drops>>

(* $.prompt.submit: the prompt waits for the session to go idle. *)
ModSubmit ==
  /\ mod.phase = "holding" /\ ~busy
  /\ mod' = [mod EXCEPT !.phase = "queued"]
  /\ UNCHANGED <<ghost, source, inbox, offered, nextId, busy, push, seen, crashes, turns, drops, settledId>>

UserTurnStart ==
  /\ ~busy /\ turns < MaxTurns
  /\ busy' = TRUE /\ turns' = turns + 1
  /\ UNCHANGED <<source, inbox, offered, nextId, mod, ghost, push, seen, crashes, drops, settledId>>

TurnEnd ==
  /\ busy /\ busy' = FALSE
  /\ UNCHANGED <<source, inbox, offered, nextId, mod, ghost, push, seen, crashes, turns, drops, settledId>>

PromptEnter ==
  /\ mod.phase = "queued" /\ ~busy
  /\ busy' = TRUE /\ seen' = See(mod.batch.items)
  /\ mod' = [mod EXCEPT !.phase = "entered"]
  /\ UNCHANGED <<ghost, source, inbox, offered, nextId, push, crashes, turns, drops, settledId>>

PromptDrop ==
  /\ mod.phase = "queued" /\ drops < MaxDrops
  /\ mod' = [mod EXCEPT !.phase = "dropped"] /\ drops' = drops + 1
  /\ UNCHANGED <<ghost, source, inbox, offered, nextId, busy, push, seen, crashes, turns, settledId>>

ModAck ==
  /\ mod.phase = "entered"
  /\ Ack(mod.batch.id) /\ mod' = Idle
  /\ settledId' = mod.batch.id
  /\ UNCHANGED <<ghost, source, nextId, busy, push, seen, crashes, turns, drops>>

ModRelease ==
  /\ mod.phase = "dropped"
  /\ IF Variant = "ack-on-drop" THEN Ack(mod.batch.id) ELSE Release(mod.batch.id)
  /\ mod' = Idle
  /\ settledId' = mod.batch.id
  /\ UNCHANGED <<ghost, source, nextId, busy, push, seen, crashes, turns, drops>>

(* step 'drain': read_events, called by Claude during a turn. It skips the
   offered prefix, which is already on its way to the session. *)
ReadEvents ==
  /\ busy
  /\ IF Variant = "drain-cancels-offer"
       THEN LET taken == Take(inbox, MaxBatch) IN
            /\ taken # <<>>
            /\ seen' = See(taken) /\ inbox' = Skip(inbox, Len(taken)) /\ offered' = NoBatch
       ELSE LET kept == Len(offered.items)
                rest == Skip(inbox, kept)
                taken == Take(rest, MaxBatch) IN
            /\ taken # <<>>
            /\ seen' = See(taken)
            /\ inbox' = SubSeq(inbox, 1, kept) \o Skip(rest, Len(taken))
            /\ UNCHANGED offered
  /\ UNCHANGED <<source, nextId, mod, ghost, busy, push, crashes, turns, drops, settledId>>

(* flushChannel: offer, then write notifications/claude/channel. *)
PushStart ==
  /\ Mode = "channel" /\ push = NoBatch
  /\ (offered # NoBatch \/ inbox # <<>>)
  /\ push' = Offer
  /\ IF Variant = "claim-before-push"
       THEN /\ inbox' = Skip(inbox, Len(Offer.items)) /\ offered' = NoBatch
            /\ nextId' = IF offered # NoBatch THEN nextId ELSE nextId + 1
       ELSE /\ OfferChanges(Offer) /\ UNCHANGED inbox
  /\ UNCHANGED <<source, mod, ghost, busy, seen, crashes, turns, drops, settledId>>

PushOk ==
  /\ push # NoBatch
  /\ seen' = See(push.items) /\ push' = NoBatch
  /\ Ack(push.id)
  /\ settledId' = push.id
  /\ UNCHANGED <<source, nextId, mod, ghost, busy, crashes, turns, drops>>

PushFail ==
  /\ push # NoBatch /\ drops < MaxDrops
  /\ push' = NoBatch /\ drops' = drops + 1
  /\ IF Variant = "claim-before-push" THEN inbox' = inbox \o push.items /\ offered' = NoBatch
                                      ELSE Release(push.id)
  /\ settledId' = push.id
  /\ UNCHANGED <<source, nextId, mod, ghost, busy, seen, crashes, turns>>

(* The bridge restarts: the offer and any push in flight are gone; the inbox is on disk. *)
Crash ==
  /\ crashes < MaxCrashes
  /\ crashes' = crashes + 1 /\ offered' = NoBatch /\ push' = NoBatch
  /\ UNCHANGED <<source, inbox, nextId, mod, ghost, busy, seen, turns, drops, settledId>>

ModRestart ==
  /\ crashes < MaxCrashes /\ mod.phase # "idle"
  /\ crashes' = crashes + 1 /\ mod' = Idle
  /\ ghost' = IF mod.phase = "queued" THEN mod.batch ELSE ghost
  /\ UNCHANGED <<source, inbox, offered, nextId, busy, push, seen, turns, drops, settledId>>

GhostEnter ==
  /\ ghost # NoBatch /\ ~busy
  /\ busy' = TRUE /\ seen' = See(ghost.items) /\ ghost' = NoBatch
  /\ UNCHANGED <<source, inbox, offered, nextId, mod, push, crashes, turns, drops, settledId>>

Next ==
  \/ ModRestart \/ GhostEnter \/ Accept \/ ModNext \/ ModHoldBusy \/ ModSubmit \/ UserTurnStart \/ TurnEnd
  \/ PromptEnter \/ PromptDrop \/ ModAck \/ ModRelease \/ ReadEvents
  \/ PushStart \/ PushOk \/ PushFail \/ Crash

Fairness ==
  /\ WF_vars(Accept) /\ WF_vars(ModNext) /\ WF_vars(ModHoldBusy) /\ WF_vars(ModSubmit)
  /\ WF_vars(TurnEnd) /\ WF_vars(PromptEnter) /\ WF_vars(ModAck) /\ WF_vars(ModRelease)
  /\ WF_vars(PushStart) /\ WF_vars(PushOk) /\ WF_vars(GhostEnter)

Spec == Init /\ [][Next]_vars /\ Fairness

(* No event the server sent is lost: it is in the inbox, in a push that is
   still being written, or Claude saw it. *)
NoLoss == \A e \in Events : e \notin Range(source) =>
            (e \in Range(inbox) \/ e \in Range(push.items) \/ seen[e] > 0)

(* Until the bridge or the mod restarts, Claude sees each event at most once. *)
AtMostOnce == crashes = 0 => \A e \in Events : seen[e] <= 1

(* An offer is always the head of the inbox. *)
OfferIsPrefix == offered # NoBatch => IsPrefix(offered.items, inbox)

(* Every event reaches Claude once user turns, drops and restarts stop. *)
EveryEventSeen == <>(\A e \in Events : seen[e] > 0)
=============================================================================
