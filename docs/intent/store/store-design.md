---
parent: high-level-design
prefix: STORE
---
# The store

## Purpose
The store keeps what angzarr must not lose: the events, and separately what each handler has done and kept. It does **not** decide on a command
(Aggregates), deliver or retry (the bus), or hold keys (Sealing). The common words stand in the [high-level design](../../high-level-design.md). The
rules are in the feature files, as `@STORE-...`. What `[proposed]`, `[open]`, `[inferred]` and *(planned)* mean stands there too.

## More words
| Word | Meaning here |
|---|---|
| **Step** | Handling one command or fact, one event for one handler, or one unsent delete, up to its save. |
| **Handler's records** | Its position, entry, dead letters and unsent deletes. |
| **Deleted mark** | What is left of a deleted stream: that it was deleted, at which sequence, and the delete's cause and correlation, which a handler that hears of it later is told `[proposed]`. |
| **Format** | How angzarr itself writes things down, not the application's own message types. |

## What is kept
| | For | Kept until |
|---|---|---|
| **Events** | each stream | the stream is deleted, and with it what *Deleting a stream* names |
| **Newest snapshot** | each stream whose aggregate declares a state | a newer one, or a shred of a subject with a value in it |
| **Position** | each handler and stream | replaced; it outlasts its stream |
| **Entry**: the one thing angzarr keeps about a stream for a projector or reactor | each such handler and stream | replaced |
| **Unsent deletes** | a handler that sends a delete | their target answers |
| **Dead letters**, the bus's DLQ | each event that a handler failed on, and each handler's delete that could not be done | it is handled, or its stream is deleted |
| **Unfinished list** | each handler: the streams it has still to look at, with the last sequence of each | see *Writing* |
| **Sensitive values**, encrypted, and an index of where each subject's are *(planned)* | whatever holds one | what holds them goes; an event's also by a shred, while its index entry stays |
| **Suspensions, aliases** | what an operator set, and the bus's own suspensions | an operator changes it |

**One snapshot.** An older one never replaces a newer. A question about the past may begin with the
snapshot if that is old enough, and else reads from the first event `[proposed]`.

**Where a handler's records are.** They are in the store of its own coordinator, which need not be the one with the events. So they are kept as given,
and never compared with the events: a position may name a stream that this store has never seen. The cost: an older copy that is put back without them
goes unnoticed.

**A dead letter** holds the rejected event itself, though the event store still has it, or the delete that could not be done. Why is on the Bus page
([The DLQ](../bus/bus-design.md#the-dlq)). The copy carries references to sensitive values, as the event does, and no values.

**An edition's name** is part of the key of all that is kept for a stream. It is always empty until editions are built
([Editions](../editions/editions-design.md)) `[proposed]`.

## Writing
**One write.** All that a step leaves in its store is saved together, or none of it is. A half-saved step would lose a message or do something twice.
Only a snapshot may be missing, since it merely saves reading: the rest is then saved without it, and that is logged.

| Step | In its one write |
|---|---|
| An aggregate decides | Its events, their sensitive values and index entries, and a snapshot if one is due |
| A policy, projector or reactor has handled an event | Its position; its entry, if durable; a delete that it sends. The event's dead letter goes, if there was one |
| A handler has failed on an event for good | The dead letter, with the event in it. The position stays before the event |
| A handler is about to send a message with a sensitive value *(planned)* | The value. It goes in the write that moves the position past the event that caused the message |
| A waiting delete is answered | It goes, and its dead letter with it. If it failed for good, a dead letter is saved, and it stays |

A shred is one such write for each stream: the shred event, the snapshot dropped, and the values deleted *(planned)*.

**The unfinished list.** The write that records events or deletes a stream also saves the stream's name for each handler, unless the platform turned
that off. The name goes with the write that saves the position at the end of the stream, or a dead letter; if the handler keeps its records elsewhere, in a
write of its own. It stays if it names a later sequence than the handler has read. The rest is the bus's (*Stops and crashes*).

**Only on what was read.** Business logic may be slow, so nothing is locked while it decides. Instead, a write says how long the stream it adds to
was, where the handler's position was, and which entry the handler was given. If any of these has changed or gone, in this process or another, the
whole write is refused. So is an answer to a stream that was deleted meanwhile, even the handler's first one there `[inferred]`. Whoever asked then
decides again. Two cases escape:
- A handler that keeps its records in another store cannot see the delete from there. What it saves is cleared when it is told.
- A reactor's slow old answer may, rarely, be saved after its entry was cleared. Preventing it would take a counter that is kept for good.

**Saved means saved.** The store answers only when neither a crash nor a loss of power can undo the write, since there is no other copy of the events.
A platform whose database is set to answer sooner gives this up knowingly. So does one whose server hands over to a standby that may lag behind.

## Reading
A read shows the store as it was at one moment: each write whole or not at all, and every one that was answered before the read began. A handler that
is told of an event must find it. So a copy that lags behind, such as a read replica, cannot serve as the store. A long read holds up no writer.

A deleted stream reads as its mark, so nobody takes the gap for lost events. Whether a stream has ended or was deleted is asked of the store, not
worked out from what was read: a snapshot may cover the end.

## Choosing and moving the store
The platform opens the connections and hands them in. The store is an interface, and others are added as they are needed: SQLite is the first, and
Postgres is next *(planned)*. SQLite is one file, for one process or a few on one machine. Postgres is a server. Every store passes one shared set of tests, and
business logic is the same on all of them. A store in memory is for tests alone. An application may have several stores; no write spans two.

**A driver may keep a cache of its own.** How is up to the driver, and angzarr neither knows nor asks. What the store promises holds with the cache
too: a write that was answered as saved survives a crash, a reader sees every write answered before it began, also one made by another process, and
what was deleted cannot be read again. The shared tests check a driver as a whole, with its cache.

**Moving to another.** An export is one whole store as it stood at one moment, as text. An import puts it into an empty store, all or nothing, and
gives the same store again: everything in *What is kept*, dead letters with their ids, deleted marks, and each event in the format it was written in.
- An import into a store that holds anything is refused, since two histories cannot be merged.
- An export is refused while deletes are unsent, since both stores would send them `[proposed]`. One that failed for good needs an operator first, who has it sent again.
- Keys are never in an export, so a value whose key was destroyed stays unreadable. *(planned)*
- A store moves whole, and cannot be split among components on the way `[proposed]`.

**A projector's own tables** never stand in the event store's file, nor among its tables on Postgres, since a long write of the projector would hold
up every event `[proposed]`. An export does not hold them, and says so.

## A store from another release
**From the first release on.** Before it, a store from before a breaking change is refused, and the refusal says how to go on:
with an export and an import, or with a fresh store. No code is written to read what an unreleased build wrote.

Opening brings an older store up to date in one write: all of it, or the store is as before. Recorded events are not rewritten. Each says in which
format it was written and is read in the present one, at the cost of code for each old format. The platform may supply the means for a backup; without
them the update goes ahead. If a backup that it wants fails, the application does not start, and the store is left as it was `[proposed]`. An update drops no event, and carries dead letters over. Older releases also saved a note for each handler that could not go
on. The update removes it, since the position shows the same `[proposed]`.

**Who starts the update.** An earlier release may still have the store open. So **every write checks** that the format is the one its program
found at opening. If it is not, nothing is written, and the program stops and says that it must be restarted. Reads are not checked.
- *angzarr's own program, on a shared database* *(planned)*, stops when it finds an older store, and says that an update is needed. The store is untouched, and the old
  copies go on. An operator stops them and runs the update.
- *A program that embeds angzarr* gets the update at the opening, unless it refuses it and makes the update a step of its own. It should do so if its
  copies share a store, or the others stop at their next write `[proposed]`.

**What is refused.** The application does not start on a store that is newer than the release, notes no format, was changed by other hands, may not be
updated, holds what the present tables have no place for, or is found damaged. A guess would write over what it misread. The store is left as it was,
and the refusal says why, and whether an older release can help. The six earliest export formats are refused in the same way. Opening does not search
for damage.

**A store that is only away or full** keeps no application from starting, since it comes back. The application answers "try again", alerts, and keeps
trying. If the store then proves to be one that must be refused, the application stops and says why. A server that was lost while the application ran
is asked for its format again first; if that has changed, the application stops too, and updates nothing `[proposed]`.

## When the store fails
| What | A caller who needs it is told | Its handlers | The application reports |
|---|---|---|---|
| **Busy**: others are writing | Try again later | Tried again | Nothing |
| **Cannot be written now**: disk full, or server away | Try again later | Given nothing new until it is over, but for one try at a time (below) | No restart needed |
| **Too large**: one step leaves more than the store takes | Do not repeat | A dead letter, as for any permanent failure | The component's error |
| **Damaged**: the database says that its own file is broken | It is the store's fault; do not repeat | Wait, with no dead letter | A repair is needed |
| **Lost for good**: the file was replaced, or a save failed half-way | Try again after the restart | Left as at a crash | A restart is needed |

A dead letter for damage would blame a handler for the store's fault. The work goes on by itself once the store can be used again (Bus). An event that
the database returns and nobody can decode is a permanent failure instead, with a dead letter.

With several stores, the others go on. The application stays ready whatever its stores do (Platform). Reads are tried even while a store cannot be
written.

**Finding out that it is over.** The work that waits is tried again: one waiting stream at a time, with growing pauses, and an alert at each try that
fails `[proposed]`. The first write that succeeds, a caller's too, sets the rest going. Asking how much room there is would not do, since a quota or
a read-only disk refuses all the same.

A write that hangs is reported too. A restart helps if it is our own, and does not if another process holds the store.

## Blanking an event
*Planned; not in the first release.*

An event that harms whoever meets it can be **blanked**: in its place stands a message of angzarr's own that does nothing and
holds the original whole, in an `Any`. The sequence, the ids, the time and the cause stay `[proposed]`. This is done to the event
itself, so it holds for everybody: the aggregate's own state, every handler, every reader, and every later loading. Nobody is
given it, and a handler that was stuck on it goes on. The write that blanks it also drops the stream's snapshot `[proposed]`.

It is an operator's act, and only in a delete build: in any other, recorded history always counts in full. So the operator is told beforehand `[proposed]`:
- the aggregate's state is from now on worked out without the event, though later decisions were made with it;
- a handler that has already handled it keeps what it made of it, and is not told;
- what other streams recorded because of it stands.

It erases nothing: the original is still there. **`[open]`** How it is done for an event that ends the process at every start.

## Deleting a stream
Deleting frees what is no longer needed or wanted. Personal data is erased by a shred instead (Sealing), which reaches every store.

Only a **delete build** holds the code that removes events. Any other build says that deleting is not enabled, and removes nothing. A stream that
is already deleted is answered as deleted, in every build. A shred removes no event, only sensitive values, and does so in every build. The stream of shreds cannot be deleted.

**What goes, in one write**, whether the stream has ended or not:
- its events, its snapshot, and every handler's entry for it;
- the dead letters about its events, which hold those events;
- the deletes that its events caused, for whichever stream, and the deletes sent to it, unsent or on the DLQ;
- the sensitive values of all these, with their index entries, and those of messages that its events caused and that were sent directly *(planned)*.

A delete that goes this way is never sent. Where there is no stream, nothing is deleted, no mark is left, and the answer says so `[proposed]`: a
mistyped root must stay usable.

**What stays** is a deleted mark, each handler's position, suspensions, and the stream's name on the unfinished list of each handler
that has still to be told. A handler whose position is before the mark is behind. The write waits for nobody, since one handler that is away would hold it up for ever. Whoever asks may wait for handlers to say that they have
heard. Deleting again changes nothing.

**What stays elsewhere:** events that other streams recorded because of a deleted one, and any message that a handler sends when it is told of the
delete. What a handler of the stream keeps in another store, its dead letters included, goes when it is told. A delete of the stream that waits in another
store or on its DLQ stays there until it is sent; it is then answered as done.

**The bytes.** Once the delete is saved, nobody who starts to read can see what it removed. But a database only marks removed content as free, and the
file would still show it. So SQLite is told to overwrite it, in its log too: at once or, while somebody still reads, by the next delete or when its
last connection closes. The answer to a delete does not say whether that is done yet. The same holds for what a shred deletes. On Postgres this is its operator's task.

**Copies made earlier** are the platform's to delete, and the answer does not name them: backups, exports, the copy made before an update, events that a
broker still keeps, in its DLQ too, and dead letters that a monitoring tool took over. Putting one back brings the stream back, unnoticed.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| Every write checks the store's format | Check only at opening, and leave it to the platform that no old copy runs | An old program can never write its way into newer tables. The cost: one more condition in every write, and an old copy stops when the store is updated. |
| Refuse a store that notes no format, and the six earliest export formats | Guess the format | Guessing is much code, and may guess wrong. The cost: such a store or backup must first be opened with an older release. |
| On a shared database, an operator updates *(planned)* | angzarr's own program does it, with a warning; or every change stays readable by the release before | Old copies may still be writing. The cost: a short interruption and a manual step at each release that changes the tables. |
| Deleting needs a special build | A setting | A setting can be wrong by accident; missing code cannot. The cost: two builds to test. |
| Deleting takes the deletes that wait for other streams too, those on the DLQ included | Keep them | They came from what had to go. The look before a delete shows them. The cost: they are never sent. |

## Relies on
- **Aggregates**: *Repeats and conflicts* (AGG-SEQ-002), *State, snapshots and old events* (AGG-STATE-002), *Ended and deleted streams* (AGG-DELETE-001).
- **The bus**: *The DLQ* (BUS-STUCK-002, -003) for dead letters, *Stops and crashes* (BUS-RUN-005), *A handler asked again* (BUS-ORDER-003), *When nothing could be given* (BUS-AWAY-001).
- **Handlers**: *The entry* (HANDLER-ENTRY-001), *Deletes, ends and shreds* (HANDLER-DELETE-001), which clears records in another store.
- **Management**: *Looking*, for the look before a delete.
- **Sealing**: *Where a value is* (SEAL-VALUE-003), *The shred* (SEAL-REMAINS-001).
- **Platform and transports**: *What the platform hands in*, *Start and stop* (PLATFORM-START-001), *Health* (PLATFORM-HEALTH-ASK-001, PLATFORM-HEALTH-READY-001).
