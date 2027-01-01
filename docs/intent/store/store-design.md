---
parent: high-level-design
prefix: STORE
---
# The store

## Purpose
The store keeps what angzarr must not lose: the events, and separately how far each handler has got. It does **not** decide on a command
(Aggregates), deliver or retry (the bus), or hold keys (Sealing). The common words stand in the [high-level design](../../high-level-design.md). The
rules are in the feature files, as `@STORE-...`. What `[proposed]`, `[open]`, `[inferred]` and *(planned)* mean stands there too.

## More words
| Word | Meaning here |
|---|---|
| **Step** | Handling one command or fact, or one event for one handler, up to its save. |
| **Handler's records** | Its position and dead letters. |
| **Deleted mark** | What is left of a deleted stream: that it was deleted, at which sequence, and the delete's cause and correlation, which a handler that hears of it later is told. |
| **Format** | How angzarr itself writes things down, not the application's own message types. |

## What is kept
| | For | Kept until |
|---|---|---|
| **Events** | each stream | the stream is deleted, and with it what *Deleting a stream* names |
| **Newest [snapshot](../../prior-art.md#snapshot)** | each stream whose aggregate declares a state | a newer one, or a shred of a subject with a value in it |
| **Position** | each handler and stream | replaced; it outlasts its stream |
| **[Outbox](../../prior-art.md#transactional-outbox)** | each event and each that has to hear of it, a handler or the broker: only which event, who, and when the event was recorded | that handler has handled it or has it as a dead letter, or the broker has it ([Bus](../bus/bus-design.md#the-outbox)); or the stream is deleted |
| **Dead letters**, the bus's DLQ | each event that a handler failed on for good | its event is handled, or fails for good again, which leaves a new one; an operator throws it out; or its stream is deleted |
| **Sensitive values**, encrypted, and an index of where each subject's are *(planned)* | whatever holds one | what holds them goes; an event's also by a shred, while its index entry stays |
| **Suspensions** | what an operator set, and the bus's own | an operator changes it |

**One snapshot.** An older one never replaces a newer. A question about the past may begin with the
snapshot if that is old enough, and else reads from the first event.

**Where a handler's records are.** They are in the store of its own coordinator. In one program that is always the store with the events. A handler that is fed by another program has its records apart, and no entry in the outbox. So they are kept as given,
and never compared with the events: a position may name a stream that this store has never seen. The cost: an older copy that is put back without them
goes unnoticed.

**A dead letter** holds the failed event itself, though the event store still has it. Why is on the Bus page
([The DLQ](../bus/bus-design.md#the-dlq)). The copy carries references to sensitive values *(planned)*, as the event does, and no values.

**An edition's name** is part of the key of all that is kept for a stream. It is always empty until editions are built
([Editions](../editions/editions-design.md)).

## Writing
**One write.** All that a step leaves in its store is saved together, or none of it is. A half-saved step would lose a message or do something twice.
Only a snapshot may be missing, since it merely saves reading: the rest is then saved without it, and that is logged.

| Step | In its one write |
|---|---|
| An aggregate decides | Its events, an entry in the outbox for each event and each that has to hear of it, their sensitive values and index entries *(planned)*, and a snapshot if one is due |
| A policy, projector or reactor has handled an event | Its position. The event's dead letter goes, if there was one, and its own entries in the outbox up to that position |
| A handler has failed on an event for good | The dead letter, with the event in it. The position stays before the event, and its own entry in the outbox for that event goes. If only messages to streams that are over failed, the position moves past the event |
| A dead letter's event is given again | A mark on the dead letter, which takes it off the DLQ. The entry in the outbox is not made again: a start, and the look on a shared database, read the marks beside it |
| The broker has taken an event | That event's entry for the broker goes |
| A handler is about to send a message with a sensitive value *(planned)* | The value. It goes in the write that moves the position past the event that caused the message |

An entry in the outbox is keyed to its event, in a table of its own, and the database refuses an entry without its event. A delete takes the entries first,
so none is left for an event that is gone. A platform's own SQLite connection may not check this; there the store's own deletes keep it alone. Who gets an entry and which ones go is decided once, for every kind of store.

A shred is one such write for each stream: the shred event, the snapshot dropped, and the values deleted *(planned)*.

**Only on what was read.** Business logic may be slow, so nothing is locked while it decides ([optimistic concurrency](../../prior-art.md#optimistic-concurrency)). Instead, a write says how long the stream it adds to
was, or where the handler's position was. If either has changed or gone, in this process or another, the
whole write is refused. So is an answer to a stream that was deleted meanwhile, even the handler's first one there `[inferred]`. Whoever asked then
decides again. One case escapes: a handler that keeps its records in another store cannot see the delete from there. What it saves is cleared when it is told.

**Saved means saved.** The store answers only when neither a crash nor a loss of power can undo the write, since there is no other copy of the events.
A platform whose database is set to answer sooner gives this up knowingly. So does one whose server hands over to a standby that may lag behind.

## Reading
A read shows the store as it was at one moment: each write whole or not at all, and every one that was answered before the read began. A handler that
is told of an event must find it. So a copy that lags behind, such as a read replica, cannot serve as the store. A long read holds up no writer.

A deleted stream reads as its mark, so nobody takes the gap for lost events. An ended one reads with its end last: no snapshot covers an end, so
whoever reads from a snapshot on meets it.

## Choosing and moving the store
The platform opens the connections and hands them in. The store is an interface ([ports and adapters](../../prior-art.md#ports-and-adapters)), and others are added as they are needed: [SQLite](../../prior-art.md#sqlite) and
Postgres are built. SQLite is one file, for one copy of one program at a time `[proposed]`. Postgres is a server, for one program and its copies, so there each copy looks for what another left ([Bus](../bus/bus-design.md#the-outbox)). Two different programs in the same tables are not supported ([Bus](../bus/bus-design.md#the-outbox)) `[proposed]`; one Postgres database holds many programs, each in a schema of its own, which each transaction says anew, so that it holds behind a connection pooler too ([Platform](../platform/platform-design.md#the-coordinator-of-one-component)). Every store passes one shared set of tests, and
business logic is the same on all of them. A store in memory is for tests alone. An application may have several stores; no write spans two.

**A driver may keep a cache of its own.** How is up to the driver, and angzarr neither knows nor asks. What the store promises holds with the cache
too: a write that was answered as saved survives a crash, a reader sees every write answered before it began, also one made by another process, and
what was deleted cannot be read again. The shared tests check a driver as a whole, with its cache.

**Moving to another.** An export is one whole store as it stood at one moment, as text. A business message kept as JSON goes out as it is, and one in a format of the platform's own as its raw bytes `[proposed]`. An import puts it into an empty store, all or nothing, and
gives the same store again: everything in *What is kept*, dead letters with their ids, deleted marks, and each event in the format it was written in. The outbox's entries go along, each with the name of who it is for, and an import makes none of its own `[proposed]`,
so what had still to be handled is handled at the first start on the new store, and old history is not given again.
- An import into a store that holds anything is refused, since two histories cannot be merged.
- So is a file with the same outbox entry twice, or with one for an event that the file does not hold `[proposed]`.
- Keys are never in an export, so a value whose key was destroyed stays unreadable. *(planned)*
- A store moves whole, and cannot be split among components on the way.

**A projector's own tables** may stand in the event store's file or database, always as tables of their own. The cost there: a
long write of the projector holds up every event. An export does not hold them, and says so.

## A store from another release
**From the first release on.** A store or an export that an unreleased build wrote is refused, and only a fresh store helps: no
code reads what such a build wrote.

Opening brings an older store up to date in one write: all of it, or the store is as before. Recorded events are not rewritten. Each says in which
format it was written and is read in the present one, at the cost of code for each old format. The platform may supply the means for a backup; without
them the update goes ahead. If a backup that it wants fails, the application does not start, and the store is left as it was. An update drops no event, and carries dead letters over.
The one that brings the outbox makes no entries for older events. So after it every handler is backfilled once, for what was cut off before.

**Who starts the update.** An earlier release may still have the store open. So **every write checks** that the format is the one its program
found at opening. If it is not, nothing is written, and the program stops and says that it must be restarted. Reads are not checked.
- *angzarr's own program, on a shared database*, stops when it finds an older store, and says that an update is needed. The store is untouched, and the old
  copies go on. An operator stops them and runs the update.
- *A program that embeds angzarr* gets the update at the opening, unless it refuses it and makes the update a step of its own. It should do so if its
  copies share a store, or the others stop at their next write `[proposed]`. So a release that changes the tables cannot be rolled out copy by copy on one Postgres store: from the update on, every copy of the release before is refused each write, commands included, until it is replaced.

**What is refused.** The application does not start on a store that is newer than the release, notes no format, was changed by other hands, may not be
updated, holds what the present tables have no place for, or is found damaged. A guess would write over what it misread. The store is left as it was,
and the refusal says why. Opening does not search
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
| **Damaged**: the database says that its own file is broken, or an event that a handler needs is absent, though a later one was recorded | It is the store's fault; do not repeat | Wait, with no dead letter | A repair is needed |
| **Lost for good**: the file was replaced, or a save failed half-way | Try again after the restart | Left as at a crash | A restart is needed |

**Damage is reported until a restart**, also after the repair: the application cannot tell that all of it is mended. The stream that waited does
not need the restart. It goes on by itself once its event is back.

A dead letter for damage would blame a handler for the store's fault. The work goes on by itself once the store can be used again (Bus). An event that
the database returns and nobody can decode is a permanent failure instead, with a dead letter.

With several stores, the others go on. The application stays ready whatever its stores do (Platform). Reads are tried even while a store cannot be
written.

**Finding out that it is over.** The work that waits is tried again: one waiting stream at a time, with growing pauses, and an alert at each try that
fails. The first write that succeeds, a caller's too, sets the rest going. Asking how much room there is would not do, since a quota or
a read-only disk refuses all the same.

A write that hangs is reported too. A restart helps if it is our own, and does not if another process holds the store.

## Blanking an event
*Planned; not in the first release.*

An event that harms whoever meets it can be **blanked**: in its place stands a message of angzarr's own that does nothing and
holds the original whole, in an `Any`. The sequence, the ids, the time and the cause stay `[proposed]`. This is done to the event
itself, so it holds for everybody: the aggregate's own state, every handler, every reader, and every later loading. Nobody is
given it, and a handler that was stuck on it goes on. The write that blanks it also drops the stream's snapshot `[proposed]`.

It is the glass that is broken in an emergency, and never a way of working. A release whose logic copes with the event, or an upcaster, comes
first. Since it changes what recorded history counts for, a company's compliance or audit may need controls beside it that angzarr does not
have, and the documentation will say so.

An operator names the stream and the sequence, by the admin API. angzarr runs none of the author's code for it, so an event that ends the
program each time it is read can be blanked too. Where all is one program, which such an event ends before anybody can call, the same act is a
command that runs before any logic does, as `migrate` is `[proposed]`.

It is an operator's act, and only in a delete build: in any other, recorded history always counts in full. So the operator is told beforehand `[proposed]`:
- the aggregate's state is from now on worked out without the event, though later decisions were made with it;
- a handler that has already handled it keeps what it made of it, and is not told;
- what other streams recorded because of it stands.

It erases nothing: the original is still there.

## Deleting a stream
Deleting frees what is no longer needed or wanted. Personal data is erased by a shred instead (Sealing), which reaches every store.

Only a **delete build** holds the code that removes events. Any other build says that deleting is not enabled, and removes nothing. A stream that
is already deleted is answered as deleted, in every build. A shred removes no event, only sensitive values, and does so in every build. The stream of shreds cannot be deleted.

**What goes, in one write**, whether the stream has ended or not:
- its events, with all their entries in the outbox, and its snapshot;
- the dead letters about its events, which hold those events;
- its state, where the program keeps states in memory. Another copy of the program is told by nobody: there the state goes when something meets the delete;
- the sensitive values of all these, with their index entries, and those of messages that its events caused and that were sent directly *(planned)*.

Where there is no stream, nothing is deleted, no mark is left, and the answer says so: a
mistyped root must stay usable.

**What stays** is a deleted mark, with an entry in the outbox for each that has yet to be told, each handler's position, and suspensions. A handler whose position is before the mark has still
to be told; if it then fails on the delete, that leaves a dead letter as any event does. The write waits for nobody, since one handler that is away would hold it up forever. Whoever asks may wait for handlers to say that they have
heard. Deleting again changes nothing.

**What stays elsewhere:** events that other streams recorded because of a deleted one, and any message that a handler sends when it is told of the
delete. What a handler of the stream keeps in another store, its dead letters included, goes when that handler's coordinator hears of it.

**The bytes.** Once the delete is saved, nobody who starts to read can see what it removed. But a database only marks removed content as free, and the
file would still show it. So SQLite is told to overwrite it, in its log too: at once or, while somebody still reads, by the next delete or when its
last connection closes. The answer to a delete does not say whether that is done yet. The same holds for what a shred deletes. On Postgres this is its operator's task.

**Values kept outside the database** *(planned, held)*. Today every value lies in the same store as its events, so one write removes both. If
claim checks are ever kept elsewhere, such as in files or an object store, no one write covers the two, and a crash between them would leave what was to be deleted. Then
the write that deletes the events also records which values have to go ([intent and reconciliation](../../prior-art.md#write-ahead-intent)); they are
erased, and each is struck off once it is gone. Erasing twice does no harm. What is left over is erased at the next delete, or when the delete is asked for again. Nothing of this is built before such a storage is.

**Copies made earlier** are the platform's to delete, and the answer does not name them: backups, exports, the copy made before an update, events that a
broker still keeps, in its DLQ too, and dead letters that a monitoring tool took over. Putting one back brings the stream back, unnoticed.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| Every write checks the store's format | Check only at opening, and leave it to the platform that no old copy runs | An old program can never write its way into newer tables. The cost: one more condition in every write, and an old copy stops when the store is updated. |
| Refuse a store that notes no format, and all that an unreleased build wrote | Guess the format; read it | Guessing is much code, and may guess wrong. The cost: what is in such a store can only be seen with the build that wrote it. |
| On a shared database, an operator updates | angzarr's own program does it, with a warning; or every change stays readable by the release before | Old copies may still be writing. The cost: a short interruption and a manual step at each release that changes the tables. |
| Deleting needs a special build | A setting | A setting can be wrong by accident; missing code cannot. The cost: two builds to test. |

## Relies on
- **Aggregates**: *Repeats and conflicts* (AGG-SEQ-002), *State, snapshots and old events* (AGG-STATE-002), *Ended and deleted streams* (AGG-DELETE-001).
- **The bus**: *The DLQ* (BUS-STUCK-002, -003, -008) for dead letters, *Stops and crashes* and *The outbox* (BUS-RUN-005), *A handler asked again* (BUS-ORDER-003), *When something is away* (BUS-AWAY-001).
- **Handlers**: *Deletes, ends and shreds* (HANDLER-DELETE-001), which clears records in another store.
- **Management**: *Looking*, for the look before a delete.
- **Sealing**: *Where a value is* (SEAL-VALUE-003), *The shred* (SEAL-REMAINS-001).
- **Platform and transports**: *What the platform hands in*, *Start and stop* (PLATFORM-START-001), *Health* (PLATFORM-HEALTH-ASK-001, PLATFORM-HEALTH-READY-001).
