---
parent: high-level-design
prefix: STORE
---
# The store

## Purpose
The store keeps what angzarr must not lose: the events, and separately what each handler has done and kept. This part covers how that is saved and
read, what deleting a stream takes out, how an old store is opened, what happens when the store fails, and how it is moved. It does **not** decide on a command
(Aggregates), deliver or retry (the bus), say what an entry means (Handlers), say what an operator may do (Management), or hold keys (Sealing). The
words stand in the [high-level design](../../high-level-design.md). The rules are in the feature files, as `@STORE-...`.

## More words
| Word | Meaning here |
|---|---|
| **Step** | Handling one command or fact, one event for one handler, or one waiting message, up to its save. |
| **Handler's records** | Its place, entry, letters, unsent messages, and the sequences it was made to skip. |
| **Deleted mark** | What is left of a deleted stream. It says that it was deleted, and at which sequence. |
| **Format** | How angzarr itself writes things down. The application's own message types are the upcaster's business. |

## What is kept
| | For | Kept until |
|---|---|---|
| **Events** | each stream | the stream is deleted; the same ends all below but places, suspensions and aliases |
| **Newest snapshot** | each stream whose aggregate or process manager declares a state | a newer one, or a shred of a subject with a value in it |
| **Place** | each handler and stream | replaced; it outlasts its stream |
| **Entry** | each projector and reactor, and stream | replaced |
| **Skipped sequences** | each projector that has an entry, for each stream | always |
| **Unsent messages** | a handler with an outbox | their target answers |
| **Letters** | each event or message that failed for good | an operator deletes it |
| **Unfinished list** | each handler, one name for each stream it has still to look at | saved at a stop: the next start; written through: the handler is up to date there, or has a letter |
| **Sensitive values**, encrypted, and an index of where each subject's are | each event, snapshot, entry, letter and message that has some | what holds them goes; an event's also by a shred, in a delete build, while its index entry stays |
| **Suspensions, aliases** | what an operator set | an operator changes it |

A handler's records are in the store of its own
coordinator, which need not be where the events are. So they are never compared with the events that the handler was given: a record may name a stream
that this store has never seen. Ids are found in the recorded events themselves, by an index, so a repeat costs the same however long the stream is.
Encrypted values are in a table of the same store. Only this store's coordinators read them; any other process asks these (Sealing, *The claim check*).

**A letter** about an event names it and holds no copy `[proposed]`; whoever shows or replays it asks the coordinator of the event's stream. One about a
message holds the message. Whether an event's letter is processed follows from the handler's place, so nothing is written for it. The exception is an
event that failed while an entry was loaded again: the place is beyond it already. That letter says so, and is flagged when a load has passed the event.

**The unfinished list** is the bus's: the names of the streams that a handler still has to look at, each with the last sequence recorded there. It is behind
an interface of the bus, whose first form is a table: beside the handler's other records, or, written through, in the event store. An orderly stop saves
it in one write, marked complete, and adds to the names that are there already. So if two copies of one handler run, the mark of one says nothing
about the other `[proposed]`. A store that is away at the stop gets none. Without writing through, ordinary work adds nothing to it.

## Writing
**One write.** All that a step leaves in its store is saved together, or none of it is. Only a snapshot may be missing: if it cannot be made or saved, the
rest is saved without it, still in one write, and that is logged.

| Step | In its one write |
|---|---|
| An aggregate decides | Its events, their encrypted values and index entries, and a snapshot if one is due |
| A policy, projector or reactor has handled an event | Its place, its entry if durable, its unsent messages if it has an outbox |
| A process manager has | The same without an entry, and its own events, with a snapshot if due. Told of a delete, an end or a shred, one such write for each flow, and its place after the last |
| A handler has failed on an event for good | The letter; the place stays before the event; the stream's name leaves the unfinished list |
| An operator has an event skipped | The handler's new place, and the skipped sequence if it is a projector with an entry |
| An operator has an event skipped that failed in a load `[proposed]` | The skipped sequence; the place stays |
| A handler is about to send a message with a sensitive value, without an outbox | The value, under the handler and the event. It goes in the write that moves the place past that event |
| A waiting message is answered | It goes, together with what the handler made of a refusal; or its letter is saved, and it stays |

Every other write, such as a delete or an operator's, is whole or not at all too. A shred is one write for each stream: the shred event, the snapshot dropped
and, in a delete build, the values deleted.

With the unfinished list written through, the write that records events also saves the stream's name, with its last sequence, for each handler that wants
them. The name goes in the write that saves the handler's place at the end of the stream, or a letter, but only if it names no later sequence than the
handler's turn has read: an event recorded meanwhile keeps it. Places in another store than the events make that a small write of its own.

**Only on what was read.** The write says how long the stream it adds to was, where the handler's place was, and which entry it was given. If another
write has changed one of these or taken it away, in this process or another, all of it is refused. So is an answer to a stream that was deleted
meanwhile, the handler's first one there included `[inferred]`. What follows is the asker's. A handler that keeps its records
in another store cannot see the delete from there; what it saves is cleared when it is told. One overwrite is accepted: a reactor's slow old answer that
comes after its entry was cleared may, rarely, be saved.

**Saved means saved.** The store answers only when a crash or a loss of power can no longer undo the write. A host whose database
is set otherwise gives this up knowingly. So does one whose server hands over to a standby that is not synchronous: saved events are then lost, and a
handler whose places are elsewhere never gets those that take their numbers.

## Reading
A read shows the store as it was at one moment: each write whole or not at all, and every one answered before the read began. A long read holds up no
writer. A stream is read in order from any sequence. A deleted one reads as its mark, so nobody takes the gap for lost events. Whether a
stream has ended or was deleted is asked of the store, which knows it without reading the stream from its first event: a snapshot may cover the end, and
the record of a shred may follow it.

## Choosing and moving the store
The host opens the connections and hands them in. SQLite is one file, for one process or a few on one machine. Postgres is a server. Both pass one
shared set of tests. A store in memory exists for tests alone. An application may have several stores; no write spans two.

**Moving to another.** An export is the whole store as it stood at one moment, as text. An import puts it into an empty store, all or nothing, and gives
the same store again. It holds everything in *What is kept*, letters with their ids, deleted marks, and each event in the format it was written in. An import into a store that
holds anything is refused, since two histories cannot be merged. An export is refused while messages are unsent, since two stores would each send them; one that failed for good needs
an operator first. Keys are never in it: a value whose key was destroyed stays unreadable. Nor are the tables of a projector with
storage of its own, and the export says so.

**A projector's own tables never stand in the event store's file**, nor among its tables on Postgres `[proposed]`.

## A store from another release
Opening brings an older store up to date in one write: all of it, or the store is as before. Recorded events are not rewritten. Each says in which
format it was written, and is read in the present one. Changes to the tables that were shipped are never edited, since every store
checks them; a correction is a further change. The host may give the
means for a backup first; without them the update goes ahead.

**Who starts the update.** An earlier release that has the store open does not notice an update, and would go on writing in its own way. The two
must never overlap; angzarr does not look.
- *angzarr's own program, on a shared database*, does not change the tables by itself. A new copy that finds an older store stops and says that an
  update is needed; the store is untouched, and the old copies go on. An operator stops the old copies and
  runs the update (Host and transports, *Start and stop*).
- *A host that embeds angzarr* gets the update when it opens the store, unless it refuses it. One whose copies
  share a store refuses it, and makes the update a step of its own. `[open]`

**A server that comes back** after it was lost is asked for its format again before anything else is read or written. It must be the one found when the
store was opened; if not, the application stops and says why, and updates nothing. `[open]`

A store is refused, and left as it was, if it is newer than the release, notes no format, was changed by other hands, may not be upgraded, or is found
damaged. The refusal says why, and what an older release can do about it. The six earliest export formats are refused in the same way. One that is away or full is not refused: the application starts, not ready, keeps trying, alerts if it lasts, and goes on when
it is back. If the store then proves to be one that must be refused, the application stops and says why. An update drops no event, and
carries letters over. A note that a handler was stuck goes, since its place says the same `[proposed]`. A store or an export file that holds anything else the
present tables have no place for is refused as well. Opening does not search for damage.

## When the store fails
| What | A caller who needs it is told | Its handlers | The application reports |
|---|---|---|---|
| **Busy**: others are writing | Try again later | Tried again | Nothing |
| **Cannot be written now**: disk full, or server away | Try again later | Given nothing new until it is over | No restart needed |
| **Damaged** | It is the store's fault; do not repeat | The stream met waits, with no letter | A repair is needed |
| **Lost for good**: the file was replaced, or a save failed half-way | Try again after the restart | Left as at a crash | A restart is needed |

A stream that met damage is tried again at its next event, or when an operator asks; after a restart too, nothing else tries it.

With several stores, the others go on. The application is not ready only when none can be used. While a store cannot be written, reads are still
tried.

**Finding out that it is over.** An application that is not ready is sent no calls that could show it. So angzarr makes a small test write, with growing
pauses. It changes and saves one value that is kept for this alone, since a write that is undone, or changes nothing, never reaches the disk. The pauses start again only when a
real write is saved. It uses one connection of its own, supplied by whatever opened the store. A host that brings its own connections hands one
in, or its start is refused `[open]`. Each test that fails alerts. A write that hangs for several times the usual wait is reported: a
restart mends one of our own, and does not mend another process that holds the store.

## Deleting a stream
It frees what is no longer needed or wanted. Personal data is marked, and erased by a shred (Sealing), which reaches every store.

Only a delete build holds the code that removes events, or their sensitive values. Any other says that deleting is not enabled, and removes nothing. The
stream of shreds cannot be deleted.

**In one write** a delete takes a stream, whether it has ended or not: the events with their encrypted values and index entries, the snapshot, and every
handler's entry and skipped sequences. It also takes the messages that its events caused, whoever they are for, and those sent to it, unsent or in letters;
the letters about its events; and the values of messages that its events caused and that were sent directly. Such a message never arrives. Where there is no
stream, nothing is deleted, and the answer says so `[proposed]`.

A deleted mark is left, and each handler's place. So a handler whose place is before the mark has still to be told, and is found behind there like
anywhere else. A suspension stays. Nothing holds a delete up: not a handler, a target that is away, or a slow reader. Deleting again changes nothing.
Whoever asks may wait for handlers to say that they have heard; the write does not.

**Not taken:** other streams' events, though a deleted event caused them, and what the delete itself causes. What a handler of the stream keeps in another
store goes when it is told. Messages to the stream that any other handler keeps in another store stay there; the answer says that there may be some, for an
operator to delete `[proposed]`.

**The bytes.** Once the delete is saved nobody who starts to read can see what it removed. A database only marks removed content as free, so SQLite is told
to overwrite it, in its log too: at once, or, while somebody still reads, by the next delete or when its last connection closes. The answer says whether that
is done yet. The same holds for what a shred deletes. On Postgres this is the operator's. **Copies made earlier** (backups, exports, the one made before an
upgrade, events that a broker still keeps) are the host's to delete, and the answer says that too. Putting one back brings the stream back, unnoticed.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| One write for each step | Several, repaired after a crash | Nothing to repair. The cost: an entry, letter or message that cannot be saved undoes its whole step. |
| Compare only what was read | Lock the stream while deciding | Business logic may be slow, and a crash would leave the lock. The cost: deciding again. |
| Never check a handler's records against events | Refuse or mend what disagrees | The events may be elsewhere. The cost: an older copy put back goes unnoticed. |
| Read old formats for ever | Rewrite everything at an upgrade | What is recorded stays as it was. The cost: code for each old format. |
| Refuse a store that notes no format, and the six earliest export formats | Guess the format, and read every one there ever was | A guess would write over what it misread, and the guessing is much code. The cost: such a store or backup must first be opened with an older release. |
| On a shared database, angzarr's own program leaves the update to an operator | Update by itself, with a warning; or make every change readable by the release before | Old copies still running would write into tables they do not know. The cost: a short interruption and a manual step at each release that changes the tables. |
| An embedding host gets the update at the opening `[open]` | Ask every host for a step of its own | Nothing changes for an application of one process. The cost: a host whose processes share a store must know to refuse it, and nothing warns it. |
| Ask a server that comes back for its format `[open]` | Trust it; or refuse each write whose store is no longer in the format found at the opening | It may have been updated or replaced meanwhile. The cost: an update made while the connection holds goes unnoticed. |
| Start while the database server is away | Fail the start | Recovery would depend on whatever restarts the application. The cost: a wrong address looks like a slow server. |
| A test write | Ask how much room there is | Room is not permission: quotas, a read-only disk. The cost: one value that serves nothing else. |
| One connection for the test write | Share those that do the work | A test never waits behind real work, nor holds it up. The cost: a connection more. |
| A cleared entry leaves nothing | Keep a counter, so that a slow old answer is recognised | Nothing is left behind. The cost: such an answer may, rarely, be saved after all. |
| Remember what a projector skipped | Nothing; the event is met again when the entry is loaded again | The load would fail there each time, and a skip is final. The cost: a small record for each skip, for as long as the stream. |
| Encrypted values in a table | In files beside the store | One write covers them. Files can come later behind the same service. |
| A projector's own tables stand elsewhere `[proposed]` | In the event store's file | A long write of the projector would hold up every event. The cost: a file or connection more. |
| Only the newest snapshot | Several | An older one saves work only for questions about the past. |
| Deleting needs a special build | A setting | A setting can be wrong by accident; missing code cannot. The cost: two builds to test. |
| Ready while at least one store can be used | Not ready if any fails | One full disk would stop unrelated work. The cost: it is still sent calls that it must turn away with "try again". |
| Deleting takes letters that hold messages for other streams, as it takes unsent ones | Keep those letters | They would be copies of what had to go. The look before a delete shows them. The cost: such a message is never sent. |
| Removed bytes are overwritten | Leave them for the database to use again | They could be read from the file. The cost: a delete writes more. |
| A letter names its event `[proposed]` | Copy the event into the letter | One copy to delete, and none to grow old. The cost: a look or a replay needs the coordinator of the event's stream. |
| A stop adds its names to those there `[proposed]` | A note of each run | No name is lost. The cost: with two copies of a handler, a crash of one can pass unnoticed. |
| Refuse to delete where there is no stream `[proposed]` | Leave a mark | A mistyped root could never be used. The cost: a copy that a handler has of a root without a stream is not reached. |
| A delete waits for nobody | Wait until all is delivered | One handler that is away would hold it for ever. The cost: what was not yet sent is never sent. |

## Relies on
- **Aggregates**, *State, snapshots and old events* (AGG-STATE-002): says when a snapshot is due and whether it is usable.
- **Aggregates**, *Ended and deleted streams* (AGG-OVER-001, AGG-DELETE-001): asks whether a stream has ended or was deleted, to refuse messages; takes the call that deletes one.
- **Aggregates**, *Repeats and conflicts* (AGG-SEQ-002): decides again after a refused write.
- **The bus**, *How it works* (BUS-STUCK-002, BUS-STUCK-003, BUS-RUN-002): says what a letter and the unfinished list mean, and gives handlers nothing while the store cannot
  be written.
- **The bus**, *The message outbox* (BUS-ORDER-003): sends the unsent messages kept here.
- **Handlers**, *The entry* (HANDLER-ENTRY-001, -002): says which entries are durable, and what follows a refused one; a load passes over the skipped sequences.
- **Handlers**, *Deletes, ends and shreds* (HANDLER-DELETE-001): tells each handler of a delete, and clears its records in another store.
- **Management**, *Acting* (MANAGE-ANSWER-001): takes an operator's deletion of a letter, or alias, and shows what a delete would take.
- **Sealing**, *The shred* (SEAL-REMAINS-001), and *Where a value is* (SEAL-VALUE-003): a shred leaves every event as it is; each value goes with what holds it, and
  a delete build deletes an event's at a shred too.
- **Host and transports** (HEALTH-ASK-001, HEALTH-READY-001): shows "not ready", and asks for a restart only where one helps.
- **Host and transports**, *What the host hands in* and *Start and stop* (HOST-START-001): connections, clock, the means for a backup, and which
  failure stops a start.
