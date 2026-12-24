---
parent: high-level-design
prefix: STORE
---
# The store

## Purpose
The store keeps what angzarr must not lose: the events, and separately what each handler has done and kept. This part covers how that is saved and
read, what a wipe takes out, how an old store is opened, what happens when the store fails, and how it is moved. It does **not** decide on a command
(Aggregates), deliver or retry (the bus), say what an entry means (Handlers), say what an operator may do (Management), or hold keys (Sealing). The
words stand in the [high-level design](../../high-level-design.md). The rules are in the feature files, as `@STORE-...`.

## More words
| Word | Meaning here |
|---|---|
| **Step** | Handling one command or fact, or one event for one handler, up to its save. |
| **Handler's records** | Its place, entry, letters, unsent messages, and the sequences it was made to skip. |
| **Wiped mark** | What is left of a wiped root itself. It says that it was wiped, and at which sequence. |
| **Format** | How angzarr itself writes things down. The application's own message types are the upcaster's business. |

## What is kept
| | For | Kept until |
|---|---|---|
| **Events** | each stream | a wipe |
| **Newest snapshot** | each stream whose aggregate or process manager declares a state | a newer one, a wipe, or a shred of a subject with a value in it |
| **Place** | each handler and stream | replaced; it outlasts a wipe |
| **Entry** | each projector and reactor, and stream | replaced, or a wipe |
| **Skipped sequences** | each projector that has an entry, for each stream | a wipe |
| **Unsent messages** | a handler with an outbox | their target answers, or a wipe |
| **Letters** | each event or message that failed for good | an operator deletes it, or a wipe |
| **Unfinished list** | each handler, one name for each stream it has still to look at | the handler is up to date there, or has a letter |
| **Sensitive values**, encrypted, and an index of where each subject's are | each stream that has some | a wipe; the values also after a shred, in a build made for wiping |
| **Suspensions, aliases** | what an operator set | an operator changes it |

A handler's records are in the store of its own
coordinator, which need not be where the events are. So they are never compared with the events that the handler was given: a record may name a stream
that this store has never seen. Ids are found in the recorded events themselves, by an index, so a repeat costs the same however long the stream is.
Encrypted values are in a table of the same store, behind an interface that a store of files could fill too.

**A letter** about an event names it and holds no copy, since the event is here `[proposed]`. One about a message holds the message. Whether an event's
letter is processed follows from the handler's place, so nothing is written for it.

**The unfinished list** is the bus's: the names of the streams that a handler still has to look at, and whether the list is complete. It is behind an
interface of the bus, whose first form is a table of the event store. An orderly stop always saves it, in one write of its own; a store that is away at
the stop gets none. If the host turns it on, it is also kept at every write (see *Writing*). Otherwise ordinary work adds nothing to it.

## Writing
**One write.** All that a step leaves in its store is saved together, or none of it is. Only a snapshot may be missing: if it cannot be made or saved, the
rest is saved without it, still in one write, and that is logged.

| Step | In its one write |
|---|---|
| An aggregate decides | Its events, their encrypted values and index entries, and a snapshot if one is due |
| A policy, projector or reactor has handled an event | Its place, its entry if durable, its unsent messages if it has an outbox |
| A process manager has | The same without an entry, and its own events, with a snapshot if due |
| A handler has failed on an event for good | The letter; the place stays before the event; the stream's name leaves the unfinished list |
| An operator has an event skipped | The handler's new place, and the skipped sequence if it is a projector with an entry |

With the unfinished list kept at every write, the write that records events, whoever asks for them, also puts the stream's name on the list of each handler
that wants them. The name goes in the write that saves the handler's place at the end of the stream. If its places are in another store than the events,
that is a small write of its own.

**Only on what was read.** The write says how long the stream it adds to was, where the handler's place was, and which entry it was given. If another
write has changed one of these or taken it away, in this process or another, all of it is refused. So is an answer to a stream that was wiped
meanwhile, the handler's first one there included `[inferred]`. What follows is the asker's. A handler that keeps its records
in another store cannot see the wipe from there; what it saves is cleared when it is told. One overwrite is accepted: a reactor's slow old answer that
comes after its entry was cleared may, rarely, be saved.

**Saved means saved.** The store answers only when a crash or a loss of power can no longer undo the write. That costs a wait for the disk at each
write. A host that sets its database otherwise gives this up knowingly.

## Reading
A read shows the store as it was at one moment: each write whole or not at all, and every one answered before the read began. A long read holds up no
writer. A stream is read in order from any sequence. A wiped one reads as its mark, so nobody takes the gap for lost events. Whether a
stream has ended or was wiped is asked of the store, which knows it without reading the stream from its first event: a snapshot may cover the end, and
the record of a shred may follow it.

## Choosing and moving the store
The host opens the connections and hands them in. SQLite is one file, for one process or a few on one machine. Postgres is a server. One shared set of
tests holds both to the same rules. A store in memory exists for tests alone. An application may have several stores; each stands by itself, and no
write spans two.

**Moving to another.** An export is the whole store as it stood at one moment, as text. An import puts it into an empty store, all or nothing: the
same events and sequences, handlers' places and skipped sequences, letters with their ids, unfinished lists, suspensions, and streams known as wiped. It is refused where anything is kept already, since two
histories cannot be merged. An export is refused while messages are unsent: two stores would each send them. The cost: a message that failed for good needs
an operator first. Keys are never in it: a value whose key was destroyed stays unreadable.

## A store from another release
Opening brings an older store up to date in one write: all of it, or the store is as before. Recorded events are not rewritten. Each says in which
format it was written, and is read in the present one. Changes to the tables that were shipped stay for ever as they were shipped, since every store
checks them; a correction is a further change. The cost: every noted format in which a store may still hold events stays readable. The host may give the
means for a backup first; without them the update goes ahead.

**Who starts the update.** An earlier release that has the store open does not notice an update, and would go on writing in its own way. So the two
must never overlap, and angzarr cannot see whether they do.
- *angzarr's own program, on a shared database*, does not change the tables by itself. A new copy that finds an older store stops and says that an
  update is needed; the store is untouched, and the old copies go on. An operator stops the old copies and
  starts the update: the same program, told to update and nothing else, which then ends (Host and transports, *Start and stop*). Two started at once do no harm:
  the update is one write, and the second finds it done.
- *A host that embeds angzarr* gets the update when it opens the store, unless it refuses it. That suits an application with its own store, which
  replaces itself. One whose copies share a store refuses it, and makes the update a step of its own.

**A server that comes back** after it was lost is asked for its format again before anything else is read or written. It must be the one found when the
store was opened; if not, the application stops and says why, and updates nothing. `[proposed]`

A store is refused, and left as it was, if it is newer than the release, notes no format, was changed by other hands, may not be upgraded, or is found
damaged. The refusal says why, and for a store that notes no format, that an older release can open it and note one. The six earliest export formats are
refused in the same way. One that is away or full is not refused: the application starts, not ready, keeps trying, alerts if it lasts, and goes on when
it is back. If the store then proves to be one that must be refused, the application stops and says why. An update never drops what is
recorded: a store that holds something the present tables have no place for is refused as well, and so is such an export file. Opening does not search for damage,
which would mean reading everything; a full check is a call of its own.

## When the store fails
| What | A caller who needs it is told | Its handlers | The application reports |
|---|---|---|---|
| **Busy**: others are writing | Try again later | Tried again | Nothing |
| **Cannot be written now**: disk full, or server away | Try again later | Given nothing new until it is over | No restart needed |
| **Damaged** | It is the store's fault; do not repeat | The stream met waits, with no letter | A repair is needed |
| **Lost for good**: the file was replaced, or a save failed half-way | Try again after the restart | Left as at a crash | A restart is needed |

With several stores, the others go on. The application is not ready only when none can be used. While a store cannot be written, reads are still
tried.

**Finding out that it is over.** An application that is not ready is sent no calls, so none can show that there is room again. angzarr therefore makes
a small test write, with growing pauses. It changes one value that exists, really reaches the disk, and is undone. The pauses start again only when a
real write is saved. It uses one connection of its own, supplied by whatever opened the store. A host that brings its own connections has none, unless
it hands one in `[proposed]`. Each test that fails alerts, like any transient that lasts. A write that hangs for several times the usual wait is reported: a
restart mends one of our own, and does not mend another process that holds the store.

## Wiping
Only a build made for it holds the code that removes events. Any other build says that wiping is not enabled, and removes nothing.

**In one write** a wipe takes a root, which is one stream, whether it has ended or not. It removes the events with their encrypted values and
index entries, the snapshot, and every handler's entry and skipped sequences. Unsent messages that its events caused go too, and all letters about it: those of
its events, of messages sent to it, and of messages that its events caused, whoever they were for. Such a message never arrives; it may hold what had
to go.

A wiped mark is left, and each handler's place. So a handler whose place is before the mark has still to be told, and is found behind there like
anywhere else. A suspension stays. Nothing holds a wipe up: not a handler, a target that is away, or a slow reader. Wiping again
changes nothing. Whoever asks may wait for handlers to say that they have heard; the write does not.

**Not taken:** other streams' events, though a wiped event caused them, and what the wipe itself causes. What a handler keeps in another store goes
when the wipe reaches it.

**The bytes.** Once the wipe is saved nobody who starts to read can see what it removed. A database only marks removed content as free, so SQLite is
told to overwrite it, in its log too: at once, or, while somebody still reads, by the next wipe or at the close. The same is done for what a shred
deletes. On Postgres this is the operator's. **Copies made earlier** (backups, exports, the one made before an upgrade) are the host's to delete, and
the answer to a wipe says so. Putting one back brings the stream back, unnoticed.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| One write for each step | Several, repaired after a crash | Nothing to repair. The cost: an entry, letter or message that cannot be saved undoes its whole step. |
| Compare only what was read | Lock the stream while deciding | Business logic may be slow, and a crash would leave the lock. The cost: deciding again. |
| Never check a handler's records against events | Refuse or mend what disagrees | The events may be elsewhere. The cost: an older copy put back goes unnoticed. |
| Read old formats for ever | Rewrite everything at an upgrade | What is recorded stays as it was. The cost: code for each old format. |
| Refuse a store that notes no format, and the six earliest export formats | Guess the format, and read every one there ever was | A guess would write over what it misread, and the guessing is much code. The cost: such a store or backup must first be opened with an older release. |
| On a shared database, angzarr's own program leaves the update to an operator | Update by itself, with a warning; or make every change readable by the release before | Old copies still running would write into tables they do not know. The cost: a short interruption and a manual step at each release that changes the tables. |
| An embedding host gets the update at the opening | Ask every host for a step of its own | One application with its own store has no old copy running. The cost: a host whose copies share a store must know to refuse it. |
| Ask a server that comes back for its format `[proposed]` | Trust it; or ask at each write | It may have been updated or replaced meanwhile. Asking at each write would slow all of them. The cost: an update made while the connection holds goes unnoticed. |
| Start while the database server is away | Fail the start | Recovery would depend on whatever restarts the application. The cost: a wrong address looks like a slow server. |
| A test write | Ask how much room there is | Room is not permission: quotas, a read-only disk. |
| One connection for the test write | Share those that do the work | A test never waits behind real work, nor holds it up. The cost: a connection more, and none for a host that brings its own. |
| A cleared entry leaves nothing | Keep a counter, so that a slow old answer is recognised | Nothing is left behind. The cost: such an answer may, rarely, be saved after all. |
| Remember what a projector skipped | Nothing; the event is met again when the entry is loaded again | The load would fail there each time, and a skip is final. The cost: a small record for each skip, kept until a wipe. |
| Encrypted values in a table | In files beside the store | One write covers them. The interface leaves files possible. |
| Only the newest snapshot | Several | An older one saves work only for questions about the past. |
| Wiping needs a special build | A setting | A setting can be wrong by accident; missing code cannot. The cost: two builds to test. |
| Ready while at least one store can be used | Not ready if any fails | One full disk would stop unrelated work. The cost: it is still sent calls that it must turn away with "try again". |
| A wipe takes letters that hold messages for other streams, as it takes unsent ones | Keep those letters | They would be copies of what had to go. The look before a wipe shows them. The cost: such a message is never sent. |
| Removed bytes are overwritten | Leave them for the database to use again | They could be read from the file. The cost: a wipe writes more. |
| A wipe leaves each handler's place | Remove it, and note who has still to be told | The place already says it. The cost: a number for each handler stays. |
| A letter names its event | Copy the event into the letter | One copy to wipe, and none to grow old. The cost: a letter says little without its store. |
| A wipe waits for nobody | Wait until all is delivered | One handler that is away would hold it for ever. The cost: what was not yet sent is never sent. |

## Relies on
- **Aggregates**, *State, snapshots and old events* (AGG-STATE-002): says when a snapshot is due and whether it is usable.
- **Aggregates**, *Ended and wiped streams* (AGG-OVER-001): asks whether a stream has ended or was wiped, to refuse messages.
- **Aggregates**, *Repeats and conflicts* (AGG-SEQ-002): decides again after a refused write.
- **The bus**, *How it works* (BUS-STUCK-002, BUS-STUCK-003, BUS-RUN-002): says what a letter and the unfinished list mean, and gives handlers nothing while the store cannot
  be written.
- **The bus**, *The outbox* (BUS-ORDER-003): sends the unsent messages kept here.
- **Handlers**, *The entry* (HANDLER-ENTRY-001, -002): says which entries are durable, and what follows a refused one.
- **Handlers**, *Wipes, ends and shreds* (HANDLER-WIPE-001): tells each handler of a wipe, and clears its records in another store.
- **Handlers**, *The entry*: a projector that loads its entry again passes over the skipped sequences kept here.
- **Management**, *Acting* (MANAGE-ANSWER-001): takes an operator's wipe, deletion of a letter, or alias, and shows what is behind.
- **Sealing**, *Shredding a subject* (SEAL-REMAINS-001), and *The index*: a shred leaves every event as it is; encrypted values are kept beside their
  event, and a purge build deletes them.
- **Host and transports** (HEALTH-ASK-001, HEALTH-READY-001): shows "not ready", and asks for a restart only where one helps.
- **Host and transports**, *What the host hands in* and *Start and stop* (HOST-START-001): connections, clock, the means for a backup, and which
  failure stops a start.
