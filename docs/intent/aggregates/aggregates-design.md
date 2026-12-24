---
parent: high-level-design
prefix: AGG
---
# Aggregates

## Purpose
An aggregate decides. It is given a command, and records events or refuses; or it is given a fact, and records it. This
part covers everything from the arrival of a command or fact at the aggregate's coordinator to the answer. It does
**not** decide who hears of the events (the bus), what a handler does with a refusal (Handlers), how bytes are kept or
wiped (Store, Management), or who may send a command (the host). An aggregate may read the outside world, and never
changes it. The words stand in the [high-level design](../../high-level-design.md). The rules are in the feature files,
as `@AGG-...`.

## More words
| Word | Meaning here |
|---|---|
| **Client** | Whoever sends a command or fact and is not a handler. |
| **Expected sequence** | The sequence at which a command's sender believes the stream's next event will land. Optional. |
| **Conflict mode** | What a type of command wants done when it is outdated: the stream has moved past its expected sequence. |
| **Fork**, **edition** | A fork is one stream's "what if". An edition is the name that such forks share; the main history has none. |
| **Ended** | Said of a stream that takes no new command or fact, because a person or the aggregate itself said so. Ending an edition ends every stream forked in it. Its events stay, and a shred is still recorded. |
| **Subject** | What a sensitive value is encrypted for: a person, a company, a contract. Shredding destroys the key of one subject (Sealing). |
| **Wiped** | Said of a stream whose events were removed, in a purge build. It never starts again. Wiping a stream wipes the forks made from it too; one fork can be wiped alone. |

## From arrival to answer
```mermaid
flowchart LR
  in[Command or fact] --> form{"Well formed?"}
  form -->|no| err[Error]
  form -->|yes| id{Id already recorded here?}
  id -->|yes| rep[The events it recorded]
  id -->|no| over{"Wiped, ended, not forked, or of a type it does not take?"}
  over -->|yes| err
  over -->|no| seq{"Expected sequence holds, or its mode lets it pass?"}
  seq -->|no| serr[Sequence error]
  seq -->|yes| load["Read the state: snapshot, then later events"]
  load --> logic[Business logic decides]
  logic -->|refuses| ref[Refusal]
  logic -->|events| write[One write: events, and a snapshot if due]
  write -->|another write came first| id
  write --> ok[Accepted, with its events]
```

The coordinator does all of this but the deciding. **A command** is accepted or refused. A refusal is an answer: nothing
is recorded, and the sender is given the reason, as a message of its own type. Sensitive values in an answer are closed
(Sealing). **A fact** takes the same road, with no expected sequence, and the business logic may not refuse it: that is
its bug. It may record that the fact does not fit. The errors below meet a fact too. **Declared.** An aggregate says
which commands and facts it takes, which events each may record, and which refusals it may give. An answer outside that
is its bug, and nothing is recorded: a wrong event would stay for ever. **Waiting for more.** A client may name handlers
of any kind and wait for what each makes of the events. The bus brings it; this part only checks that each one named
follows this aggregate, before anything runs. A handler that is not named is not waited for. **Without waiting:** in one
process that call is handled as one that waits, but its sender learns only that it was handled; a refusal or a sequence
error is in the log line alone. It is told if the command was malformed or met a failure. Between processes it is
answered as not implemented. No aggregate has a queue.

## Repeats and conflicts
Once a message is well formed, its id is looked up before anything else is judged or any event is read. The same id is
answered as already applied, with the events it recorded, even if the stream has since moved on or ended, and whatever
its content. If the call names a handler, it waits only if that handler has yet to handle those events; otherwise it is
told that they are already handled, without the result. An id counts within one stream, and a fork is a stream with ids
of its own. The recorded events are the only memory of ids: what was refused, or recorded nothing, is decided afresh. So
a late copy of a refused command may be accepted; a sender whose decision rests on what it saw, a handler too, should
state the expected sequence, which stops that. A sender that chooses no id is given one, but it cannot use that to
repeat a call whose answer it never saw. A fact from outside takes its id from the name the outside system gives it, so
whoever passes on facts of several systems must keep their names apart. A handler's id is made from the event, the
handler's name and the message's place in its answer. It names that place and not the content: if a corrected handler
answers differently, a message in a place already taken is dropped, and one that moved to a new place is recorded again.
So the corrected handler must keep the messages already taken in their places `[proposed]`.

| Conflict mode | What an outdated command meets |
|---|---|
| STRICT, unless its type says otherwise | A sequence error. The business logic is not asked. |
| AGGREGATE_HANDLES | The business logic is also given the events the sender had not seen, and decides. |
| COMMUTATIVE | It is decided on the present state, and recorded if each new event is declared not to conflict with each one the sender had not seen. Otherwise it gets a sequence error. |

A number ahead of the stream is always a sequence error. A command with no expected sequence, and every fact, is decided
on the stream as it is. angzarr's own events there, a shred's or a fork's, conflict with nothing and are not shown. If
another write comes first, it is decided again on the new state, up to a limit the host sets; then its sender is told.
If that write was another copy of the same command, it is a repeat.

## State, snapshots and old events
State is built from the stream's events in order. A snapshot saves reading them again and changes no decision. One made
for another kind of state that no upcaster can turn into the present one, or by a release whose major or minor version
differs, is not used: a new release may work out the same kind of state differently. A due snapshot is part of the
events' write, and if it cannot be stored, the command fails. An old event, command, fact or snapshot is turned into its
current form by the upcaster when it is met; what is stored is never changed. Each old event becomes exactly one current
event: an upcaster that gives more or fewer has a bug. An event the business logic knows but does not use for its state
is passed over, because its author chose so. An event that must be read, but is of a type this release does not know or
cannot be read, stops the decision. One that a usable snapshot already covers is not read, and stops the stream only
once that snapshot is dropped. A shredded value reads as erased, in an event and in a snapshot, and stops nothing. Nor
does angzarr's own event that says so, which no aggregate need declare.

## Failures
A client's command or fact that is malformed or meets a failure records nothing. The client is told, and told whether
sending it again may help: yes for a transient, no for a bug. It still holds its message, so nothing is saved, but the
log line says so. The one exception is a fact that needs a sensitive value of a shredded subject (Sealing). A bug also
raises an alert, so that it is seen even if the client says nothing. angzarr does not try it again on the client's
behalf. If the write itself broke off, it may have been recorded all the same: only the same id makes sending it again
safe. Logic that crashes or hangs is a transient, whether or not its process lives. A call cut short before its write
records nothing; once the write has begun it is finished, and the same id finds it. A handler's message that fails is
tried again or alerted by its sender's coordinator (the bus).

## Forks, ended and wiped streams
A stream is forked when someone asks, at a stated point. The parent is the main history or another fork. The fork reads
its parent's events up to there, then its own, and uses only snapshots of its own. If the parent is wiped meanwhile, the
fork is refused or is wiped with it. It holds the sensitive values it inherits, so a shred reaches it too (Sealing owns
the index). Nothing done in it reaches the parent, which knows nothing of it. A message to a stream not forked in that
edition is an error. A fork of a stream that was ended, or is ended later, is live: the end is its parent's. A person
can end a stream or an edition; an aggregate can end its own stream, as the last event it records. Whether a stream has
ended is asked of the store, not told from the events read. An ended stream still records that sensitive values in it
were shredded. An ended or wiped stream answers every new command and fact with an error that says which, before the
business logic. Handlers are told of both (the bus). Wiping itself is Management's.

## What is kept about each message
Each event names what caused it, where that came from, and the version of the business logic that decided. **One log
line** is written each time a well-formed command or fact arrives, when its handling ends, not for each try inside it:
its id, kind and stream; the outcome (accepted, refused, repeated, sequence error, failed); the first and last sequence
recorded; and the reason, if it was not accepted. A malformed one is logged with its error and what could be read of it.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| Remember ids in the recorded events | A store of used ids | Nothing extra to write or clean up. The cost: a refused command is decided afresh, and a late copy of it may be accepted. |
| Trust an id | Compare the contents too | Simpler. The cost: an id used for a second, different command or fact goes unnoticed. |
| The type of command chooses the conflict mode | The sender chooses | The author knows which changes conflict. |
| One sequence error, whatever the mode, and no limit on how much the sender had not seen | An error of its own for a declared conflict; a limit after which every command is an error | The sender does the same in each case: read again, decide again. |
| Stop at an unknown event | Skip it, as if unused | A skipped event is a silent failure. The cost: while a release is rolled out, old copies stop at streams where new ones wrote a new type. |
| An upcaster gives one event for one | It may split an old event into several, or merge or drop some | A sequence names one event. The cost: an old event that held two things stays one, so whoever handles the new kind also handles the old, combined one. |
| Drop a snapshot at each new minor version | Keep it while its kind of state fits | A release may mend a sum, and an old snapshot would carry the mistake on unseen. The cost: each stream is read whole once, and again and again while copies of two minor versions run side by side. |
| Snapshot in the events' write | A second write | One write, never out of order. The cost: a snapshot failure fails the command. |
| Logic that crashes or hangs is a transient | Call it a bug, after a count of crashes | A handler's message that keeps failing alerts anyway. The cost: a crash that a client's message meets is told to the client and logged, and alerts nobody. |
| A bug alerts a person, though the client is told | Tell only the client | It will meet every client, and none may say so. |
| Without waiting, tell the sender only that it was handled | Tell it of a refusal, or queue the command | An application must not rely, in one process, on what it would not get between processes. The cost: the call itself works in one process only, so code that uses it does not run unchanged between processes. |
| A stream can be ended | Only wipe it, or leave it open | Without it nothing could say that a "what if" is finished. |
| Forks go on when their parent ends | End them with it | The parent knows nothing of its forks, and an aggregate that ends itself would stop every "what if" on it. The cost: a forgotten fork stays open. |
| One fork can be wiped alone | Only a stream's main history, with every fork | A "what if" can be erased without touching what is. |
| Business logic answers with all its events | Decide in steps, each on the state after the last | The coordinator cannot see steps, and one answer is easier to check. |

## Relies on
- A write lands only if the stream is where it was read, and wholly or not at all; a wipe leaves a sign that the stream
  is spent (Store). A handler's repeated message has the same id; its failures are tried again or alerted (Bus).
- Business logic says whether its failure is a transient; logic that crashes or hangs is one (Running business code).
- Upcasters are described, connected and checked (Running business code). Declarations are generated (Code generation).
