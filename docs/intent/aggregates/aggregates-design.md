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
| **Ended** | Said of a stream or a fork that takes no new command or fact, because a person or the aggregate itself said so. Its events stay, and a shred is still recorded. |
| **Wiped** | Said of a root whose events were removed, in a purge build. It never starts again. |

## From arrival to answer
```mermaid
flowchart LR
  in[Command or fact] --> form{"Well formed, and of a type it takes?"}
  form -->|no| err[Error]
  form -->|yes| load["Read the stream: snapshot, then later events"]
  load --> id{Id already recorded here?}
  id -->|yes| rep[The events it recorded]
  id -->|no| over{"Wiped, ended, or not forked?"}
  over -->|yes| err
  over -->|no| seq{"Expected sequence holds, or its mode lets it pass?"}
  seq -->|no| serr[Sequence error]
  seq -->|yes| logic[Business logic decides]
  logic -->|refuses| ref[Refusal]
  logic -->|events| write[One write: events, and a snapshot if due]
  write -->|another write came first| load
  write --> ok[Accepted, with its events]
```

The coordinator does all of this but the deciding. **A command** is accepted or refused. A refusal is an answer: nothing
is recorded, and the sender is given the reason, as a message of its own type. **A fact** takes the same road, with no
expected sequence, and the business logic may not refuse it: that is its bug. It may record that the fact does not fit.
The errors below meet a fact too. **Declared.** An aggregate says which commands and facts it takes, which events each
may record, and which refusals it may give. An answer outside that is its bug, and nothing is recorded: a wrong event
would stay for ever. **Waiting for more.** A client may name projectors whose result it also wants. The bus brings it;
this part only checks that the projectors named follow this aggregate, before anything runs. No call waits for other
handlers. **Without waiting:** in one process that call is handled as one that waits, but its sender learns only that it
was handled; a refusal is in the log line alone. It is told if the command was malformed or met a failure. Between
processes it is answered as not implemented. No aggregate has a queue.

## Repeats and conflicts
Once a message is well formed, its id is looked up before anything else is judged. The same id is answered as already
applied, with the events it recorded, even if the stream has since moved on or ended, and whatever its content. If the
call names a projector, it waits only if that projector has yet to handle those events; otherwise it is told that the
projection is unavailable. An id counts within one stream, and a fork is a stream with ids of its own. The recorded
events are the only memory of ids: what was refused, or recorded nothing, is decided afresh. A sender that chooses no id
is given one, but it cannot use that to repeat a call whose answer it never saw. A handler's id is the same each time.

| Conflict mode | What an outdated command meets |
|---|---|
| STRICT, unless its type says otherwise | A sequence error. The business logic is not asked. |
| AGGREGATE_HANDLES | The business logic is also given the events the sender had not seen, and decides. |
| COMMUTATIVE | It is decided on the present state, and recorded if each new event is declared not to conflict with each one the sender had not seen. Otherwise it gets a sequence error. |

A number ahead of the stream is always a sequence error. A command with no expected sequence, and every fact, is decided
on the stream as it is. If another write comes first, it is decided again on the new state, up to a limit the host sets;
then its sender is told.

## State, snapshots and old events
State is built from the stream's events in order. A snapshot saves reading them again and changes no decision. One made
for another kind of state that no upcaster can turn into the present one, or by a release whose major or minor version
differs, is not used: a new release may work out the same kind of state differently. A due snapshot is part of the
events' write, and if it cannot be stored, the command fails. An old event, command, fact or snapshot is turned into its
current form by the upcaster when it is met; what is stored is never changed. One old event may become several; each is
then told apart by its part, beside the sequence. An event the business logic knows but does not use for its state is
passed over, because its author chose so. An event that must be read, but is of a type this release does not know or
cannot be read, stops the decision. One that a usable snapshot already covers is not read. A shredded value reads as
erased, in an event and in a snapshot, and stops nothing.

## Failures
A client's command or fact that is malformed or meets a failure records nothing. The client is told, and told whether
sending it again may help: yes for a transient, no for a bug. It still holds its message, so nothing is saved, but the
log line says so. A bug also raises an alert, so that it is seen even if the client says nothing. angzarr does not try
it again on the client's behalf `[inferred]`. A call cut short before its write records nothing; once the write has
begun it is finished, and the same id finds it. A handler's message that fails is tried again or alerted by its sender's
coordinator (the bus).

## Forks, ended streams and wiped roots
A stream is forked when someone asks, at a stated point. The parent is the main history or another fork. The fork reads
its parent's events up to there, then its own. It holds the personal data it inherits, so a shred reaches it too
(Sealing owns the index). Nothing done in it reaches the parent, which knows nothing of it. A message to a stream not
forked in that edition is an error. A fork of an ended stream is live: the end is its parent's. A person can end a
stream or a whole fork; an aggregate can end its own stream, as the last event it records. An ended or wiped stream
answers every new command and fact with an error that says which, before the business logic. Handlers are told of both
(the bus). Wiping itself is Management's.

## What is kept about each message
Each event names what caused it, where that came from, and the version of the business logic that decided. **One log
line** is written each time a well-formed command or fact arrives, when its handling ends, not for each try inside it:
its id, kind and stream; the outcome (accepted, refused, repeated, sequence error, failed); the first and last sequence
recorded; and the reason, if it was not accepted. A malformed one is logged with its error and what could be read of it.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| Remember ids in the recorded events | A store of used ids | Nothing extra to write or clean up. The cost: a refused command is decided afresh. |

| The type of command chooses the conflict mode | The sender chooses | The author knows which changes conflict. |
| Stop at an unknown event | Skip it, as if unused | A skipped event is a silent failure. The cost: while a release is rolled out, old copies stop at streams where new ones wrote a new type. |
| Snapshot in the events' write | A second write | One write, never out of order. The cost: a snapshot failure fails the command. |
| Trust an id | Compare the contents too | Simpler. The cost: an id used for a second, different command goes unnoticed. |

## Relies on
- A write lands only if the stream is where it was read, and wholly or not at all; a wipe leaves a sign that the root is
  spent (Store). A handler's repeated message has the same id; its failures are tried again or alerted (Bus).
- Business logic says whether its failure is a transient; a crash or a hang is one (Running business code).
- Upcasters are described, connected and checked (Running business code). Declarations are generated (Code generation).
