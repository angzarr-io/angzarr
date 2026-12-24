---
parent: high-level-design
prefix: AGG
---
# Aggregates

## Purpose
An aggregate decides. It is given a command, and records events or refuses; or it is given a fact, and records it. This
part covers everything from the arrival of a command or fact at the aggregate's coordinator to the answer. It does
**not** decide who hears of the events (the bus), what a handler does with a refusal (Handlers), how bytes are kept or
removed (Store), or who may send a command (the host). An aggregate may read the outside world, and never changes it.
The words stand in the [high-level design](../../high-level-design.md). The rules are in the feature files, as
`@AGG-...`.

## More words
| Word | Meaning here |
|---|---|
| **Client** | Whoever sends a command or fact and is not a handler. |
| **Expected sequence** | The sequence at which a command's sender believes the stream's next event will land. Optional. |
| **Conflict mode** | What a type of command wants done when it is outdated: the stream has moved past its expected sequence. |
| **Ended** | Said of a stream that takes no new command or fact, because a person or the aggregate itself said so. Its events stay. |
| **Deleted** | Said of a root whose events were removed, in a delete build. It never starts again. |

## From arrival to answer
```mermaid
flowchart LR
  in[Command or fact] --> form{"Well formed?"}
  form -->|no| err[Error]
  form -->|yes| id{Id already recorded here?}
  id -->|yes| rep[The events it recorded]
  id -->|no| over{"Deleted, ended, or of a type it does not take?"}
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
follows this aggregate, before anything runs. **Without waiting:** in one process that call is handled as one that
waits, but its sender learns only that it was handled; a refusal or a sequence error is in the log line alone. It is
told if the command was malformed or met a failure. Between processes it is answered as not implemented. No aggregate
has a queue.

## Repeats and conflicts
Once a message is well formed, its id is looked up before anything else is judged or any event is read. The same id is
answered as already applied, with the events it recorded, even if the stream has since moved on or ended, and whatever
its content. If the call names a handler, it waits only if that handler has yet to handle those events; otherwise it is
told that they are already handled, without the result. An id counts within one stream. The recorded events are the only
memory of ids: what was refused, or recorded nothing, is decided afresh. So a late copy of a refused command may be
accepted; a sender whose decision rests on what it saw, a handler too, should state the expected sequence, which stops
that.

**A command** is given an id by the client library when it is built, unless the caller sets one, so sending the same
command again is safe; one built anew, after a crash or a double click, needs an id of the caller's own. A command that
arrives without an id, from a client without the library, is given one, and its sender cannot safely send it again.

**A fact from outside** has the id that the outside system gave it, if its sender names one, and it should. That id must
name what happened, not what it happened to: the capture, not the payment. It must also differ from those of other
systems that report to the same stream. Without one, the id is a hash of the fact, so the same fact again is a repeat.
The target's coordinator makes it, of the stream, the fact's type and its bytes as received, so all languages agree
`[proposed]`. Two real events that read the same are then taken for one, unless a field tells them apart; and a fact
that holds the time of sending is new each time. A fact with a sensitive value and no outside id is refused as
malformed.

**A handler's** id is made from the event, the handler's name, the target stream, the message's type, and its place
among those of that type to that stream. So it stays the same when a corrected handler answers in another order or adds
other messages.

| Conflict mode | What an outdated command meets |
|---|---|
| STRICT, unless its type says otherwise | A sequence error. The business logic is not asked. |
| AGGREGATE_HANDLES | The business logic is also given the events the sender had not seen, and decides. |
| COMMUTATIVE | It is decided on the present state, and recorded if each new event is declared not to conflict with each one the sender had not seen. Otherwise it gets a sequence error. |

A number ahead of the stream is always a sequence error. A command with no expected sequence, and every fact, is decided
on the stream as it is. angzarr's own event there, a shred's, conflicts with nothing and is not shown. If another write
comes first, it is decided again on the new state, up to a limit the host sets; then its sender is told. If that write
was another copy of the same command, it is a repeat.

## State, snapshots and old events
State is built from the stream's events in order. A snapshot saves reading them again and changes no decision. One made
for another kind of state, or under any other version of the application, is not used: a new release may work out the
same kind of state differently. A snapshot is never upcast. A due snapshot is part of the events' write. If it cannot be
made or saved, for its size or another reason of its own, the events are saved without it and that is logged; it stays
due, so the next command tries again. One that cannot be read is logged too, and the events are read instead. Only a
store that cannot be written fails the command. An old event, command or fact is turned into its current form by the
upcaster when it is met; what is stored is never changed. An upcaster makes one new type of one old type, and one event
of each event; anything else is its bug. An event the business logic knows but does not use for its state is passed
over, because its author chose so. An event that must be read, but is of a type this release does not know or cannot be
read, stops the decision. An unknown type is a transient, since a newer copy may have recorded it; content of a known
type that does not decode is a bug. An event that a usable snapshot already covers is not read, and stops the stream
only once that snapshot is dropped. A shredded value reads as erased, in an event and in a snapshot, and stops nothing.
Nor does angzarr's own event that says so, which no aggregate need declare.

## Failures
A client's command or fact that is malformed or meets a failure records nothing. The client is told, and told whether
sending it again may help: yes for a transient, no for a bug. It still holds its message, so nothing is saved, but the
log line says so. The one exception is a fact that needs a sensitive value of a shredded subject (Sealing). A bug also
raises an alert. angzarr does not try it again on the client's behalf. If the write broke off, it may have been recorded
all the same: only the same id makes sending it again safe. Logic that crashes or hangs is a transient, whether or not
its process lives. While a call that hangs still runs in the application's own process, a command or fact to its stream
starts no second call: its sender is told to try again. A call cut short before its write records nothing; a write that
has begun is finished. A handler's message has nobody waiting: a bug that it meets leaves a letter with its sender's
coordinator at once, a transient after a few tries (the bus). Sensitive values that cannot be fetched from its sender
are a transient.

## Ended and deleted streams
A person can end a stream, or an aggregate its own, as the last event it records. Whether a stream has ended is asked of
the store, not told from the events read. An ended stream still records that sensitive values in it were shredded. An
ended stream or a deleted root answers every new command and fact with an error that says which, before the business
logic. Handlers are told of both (the bus).

**A stream is deleted**, ended or not, by one call to its coordinator, from an operator, a program, or a handler that
declares it. The call names the root. It may name handlers to wait for, as for an end, and state the expected sequence
`[proposed]`: if the stream has moved, nothing changes. The business logic is not asked. The answer `[proposed]` is one
of these: *deleted*, with how many events went, what each named handler made of it or its error, and what may be left
(Store); *deleted before*, so the call can be repeated; *no such stream*; *moved on*; *not enabled in this build*.

## A cover as text
Between components a cover is a message. Wherever a string is wanted, it has one text form, by the URI standard, RFC 3986:

```text
order/0192f3a4-5b6c-7d8e-9f01-23456789ab07            a stream
order/0192f3a4-5b6c-7d8e-9f01-23456789ab07@trial      the same stream in the edition "trial"
order/0192f3a4-5b6c-7d8e-9f01-23456789ab07#17         the event at sequence 17
order/0192f3a4-5b6c-7d8e-9f01-23456789ab07@trial#17   the event at sequence 17 of that edition

text      = aggregate "/" root [ "@" edition ] [ "#" sequence ]
aggregate = ALPHA *( ALPHA / DIGIT / "-" / "_" )
root      = the UUID, lowercase, with hyphens
edition   = 1*( ALPHA / DIGIT / "-" / "." / "_" / "~" / "%" and two of 0-9, A-F )
sequence  = a decimal number, with no leading zero
```

- **An aggregate's name** is limited to these characters, so it is never escaped `[proposed]`. A name declared with another
  is refused when code is generated, and at a start.
- **An edition's name** may hold any character. Those not listed are written as `%` and two capital digits for each byte of
  their UTF-8: `a b/c` is `a%20b%2Fc`. Nothing else is escaped. Two names are the same only if their bytes are.
- **Complete.** The text is a relative reference. Where a complete URI is needed, `angzarr:` stands before it. A reader takes
  both, and they mean the same.
- **One spelling.** Leaving `angzarr:` aside, two texts are equal exactly when they name the same stream or event. So a reader
  refuses what a writer would not have written: a UUID in capitals, `%41` for `A`, `@` with nothing after it, a `?`. An
  event's text is refused where a stream is wanted, and the other way round.
- **On a command line** it needs no quotes in bash and in zsh as installed. A zsh with `EXTENDED_GLOB` set takes `#` for a
  pattern, so an event's text is quoted there.

## What is kept about each message
Each event names what caused it, where that came from, and the version of the business logic that decided. **One log
line** is written each time a well-formed command or fact arrives, when its handling ends, not for each try inside it:
its id, kind and stream; the outcome (accepted, refused, repeated, sequence error, failed); the first and last sequence
recorded; and the reason, if it was not accepted. A malformed one is logged with its error and what could be read of it,
never with a sensitive value.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| Remember ids in the recorded events | A store of used ids | Nothing extra to write or clean up. The cost: a late copy of a refused command may be accepted. |
| A handler's id rests on the event, the handler, the target stream, the type, and the place among those | The place in the whole answer; a name the author gives | With the first, or a careless name, a corrected handler repeats or loses messages. The cost: of two messages of one type to one stream with different content, the first stands and the later is dropped. |
| A fact without an outside id is known by a hash of it | Its sender must always name one; a random one | Not every source has an id, and a random one records each repeat. The cost: a real event that reads the same as an earlier one is lost, though its sender is told "already applied"; and a repeat in other bytes, by another release or language, is recorded twice. |
| A fact with a sensitive value needs an outside id | Hash the value, plainly or with its subject's key; hash the rest; a random id | A plain hash can be guessed, and outlives a shred; with the key, a late fact has no id. Without the value, a second change of an email passes for a repeat, and is lost. The cost: a sender without one must make one up, the same at each try. |
| The sender keeps the ids of several outside systems apart `[proposed]` | A field that names the system | Ids meet only within one stream, and few streams hear from two systems. The cost: where they do, and the ids clash, the later fact is lost. |
| Trust an id | Compare the contents too | Simpler. The cost: an id used for a second, different command or fact goes unnoticed. |
| The type of command chooses the conflict mode | The sender chooses | The author knows which changes conflict. |
| One sequence error, whatever the mode, and no limit on how much the sender had not seen | An error of its own for a declared conflict; a limit after which every command is an error | The sender does the same in each case: read again, decide again. |
| Stop at an unknown event | Skip it, as if unused | A skipped event is a silent failure. The cost: while a release is rolled out, old copies stop at streams where new ones wrote a new type. |
| An unknown type is a transient | A bug, left for a person | It passes by itself once a newer copy takes the stream. The cost: a handler's message that meets it leaves a letter after a few tries, though the newer copy may soon be there. A type removed by mistake looks the same. |
| An upcaster gives one event for one, and one new type for each old one `[proposed]` | It may split, merge or drop events; it may choose a type by the content | A sequence names one event, and the declarations alone say which old types reach a handler. The cost: an old event that held two things, or a "status changed", stays one kind, which the logic goes on handling. |
| Drop a snapshot at any other version, patches included | Only at a new minor version, with authors told to raise it | A release may mend a sum, and an author who forgot would get a wrong state in silence. The cost: each stream is read whole once after every release, and more often while two versions run side by side. |
| Snapshot in the events' write | A second write | One write, never out of order. |
| A snapshot's own failure is logged, and the command stands | Fail the command | It only saves reading. The cost: a stream whose snapshot always fails is read ever longer, and each command logs it. |
| Logic that crashes or hangs is a transient | Call it a bug, after a count of crashes | A handler's message that keeps failing leaves a letter anyway. The cost: a crash that a client's message meets alerts nobody. |
| A bug alerts a person, though the client is told | Tell only the client | It will meet every client, and none may say so. |
| Without waiting, tell the sender only that it was handled | Tell it of a refusal, or queue the command | An application must not rely, in one process, on what it would not get between processes. The cost: code that uses it does not run unchanged between processes. |
| A stream can be ended | Only delete it, or leave it open | Without it angzarr and the handlers could not tell that a stream is finished. |
| A delete may state the expected sequence `[proposed]` | Never; always | A program that prunes chose the stream by what it saw. The cost: it looks again if the stream moved. |
| A text form beside the cover | The cover as a string on the wire | A message needs no parsing, and its fields are checked by type. |
| `@` before the edition, `#` before the sequence | `?edition=trial` | Shells take `?` for a pattern. |
| Few characters in an aggregate's name `[proposed]` | Any but `:`, escaped in the text | An author chooses the name, and it also stands in topics, paths and tables. The cost: an application with another name must change it. |
| Business logic answers with all its events | Decide in steps, each on the state after the last | The coordinator cannot see steps, and one answer is easier to check. |

## Relies on
- **Store**: a write lands only if the stream is where it was read, and wholly or not at all (*Writing*); a delete leaves a
  mark (*Deleting a stream*, STORE-DELETE-001).
- **Bus**: a handler's repeated message has the same id; its failures leave a letter (*How it works*, BUS-STUCK-002).
- **Sealing**: which facts are rejected, and that every coordinator records shred events (*The shred*).
- **Host and transports**: business logic says whether its failure is a transient; upcasters are described, connected and
  checked (*Business logic, wherever it is*).
- **Code generation**: declarations are generated (*What an author declares*).
