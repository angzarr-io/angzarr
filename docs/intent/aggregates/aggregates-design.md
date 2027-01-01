---
parent: high-level-design
prefix: AGG
---
# Aggregates

## Purpose
An aggregate decides. It is given a command, and records events or refuses; or it is given a fact, and records it.
This part covers everything from the arrival of a command or fact at the aggregate's coordinator to the answer. It
does **not** decide who hears of the events (the bus), what a handler does with a refusal (Handlers), how bytes are
kept or removed (Store), or who may send a command (the platform). The words stand in the [high-level
design](../../high-level-design.md). The rules are in the feature files, as `@AGG-...`. What `[proposed]`, `[open]`,
`[inferred]` and *(planned)* mean stands there too.

## More words
| Word | Meaning here |
|---|---|
| **Client** | Whoever sends a command or fact and is not a handler. |
| **Expected sequence** | The sequence at which a command's sender believes the stream's next event will land. Optional. A command is **outdated** if the stream has moved past it. |
| **Conflict mode** | What a type of command wants done when it is outdated. |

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

The coordinator does all of this but the deciding. **A command** is accepted, and all its events are recorded together;
or it is refused, and nothing is recorded. The sender is given the reason, as a message of its own type.

**A fact** takes the same road, without an expected sequence. It has already happened, so the business logic may not
refuse it; doing so is its error. It may record that the fact does not fit. The errors in the chart meet a fact too.

**The business logic is pure**, a [decider](../../prior-art.md#decider). It is fed facts and data from the outside world, and decides on what it knows: the
message, the state and the time that it is given. It neither reads the outside world nor changes it. The coordinator
may ask it again, when another write came first or after a crash, and must get the same answer to the same question.
If a decision needs data that is up to the second, such as a price, that data belongs in the command. What may be a
little older can come as a fact, which a reactor or an ingester reports. An event can then keep what the decision
rested on.

**Only what is declared.** An aggregate declares which commands and facts it takes, which events each may record, and
which refusals it may give. Any other answer is its error, and nothing is recorded, since a wrong event would stay for
ever.

**Waiting for more.** The answer does not wait for what others do with the events. But a client may name handlers, and
wait for what each makes of the events (Bus). Each one named must follow this aggregate; that is checked before anything
runs.

## Repeats and conflicts
Every command and fact has an id. Once a message is found well formed, its id is looked up in its stream, before
anything else is judged. If it is there, this is the same message again, whatever its content. Nothing runs, and the
answer is "already applied", with the events it recorded, even if the stream has since moved on or ended. A handler that
the call names is waited for only if it has still to handle them. So a sender whose answer was lost can safely send
again: an aggregate is an [idempotent receiver](../../prior-art.md#idempotent-receiver). The content does not count, because a handler that is asked about an event again may answer a little differently, and
would be stuck if that were refused. So an id must never be used for a second message: its sender hears "already applied",
and the message is not looked at.

The recorded events are the only memory of ids. A message that was refused, or that recorded nothing, is decided afresh
when it comes again. So a late copy of a refused command may be accepted; a client that must not have that states the
expected sequence. For a handler's command it is accepted as a cost.

| Message | Its id |
|---|---|
| **A client's command** | The one that its caller set, such as the number of the form that was sent (an [idempotency key](../../prior-art.md#idempotency-key)). It must have one. |
| **A fact from outside** | The id that the outside system gave it, if the sender names one, and it should. Without one, a hash of the fields that its type marks as the parts of its id. |
| **A handler's command or fact** | Made from the event it answers, or the refused command, the handler's name, the target stream, the message's type, and its rank among those of that type to that stream. |

**The outside id** must name what happened, not what it happened to: the capture, not the payment. The sender keeps the
ids of several outside systems apart, since an id counts within one stream.

**The hash of a fact's parts** is a [name-based UUID](../../prior-art.md#uuid) (version 5), as a stream's root is when it is made from a business
key. It covers the stream, the fact's type, and the fields that the author marked as the parts of the id:
the payment's number and the attempt, say. Nothing else counts, so the time of sending may differ. The target's
coordinator makes it, so all languages agree. The parts must tell apart what may rightly be reported twice:
if a price change is known by the new price alone, a later return to an earlier price is taken for a repeat, and lost.

**A client's command without an id** is refused as malformed, before anything is stored, with an error that says why. So
is a fact with neither an id nor marked fields that hold something.

**Sequences are control logic, not data.** They order a stream, tell a handler's place in it, and show that a view is old.
A mismatch says only that something was recorded since, not what, so no business meaning is drawn from it, and no
sequence stands in a payload. What a decision rests on, such as a balance or a deposit that must still stand, the aggregate
checks in its own state.

**A conflict.** Whoever decided on an old view must not overwrite what it did not see. So a client's command may state the
expected sequence ([optimistic concurrency](../../prior-art.md#optimistic-concurrency)); a handler's states none (Handlers). A number ahead of the stream is always a sequence error. For an outdated command, its type says what
happens:

| Conflict mode | What an outdated command meets |
|---|---|
| STRICT, unless its type says otherwise | A sequence error. The business logic is not asked. |
| AGGREGATE_HANDLES | The business logic is also given the events the sender had not seen, and decides. |
| COMMUTATIVE | It is decided on the present state. Its events are recorded only if their types are declared not to conflict with the types of all events that the sender had not seen ([conflict detection](../../prior-art.md#conflict-detection)). Otherwise it gets the same sequence error. |

**Commands and facts can be stacked**: several are sent on one view of the stream, by one sender or many, and none waits
for another. Each is decided, one after another, on what those before it left, and recorded after them. Facts always stack, and so do
commands that state no sequence. Commands that state one stack if they are COMMUTATIVE and their events are declared not
to conflict; an event type may be declared so with itself, so that ten "add an item" on one view all count. Each needs
an id of its own, or it is taken for a repeat.

A command without an expected sequence, and every fact, is decided on the stream as it is. angzarr's own shred event in
the stream conflicts with nothing, and is not shown.

If another write lands first, the message goes back to the look for its id. It is decided again on the new state, up to
a limit that the platform sets; then its sender is told to try later.

## State, snapshots and old events
**State** is built from the stream's events, in order. The business logic is given all of them in their current form, so
it need not know old ones.

**New events are worked into the state before they are saved**, those of a command and of a fact alike. If the logic
fails or crashes on one, nothing is recorded and the sender is told: of a failure with a reason of its own, of a crash
as of any other crash (AGG-STATE-003). Only the component library does this: a faulty library, or logic written without
ours, can have an event recorded that its state cannot take, and nothing stops it or tells you. Where it is done, a
transition that the aggregate cannot take never gets into its history, where it would fail again at every loading. It
costs little: the state is there already, and only the new events are added. It holds for the release that decides; a
later one may still fail on an event that this one took. No handler is asked. Every save would wait for all who listen,
and that load would cripple the system. Besides, a projector's or a reactor's work would be done by the asking, and a
policy may be another program that is away.

**An [upcaster](../../prior-art.md#upcasting)** turns an old event, command or fact into its current form when it is met. What is stored never changes.
It makes one event of each event, and one new type of each old type; anything else is its error. Splitting an event into several,
the first at the old sequence and the others at the end of the stream, is *(planned)*.

**An event that must be read and cannot be** stops the decision, since a state that left it out would be wrong and
nobody would know. An unknown type is a transient, because a newer copy of the application may have recorded it.
Content that cannot be decoded is a permanent failure. These stop nothing:

- an event that the logic declares but does not use for its state;
- an event that a usable snapshot already covers;
- an erased value, which reads as erased, and the shred event.

**A [snapshot](../../prior-art.md#snapshot)** saves reading, and changes no decision. One made for another kind of state, or under any other version of
the business logic, is not used, and none is ever upcast. One is due when a stream has gained 100 events since its last; the
platform can set another number, also for a single aggregate. A due snapshot is saved in the same write as the events, so an
older one never replaces a newer one. If it cannot be made, saved or read, that is logged and the command goes on; it
stays due.

## Failures
A client's command or fact that is malformed, or meets a failure, records nothing. The client is told, and told whether
sending it again may help: yes for a transient, no for a permanent failure. It still holds its message, so nothing goes on the DLQ. A permanent failure
or a crash also raises an alert, since it will most likely meet every client and none may say so. angzarr does not try again on the client's
behalf.

- **If the write broke off**, the events may have been recorded all the same. Only the same id makes sending it again
  safe.
- **Cut short**, a call records nothing if its write had not begun; a write that has begun is finished, unless the time
  of a stop is up first.
- **Logic that crashes or hangs** is a transient; why a crash is caught is Bus' (*When business code crashes*). While a hanging call still runs in the application's own process, no
  new call is started for its stream, and the sender is told to try again. Calls that were under way by then may hang as well.
- **A shredded subject** *(planned)*. A command whose events need a new value encrypted for one, or a fact that does, gets
  angzarr's own error: it is final, and says why. A handler that sent the command hears it as a refusal.
  For a handler's fact it is a failure of the event that led to it (Sealing).
- **A handler's message** has nobody waiting. At a permanent failure the event that led to it goes on the DLQ of its sender at once. At a transient that
  event waits and is tried until it is handled, but for a crash that comes too often (Bus). Sensitive values that cannot be fetched are a transient.

## Ended and deleted streams
**A stream is ended** by a person, or by its aggregate with the last event of an answer. Its events stay, and shreds are
still recorded in it, but it takes no new command or fact. A person's call may name handlers to wait for, and is answered
with the event that ended the stream, by this call or an earlier one, or with *no such stream*. An aggregate's answer may
hold the end alone. An answer with anything after the end is a mistake of the component: nothing of it is recorded.
A command that meets an end recorded meanwhile is refused; an end that meets an event recorded meanwhile follows it.
Nothing commutes with an end, so a COMMUTATIVE command decided on an outdated view, whose answer ends the stream, gets the sequence error.

**A stream is deleted**, ended or not, by one call to its coordinator, from an operator, a program, or a handler that
declares it. Its events are removed, in a delete build only. The business logic is not asked. The call may name handlers
to wait for, as for an end, and state the expected sequence, since a program that prunes chose the stream
by what it saw. The answer is one of these: *deleted*, by this call or an earlier one, with what each named
handler answered (what may be left elsewhere, or for a while in the file: Store); or *no such stream* or *moved on*, and nothing was changed.
A caller who was waiting for a handler of an event may hear *deleted*, though the handler had just handled it.
A build that cannot delete answers with an error.

**An aggregate that the application has given up** has no component any more, but its streams may still have to go. An operator
deletes one by the same call, if the store has it; else the name may be mistyped, and he gets an error. He gets one too for an aggregate that
another process has. Nobody declares an aggregate as given up.
No business code is asked first, as there is none. Of its handlers only a projector can still be there, and that of the program that is asked is told: a policy or a reactor
of an aggregate that nobody has keeps the program from starting.
**Warning: ask the newest, full program.** An older copy during a release, or a build without the component, cannot tell that the aggregate is not given up.
It deletes the stream, and a projector that only another program has is not told and goes on showing it. If such a program was asked, run a catch-up in the full one.

**Who asked.** A call that ends or deletes a stream brings an id, as a client's command does, and may bring a correlation;
without one, its id is the correlation. The end or the delete names that id as its cause. A handler's delete has both from its
message.

**Afterwards** every new command and fact gets an error that says which of the two happened, before the business logic.
What is over never begins again by accident; a new life is a new root. The handlers are told (Bus).

## A cover as text *(planned)*
Between components a cover is a message. Wherever a string is wanted, it has one text form, by the [URI standard, RFC
3986](../../prior-art.md#uri). One function in each language's library writes and reads it.

```text
order/0192f3a4-5b6c-7d8e-9f01-23456789ab07            a stream
order/0192f3a4-5b6c-7d8e-9f01-23456789ab07#17         the event at sequence 17

text      = aggregate "/" root [ "@" edition ] [ "#" sequence ]
aggregate = ALPHA *( ALPHA / DIGIT / "-" / "_" )
root      = the UUID, lowercase, with hyphens
edition   = 1*( ALPHA / DIGIT / "-" / "." / "_" / "~" / "%" and two of 0-9, A-F )
sequence  = a decimal number, with no leading zero
```

- **An edition** is a named what-if beside the real history ([Editions](../editions/editions-design.md)). Until that
  feature is built, a message that names one is refused as "unknown edition", and nothing is recorded.
  Other characters in its name are escaped as in any URI.
- **An aggregate's name** is limited to these characters, so it is never escaped. Another name is refused
  when code is generated, and at a start.
- **As a complete URI** it has `angzarr:` in front. A reader takes both, and they mean the same.
- **One spelling.** Apart from `angzarr:`, two texts are equal exactly when they name the same thing. A reader refuses
  what a writer would not have written.

## What is kept about each message
**Each event** names what caused it, where that came from, and the version of the business logic that decided. So a
person can find what a faulty release recorded.

**One log line** says what became of a command or fact, each time a well-formed one arrives, since a refused command
leaves no other trace. It holds the id, kind and stream; the outcome (accepted, refused, repeated, sequence error,
failed); the sequences recorded; and the reason, if it was not accepted. A malformed one is logged with its error and
what could be read of it, never with a sensitive value.

## Decisions
| Decision | Refused | Why, and the cost |
|---|---|---|
| A handler's id rests on its event, name, target, type and rank | The rank in the whole answer; a name the author gives | A corrected handler may answer in another order without repeating or losing a message. The cost: if it now sends other content under the same id, the first message stands. |
| Whether two events conflict goes by their types | By what each touches | Things that change independently are streams of their own. The cost: within one stream, all changes of a type stack, or none do. |
| Stacked messages stand alone | A stack recorded whole or not at all | One message, one decision, one answer. What must happen together is one command. |
| A client's command brings its own id | A random id; a hash of its content or of marked fields | A random id records each repeat: a second click, or a command built anew after a crash. A hash takes a command that is rightly sent twice for a repeat, and loses it for good. The cost: each caller must have an id to give. |
| A fact without an id is known by a hash of the fields marked for it | A hash of the whole fact | It has already happened, so its own fields can say which one it is. The whole holds the time of sending too. The cost: the wrong parts lose a fact. |
| Stop at an unknown event, as a transient | Pass over it; call it permanent | The cost: during a release old copies stop at such streams, and a type removed by mistake looks the same. |
| One event for one in an upcaster | Merge or drop events | A sequence names one event. The cost: until splitting is built, an old event that held two things stays one, and the logic goes on handling it. |
| One new type for each old one | Choose by the content | The declarations alone say which old types reach a handler. |
| A snapshot every 100 events, unless the platform says otherwise | At every write | A large state is not written again each time. The cost: a command reads up to 99 events besides, and they travel to the business logic. |
| Drop a snapshot at any other version | Only at a new minor version | An author who forgot to raise it would get a wrong state in silence. The cost: each stream is read whole once after every release. |
| A snapshot's own failure is only logged | Fail the command | The cost: a stream whose snapshot always fails is read ever longer. |
| Logic that crashes is a transient, and the aggregate counts nothing | Permanent, after a count of crashes | For a handler's message its sender's bus counts, and puts the event that led to it on the DLQ after too many. One that a client meets is alerted, like a permanent failure. |
| The logic never reads outside | It may read, but not write | The same question gets the same answer, in a test, a second try or an edition. The cost: whoever sends the command has to ask first. angzarr cannot check that an author keeps to it. |
| Answer with all events at once | Decide in steps | The coordinator cannot see steps, and one answer is easier to check. |
| A text form beside the cover | The cover as a string on the wire; `?edition=trial` | A message needs no parsing, and shells take `?` for a pattern. |

## Relies on
- **Store**, *Writing*, *Deleting a stream* (STORE-DELETE-001): one whole write, only on what was read; the mark of a
  delete.
- **Bus**, *The DLQ*, *A caller who waits* (BUS-STUCK-002, BUS-CALL-001): what follows when a handler's message fails; waiting for handlers.
- **Handlers**, *Deletes, ends and shreds*: which deletes a handler may send, and what it hears of them.
- **Sealing**, *The shred* (SEAL-SHRED-002, -005): shred events; late commands and facts.
- **Platform and transports**, *Business logic, wherever it is*: what counts as a transient; how an upcaster is described.
- **Code generation**, *What an author declares*: the declarations.
