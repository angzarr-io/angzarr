---
parent: high-level-design
prefix: HANDLER
---
# Handlers

## Purpose
A handler responds to events. This part covers the four kinds: what each is asked, answers and remembers.

It does **not** decide which events a handler is given, their order, or what follows a failure (Bus), whether a command is
accepted (Aggregates), or what a person may do (Management). The words stand in the [high-level
design](../../high-level-design.md). The rules are in the feature files, as `@HANDLER-...`. What `[proposed]`, `[open]` and
`[inferred]` mean stands there too.

## More words
| Word | Meaning here |
|---|---|
| **Position** | How far a handler has got in a stream. angzarr alone keeps it, and always saves it. |
| **Entry** | The one thing that angzarr keeps for a projector or a reactor about one stream. |
| **Flow** | One run of a process manager: a stream of its own, holding what it decided. |

## What each kind is asked, and answers
| | Follows | Given with each event | Answers | Remembers |
|---|---|---|---|---|
| **Policy** | one aggregate | nothing more | messages | nothing |
| **Reactor** | one aggregate | its last entry, if it declares one | messages, and its new entry | its entry, or nothing |
| **Projector** | one aggregate or more | its last entry | its new entry, which is also its result; or what to publish | its entry, its own storage, or nothing |
| **Process manager** | several | the state of its flow | messages, and events of its own | its events |

**One aggregate, or several.** Each aggregate is a domain. Reacting across domains is a process manager's work, so a policy
or a reactor that follows two is refused. A projector may follow several, since it decides nothing. No order is promised
between them.

**Sending.** The business logic answers with messages, each with a payload and a root. Any aggregate may be the target. It
follows from the message's type; if several aggregates take the type, or it is unknown here, the cover names which one. The
coordinator adds the rest: the id (Aggregates), the correlation, the cause, and how many reactions led to this message.
angzarr counts them, so that an endless ring can be seen, but never stops one. A command may state the sequence that its
handler expects, and should when the handler knows it.

**A wrong message is a permanent failure.** A handler declares the types it sends. A type not declared, a missing root, or a fact that
states a sequence is found before any of the answer is sent. A message that its target cannot read or does not know is the
handler's error too, not a refusal; what other targets took before it stands. A policy may send
to any stream, the one whose event it answers included. angzarr does not look for messages that go round in circles; the author
sees to that.

**A fact that any aggregate may take**, such as the scheduler's alarm, is different: if its target does not take it, there
is an alert, no letter, and the event counts as handled `[proposed]`. One such target must not stop a handler that serves all.

**A refusal comes back.** Only the sender knows what to do instead. So the handler that sent the command is called once,
with the event, the command and the refusal, and its answer is sent like any other. The same call is made for a sequence
error, because angzarr never corrects the number, and for a command that its target cannot record because the subject of a
value was shredded (Sealing). If this call fails, the whole event is handled again later. The refusal may then be told
twice, or the command be accepted the second time and stand beside what was sent to undo it. The logic is not told that the
target stream has ended or was deleted; that leaves a letter (Bus). Nor is it told of a rejected fact, one that needs a new
value for a shredded subject (Sealing); its letter tells the operator.

**A process manager** joins the events of one flow from several aggregates, and records what it decides. Each event is given
to it as a fact, so it cannot refuse. The correlation id says which flow an event belongs to; other ways are `[open]`.
Events of different aggregates come in no fixed order. So an event that finds no flow is given with an empty memory, and
recording something begins the flow. The events of one flow are decided one at a time, since each decision builds on the
last. An event for a flow that has ended or was deleted is logged and passed over.

Its messages are taken before its own events are recorded, so nobody reads of a decision whose
messages were lost. The cost: after a crash or a letter the event is decided again, perhaps differently, since the flow may
have moved on. What was already sent stands.

**A reactor** changes the outside world, where angzarr cannot see whether something was done. So before each act its own
logic is asked: *is this already done?* It answers "not yet", and is told to act; or "already done", perhaps with messages
and a new entry. Without an answer nothing is done, and that is an ordinary failure. A reactor whose act does no harm twice
may declare itself idempotent, and is not asked. A slow act can be done twice too, if the platform gives up the call meanwhile.
So the act is handed a key, the same for every try of one event, by which the outside can recognise it.

**A reactor does one act for each event.** Two acts are two reactors, each with a key, tries and letters of its own, so that
one can fail without the other. If the second must follow the first, it follows an event that the first one's message led to.

**An act that takes long is only started.** While a reactor acts, its stream waits, and at the platform's deadline the call is
given up though the outside may still be working. So the reactor starts the work, says so in a message, and answers. When the
work ends, its result comes in as a fact, sent by whatever part of the application the outside reports to. An alarm
(Scheduler) covers the case that nothing ever comes.

**"Already done" must bring all that is still owed:** the entry, and every message of the act that may not have arrived. One
that had arrived does no harm. After a crash between the act and its messages, only this answer still brings them.

## The entry
A projector or a reactor may have one entry for each stream. angzarr hands it over with each event and keeps the new one,
apart for each handler. **A reactor's entry is always durable.** Only its author knows whether it may forget: one that must
remember declares an entry, and one that need not declares none. A projector's entry can be made again from its stream, so
there the platform chooses, and the logic is the same:

| | In memory | Durable, in the store |
|---|---|---|
| May be lost | at any time: at a restart, or for want of room `[proposed]`; it is loaded again when needed | no |
| Suits | early work, short streams, low traffic | long streams, many lookups |

**The position is not part of the entry.** It is always saved in the store, also for a projector whose entries are only in
memory, and for a reactor that has none. So a reactor always knows which sequences it has finished, and no restart, replay or
catch-up makes it act on them again. Only an event whose handling a crash cut off comes back, and then *is this already
done?* is asked first. A reactor without an entry has to ask the outside, or be idempotent.

**Loading.** A projector's missing entry is made by giving it the stream again from where it began. Its position does not go back. If it fails on the way, nothing of the load is kept `[proposed]`. The
lookup that asked for it gets the error, with an alert. An event that needed it has failed, like any other: its letter's
cause names the event on which the load failed `[proposed]`. The next event or
lookup begins the load again.

**After a new release** the upcaster brings an old entry into its current form. A projector's entry that still does not fit
is loaded again; a reactor's is a permanent failure.

## Reading a projector
**Looking up.** One service, the same for every application, answers a lookup by projector and cover with the entry and the
sequence it reaches. It may be behind. Only if no entry is kept is the stream loaded first, and the reader sees no
difference. "Does not exist" is said only after the event store was asked. It can also be "cannot be loaded", with the
reason, "deleted", or "older than this projector's start time".

**Own storage** (a database, files) is for a model that lists, searches or joins streams, which an entry never does. Such a
projector answers its own readers and has no entry. A caller who waits for it is told only that it is done `[proposed]`. The
position is saved after its answer, so an event can come twice, but never go missing. The projector saves each event's
sequence with its rows, and so an event given twice changes nothing.

**Publishing** is output one way: a projector answers with messages for the outside, and its coordinator hands them to the
publisher that the platform supplies. A projector keeps a model or publishes, not both, so that loading a model never sends out
old news. A crash can publish an event twice, under the same id. Whether sensitive values leave in the clear is `[open]`.

**A caller may wait** for handlers of any kind (Bus). A process manager's answer is what it decided, though its flow may not
have recorded it yet.

## A new name, and the alias
A corrected projector gets a new name and is backfilled beside the old one, so readers have the old model until the new one
is whole. They use an **alias**: one saved record that says which projector a name stands for, in lookups and in calls that
wait. A person is told on how many streams the new projector is still behind, and moves the alias with one management call.
All readers move together, while everything runs. Both projectors run in one process, for now `[proposed]`. The application
itself moves the readers of a projector's own storage.

A handler of any kind that sends, acts or publishes gets a start time (Bus) when its name is new to an application with
history. Otherwise it would act on every old event.

## Deletes, ends and shreds
**Told of a delete.** A handler has copies of its own to erase. So a delete is given to every handler of the stream, as its
last event, in place of the events it had not reached. What angzarr kept for the handler goes with the stream, in the same
write (Store). If it is kept in another store, it goes when the handler is told. Until then an older event may still be
given, a saved delete sent, and a lookup answered; afterwards nothing. An answer that is still being made is dropped, but
for messages already taken.

**Sending a delete** is declared like any message. It may be of the stream that the handler answers, a policy's too. It goes
last: it is saved together with the position, and sent when every other message of the answer has been dealt with, after a
crash too `[proposed]`. It states no sequence, and the logic is not told what became of it. *No such stream* and *deleted
before* count as done. A build that cannot delete does not send it, and logs that; if only the target's build cannot, that
leaves a letter `[proposed]`, which an operator may delete, and the unsent delete with it (Management).

**Told of an end.** An end comes after all other events but a later shred, so the handler knows that nothing more will come.
Nothing is cleared.

**Given a shred.** Destroying the key does not reach copies that a handler made in the clear. So the shred event, which
names the subject by its id, is given in its turn to every handler of a stream that held such a value (Sealing). The handler
erases its copies, those in its entry included. In what angzarr keeps for it, only that subject's values change: they read
as erased. If the events it follows hold sensitive fields and its author wrote nothing for a shred, it fails with
"unimplemented", which is a permanent failure.

**A process manager** is told of all three in every flow that holds an event because of that stream. Those flows keep what
they recorded. If telling one flow fails, the others are still told, and one letter is left for the event. A replay tells
all of them again; a flow that already recorded its answer ignores it. A caller who
waits gets a result or an error for each flow.

**Who has heard.** A call that ends or deletes a stream may name handlers to wait for; each answers, or its error is given.
A call that shreds waits for none (Sealing). A handler that was suspended hears when it is resumed; one that was away, when it
connects again, if the saved list or a broker holds the stream for it, or else when an operator has it catch up.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| angzarr keeps the entry and answers lookups | Each application does | Moving from memory to the store changes no logic. The cost: a field and a service |
| angzarr alone keeps every position | A projector may keep its own | One way to be told and to catch up. The position is saved after the answer, so an event may come twice but is never lost |
| A person moves the alias, live | A setting of the platform | No restart. The cost: a saved record and a call |
| Any event may begin a flow | Declared types only, others passed over | Events come in no fixed order; one passed over is lost |
| A process manager's caller is told what it decided, recorded or not | Only what it recorded | That would wait for another stream's target. The cost: if a target is away, the event is decided again later, perhaps differently |
| A reactor does one act for each event | Several, each with a key of its own | Two reactors already keep two acts apart. The cost: one more reactor |
| A handler's delete goes last, a policy's of its own stream too `[proposed]` | Send it with the other messages | The delete would take the rest of the answer with it. The cost: it is the one message that is saved before it is sent |
| A shred reaches a process manager in the flows that the stream touched `[proposed]` | By its correlation, as any event | It would begin a flow of the request, and the flows concerned would not hear |
| A reactor's entry is always durable | The platform chooses, as for a projector | It cannot be made again without acting on old events, and only the author knows whether losing it does harm |

## Relies on
- **Bus**: *What the handler is given*, for the start time; order, failures, waiting callers and a handler asked again: BUS-STUCK-001, -002, BUS-CALL-001, -002.
- **Aggregates**: *Repeats and conflicts*, for a message's id; *Ended and deleted streams*, AGG-DELETE-001.
- **Store**: *Writing*, for the position and the entry; *Deleting a stream*, STORE-DELETE-001.
- **Management**: *Acting*, for backfill, suspend and the alias.
- **Code generation**: *What is made from it*, for the calls each kind must answer.
- **Sealing**: *The shred*, SEAL-SHRED-002.
