---
parent: high-level-design
prefix: HANDLER
---
# Handlers

## Purpose
A handler responds to events. This part covers the four kinds: what each is asked, answers and remembers.

It does **not** decide which events a handler is given, their order, or what follows a failure (the bus), whether a command
is accepted (Aggregates), or what a person may do (Management). The words stand in the [high-level
design](../../high-level-design.md). The rules are in the feature files, as `@HANDLER-...`.

## More words
| Word | Meaning here |
|---|---|
| **Place** | The last event of a stream that a handler has finished. angzarr alone keeps it, always saved. |
| **Entry** | The one thing that angzarr keeps for a projector or a reactor about one stream. |
| **Flow** | One run of a process manager: a stream of its own, holding what it decided. |

## What each kind is asked, and answers
| | Follows | Given with each event | Answers | Remembers |
|---|---|---|---|---|
| **Policy** | one aggregate | nothing more | messages | nothing |
| **Reactor** | one aggregate | its last entry | messages, and its new entry | its entry |
| **Projector** | one aggregate or more | its last entry | its new entry, which is also its result; or what to publish | its entry, its own storage, or nothing |
| **Process manager** | several | the state of its flow | messages, and events of its own | its events |

**One aggregate, or several.** Only a process manager reacts to several; a policy or reactor naming two is refused. A
projector may, since it decides nothing; no order is promised between them. All but a projector send to any aggregate. Any
may run elsewhere.

**Sending.** The business logic answers with messages, each with a payload and a root. The aggregate follows from the
message's type, or from the cover where the type is unknown here. The coordinator adds the rest: correlation, id, cause, and
how deep the chain of reactions is; a long chain is measured, never stopped. A command may state the sequence its handler
expects, and should when the handler knows it; its type then says what happens if it is outdated. A handler declares the
types it sends. One not declared, one without a root, or a fact that states a sequence is its bug, found before any of the
answer is sent. A message that its target cannot read or does not know is its bug too, not a refusal; what other targets
took before it stands. Only a policy may not send to the stream whose event it answers, but for a fact that answers a
refusal.

**The id of a message** is made of the event, the handler's name, the target stream, the message's type, and its place among
the answer's messages of that type to that stream. So an answer given twice is recognised, message by message, though others
were added, left out or moved. The cost: if the same type goes to the same target with other content, the first stands and
the later one is dropped.

**A refusal coming back.** The handler that sent the command is called once, with the event, the command and the refusal.
The same call is made for a sequence error: angzarr never corrects the number. The handler's answer is sent like any other,
and a reactor may answer with a new entry too. A target that failed is no refusal; the bus deals with it. If this call
fails, the letter is the event's, and the whole step runs again when the event comes back; a refusal may be told twice. The
command may even be accepted the second time, and then it stands beside what the handler sent to undo it; a message outbox
prevents that. With a message outbox, only later messages to that target wait. A rejected fact is not told to the logic: its
letter tells the operator.

**A process manager** gathers one flow's events from several aggregates, and records what it decides. It is given each event
as a fact and cannot refuse. A flow's events are decided one at a time. Its messages are taken before its own events are
recorded, so nobody reads of a decision whose messages were lost. The cost: after a crash, or a letter, the event is decided
again; the flow may have moved on with events of other streams, so the answer may differ, and what was already sent stands.
The correlation id says which flow an event belongs to; any other way is still open. Events of different aggregates come in
no fixed order, so one that finds no flow is given with an empty memory: recording something begins the flow. A flow that
has ended or was wiped takes no more: an event for it is logged and passed over.

**A reactor** changes the outside world, where angzarr cannot see whether something was done. So before it acts its own logic
is asked: *is this already done?* It answers "not yet", and is told to act; or "already done", perhaps with messages and a
new entry, since the outside may have changed since it last looked. No answer: nothing is done, and that is an ordinary
failure. There is no "I cannot tell": the author chooses. A reactor whose action does no harm twice may declare itself
idempotent, and is not asked. One must do either.

**"Already done" must bring all that is still owed:** every message that the act owes and that may not have arrived, and the
entry. One that had arrived does no harm. If a crash came between the act and its messages, or one of them left a letter,
the event comes back whole, this question first, and this answer is the only thing that still brings them. Charge a card,
crash, answer "already done" with nothing, and the order never learns that it was paid. A message outbox does not help, as
it saves the messages only after the act.

**An act that is only slow** can be done twice without any crash, when the reactor runs in another process: the host gives
up a call that takes too long, and the reactor is asked again before the first act shows outside. The author closes this:
the act gets a shorter time limit than the host's, and passes outside the key that angzarr hands over, the same for every
try of one event.

## The entry
A projector or a reactor may have one entry for each stream. angzarr hands it over with each event and keeps the new one,
apart for each handler. An answer made on an entry replaced meanwhile is not kept: the handler is asked again. This happens
only with a message outbox, whose messages are then not sent. The host chooses where each handler's live, the logic being
the same; the documentation warns about transient ones.

| | Transient, in memory | Durable, in the store |
|---|---|---|
| Lost at any time: at a restart, or dropped for want of room `[proposed]` | a projector's is loaded again when needed; a reactor goes on from its place without | it is still there |
| Suits | early work, short streams, low traffic; reactors only if idempotent and able to forget | whatever must remember |

**Loading.** A projector's missing entry is made by giving it the stream again from where it began, in the stream's ordinary
turn. Its place stays until the load passes it; what follows is new. An event that an operator had it skip is passed over
again, since the store remembers it. A failure on the way is like any other: a letter for that event, though the place is
beyond it. Nothing of the load is kept, no later event is given, and the stream's next event, a lookup or a replay begins
the load again. The letter is dealt with once a load has passed its event `[proposed]`. **After a new release** the upcaster
brings an old entry into its current form. A projector's that does not fit is loaded again. A reactor's that cannot be read
is a bug.

## Reading a projector
**Looking up.** One service, the same for every application, answers a lookup by projector and cover with the entry and the
sequence it reaches. It may be behind. Only if no entry is kept is the stream loaded first, and the reader sees no
difference. "Does not exist" is said only after the event store was asked; "cannot be loaded", if it is suspended or fails
for instance; and one that was wiped, or whose events are all older than the projector's start time, is said to be so.

**Own storage** (a database, files) is for a model that lists, searches or joins streams, of one aggregate or several; an
entry never does. Such a projector answers its own readers, and has no entry. It saves each event's sequence with its rows,
so an event given twice changes nothing. The place is saved after the answer: an event can come twice, never go missing.

**A caller may wait** for handlers of any kind; the rules are the bus's (BUS-CALL-001 and -002), and C-1534 shows what each kind
answers. A process manager's answer is what it decided, though its flow may not have recorded it yet `[proposed]`.

**Publishing** is output one way: a projector answers with messages for the outside, and its coordinator hands them to the
host's publisher; whoever needs to hear back is a reactor. A projector keeps a model or publishes, not both, so no old news
goes out when a memory is lost. A crash can publish an event twice, under the same id. A corrected publisher gets a new name
with a start time, and the old one is taken away.

## A new name, and the alias
A corrected projector gets a new name and is backfilled beside the old one. The readers use an alias: one saved record that
says which projector a name stands for. It counts for lookups and for calls that wait. A person moves it with one management
call, while everything runs. The person first learns on how many streams the new projector is behind. All readers move
together, from the old model to the new. Aliases are for projectors only: a sending handler under a new name would send
everything again under new ids. The application itself moves the readers of a projector's own storage.

## Wipes, ends and shreds
**Told of a wipe.** A wipe is the last event of its stream. Every handler of the stream is given it in place of the events
it had not reached. What angzarr kept for it beside the stream is already gone: the entry, the unsent messages and the
letters, those for other streams too, and for a suspended handler too. An answer still being made is dropped, but for
messages already taken. What it answers to the wipe itself is sent as usual. **Sending one** is declared; without purge it
is only logged. A handler, a policy too, may wipe the stream it answers. The wipe goes last: it is saved as an unsent
message in the write that saves the place and a process manager's own events, and is sent when everything else of the answer
is taken `[proposed]`.

**A handler whose records are in another store** cannot see the wipe from there: they go when it is told. Until then a
message it had saved may still be sent, and a lookup may still answer from its entry. The purge is complete only when each
has answered; it knows whom to ask, and whoever asks for it names nobody.

**Told of an end.** An end is an event too, given after all others but a later shred. Nothing is cleared. A process manager
is told in every flow that holds an event because of that stream. angzarr finds them in its store. One flow that fails does
not keep the others from being told: the letter comes when all have been. When it is given again, those who recorded
something for it are recognised; a skip takes the whole event, so those that failed never hear of it. A caller who named the
process manager gets a result or an error for each flow. The same holds for a wipe, and what a flow recorded stays. For a
flow that has itself ended or was wiped, it is only logged.

**Given a shred.** Every stream that held a sensitive value of the shredded subject records a sensitive-data purge event,
which names the subject by its id. It reaches every kind of handler as any event does, and a process manager as an end does.
Each handler erases its own copies; a policy or a process manager may carry it on with an ordinary message. What angzarr
keeps for a handler loses only its encrypted values, which then read as erased. What an author kept there in the clear, the
handler must take out.

**Who has heard.** An end may be asked for with a call that waits, and that names handlers of any kind: each answers, or its
error is given. For a wipe or a shred, the purge finds out. One not named that was away hears when it is resumed, or a
person has it catch up.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| angzarr keeps the entry and answers lookups | Each application does | Transient to durable is a real swap. The cost: a field and a service |
| angzarr alone keeps every place | A projector may keep its own | One way to be told, skip and catch up `[inferred]` |
| A person moves the alias, live | A setting of the host | No restart. The cost: a saved record and a call |
| A projector keeps a model or publishes | Both, publishing held back while it loads | A load can never send out old news |
| A policy or a reactor follows one aggregate | Several | Each aggregate is a domain; reacting across them is a process manager's work |
| A policy may not send to the stream it answers | It may | That is a decision of the stream's own aggregate, and invites loops `[inferred]` |
| A message is known by its target, type and place among those | Its place in the whole answer; or a name that the author gives | A corrected handler would repeat or lose messages; a name is one more thing to write, and a careless one does the same damage |
| Any event may begin a flow | Declared types only, others passed over | Events come in no fixed order; one passed over is lost |
| A caller may wait for all four kinds | For projectors only | It learns who has heard of an end; the purge waits the same way |
| A handler's wipe is sent last, and may be of the stream it answers `[proposed]` | Send it with the other messages; forbid it to a policy | The wipe would take the rest of the answer with it. The cost: one message is saved even without a message outbox |
| A caller who waits for a process manager is told what it decided, recorded or not `[proposed]` | Only what it recorded | That would wait for another stream's target. The cost: if a target is away, the event is decided again later, perhaps differently |
| A shred finds a process manager's flows by the lookup that wipes and ends use `[proposed]` | Give it by its correlation, as any event | It would begin a flow of the request, and the flows concerned would not hear |
| A transient reactor goes on empty once its entry is lost | Load its entry from the stream, as for a projector | It would run again on old events. The cost: one that must remember has to be durable |
| A load that fails keeps nothing, and begins again `[proposed]` | Keep the half-made entry | One case less. The cost: a long stream is read again at each event or lookup until it is mended |

## Relies on
- One event in each call, in order; failures and waiting (Bus). Sequences, repeats found by id, and an old event brought into
  one new one, never several (Aggregates).
- The place and a durable entry land in one write; a wipe takes both, and unsent messages with them. The events that a handler
  was made to skip are remembered (Store, Management).
- Backfill, suspend, a replay that is always in order, and a skip that is final (Management).
- Generated code that asks for every call a kind needs (Code generation).
- Recording a shred, finding its streams, destroying the key, and encrypting what is kept (Sealing).
