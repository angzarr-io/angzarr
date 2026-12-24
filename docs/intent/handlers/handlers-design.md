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
may run elsewhere. The parts of a split old event come in one call, in order, and count as one event.

**Sending.** The business logic answers with messages, each with a payload and a root. The aggregate follows from the
message's type, or from the cover where the type is unknown here. The coordinator adds the rest: edition, correlation, id,
cause, and how deep the chain of reactions is; a long chain is measured, never stopped. A command may state the sequence its
handler expects, and should when the handler knows it; its type then says what happens if it is outdated. A handler declares
the types it sends. One not declared, one without a root, or a fact that states a sequence is its bug, found before any of
the answer is sent. A message that its target cannot read or does not know is its bug too, not a refusal; what other targets
took before it stands. Only a policy may not send to the stream whose event it answers, but for a fact that answers a
refusal.

**A refusal coming back.** The handler that sent the command is called once, with the event, the command and the refusal. The
same call is made for a sequence error: angzarr never corrects the number. The handler's answer is sent like any other, and a
reactor may answer with a new entry too. A target that failed is no refusal; the bus deals with it. If this call fails, the
event waits, and a replay runs the whole step again; a refusal may be told twice. With an outbox, only later messages to that
target wait.

**A process manager** gathers one flow's events from several aggregates, and records what it decides. It is given each event
as a fact and cannot refuse. A flow's events are decided one at a time. Its messages are taken before its own events are
recorded, so nobody reads of a decision whose messages were lost. The cost: after a crash, or while a target is away, it may
decide differently, and the first message stands. The correlation id says which flow an event belongs to; any other way is
still open. Events of different aggregates come in no fixed order, so one that finds no flow is given with an empty memory:
recording something begins the flow. In a fork it is given what the flow has there, if anything: the flow need not be forked
first. Asked for later, that fork is refused, as something is there already. `[proposed]`

**A reactor** changes the outside world, where angzarr cannot see whether something was done. So before it acts its own logic
is asked: *is this already done?* It answers "not yet", and is told to act; or "already done", perhaps with messages and a
new entry, since the outside may have changed since it last looked. No answer: nothing is done, and that is an ordinary
failure. There is no "I cannot tell": the author chooses. A reactor whose action does no harm twice may declare itself
idempotent, and is not asked. One must do either.

## The entry
A projector or a reactor may have one entry for each stream. angzarr hands it over with each event and keeps the new one,
apart for each handler and edition. An answer made on an entry replaced meanwhile is not kept: the handler is asked again.
The host chooses where each handler's live, the logic being the same; the documentation warns about transient ones.

| | Transient, in memory | Durable, in the store |
|---|---|---|
| After a restart, or dropped for want of room | a projector's is loaded again when needed; a reactor goes on from its place without | it is still there |
| Suits | early work, short streams, low traffic; reactors only if idempotent and able to forget | whatever must remember |

**Loading.** A projector's missing entry is made by giving it the stream again from where it began, in the stream's ordinary
turn. Its place stays until the load passes it; what follows is new. An event that a person had it skip is passed over again,
and the load stops at one that is stuck. **After a new release** the upcaster brings an old entry into its current form. A
projector's that does not fit is loaded again. A reactor's that cannot be read is a bug.

## Reading a projector
**Looking up.** One service, the same for every application, answers a lookup by projector and cover with the entry and the
sequence it reaches. It may be behind. Only if no entry is kept is the stream loaded first, and the reader sees no
difference. "Does not exist" is said only after the event store was asked; "cannot be loaded", if suspended for instance.

**Own storage** (a database, files) is for a model that lists, searches or joins streams, of one aggregate or several; an
entry never does. Such a projector answers its own readers, and has no entry. It saves each event's sequence with its rows,
so an event given twice changes nothing. The place is saved after the answer: an event can come twice, never go missing.

**A caller may wait** for handlers of any kind; the rules are the bus's (BUS-CALL-001 and -002), and C-1534 shows what each
kind answers.

**Publishing** is output one way: a projector answers with messages for the outside, and its coordinator hands them to the
host's publisher; whoever needs to hear back is a reactor. A projector keeps a model or publishes, not both, so no old news
goes out when a memory is lost. A crash can publish an event twice, under the same id. What is published from a fork names
the edition in its id and its source, so nobody takes it for the main history's. A corrected publisher gets a new name with a
start time, and the old one is taken away.

## A new name, and the alias
A corrected projector gets a new name and is backfilled beside the old one. The readers use an alias: one saved record that
says which projector a name stands for. It counts for lookups and for calls that wait. A person moves it with one management
call, while everything runs. The person first learns on how many streams the new projector is behind. All readers move
together, from the old model to the new. Aliases are for projectors only: a sending handler under a new name would send
everything again under new ids. The application itself moves the readers of a projector's own storage.

## Forks
Every kind is given what the fork itself recorded, not its parent's events again; the cover names the edition. **The author
must look at it**: a reactor could act on an imaginary order. Messages and what is kept stay in that fork. A projector's
entry is first loaded from the parent's.

## Wipes, ends and shreds
**Told of a wipe.** A wipe is the last event of its stream. Every handler of the stream is given it in place of the events it
had not reached, and so for each fork that goes with it. A fork may be wiped alone: then nobody hears of the other streams.
The entry, the unsent messages and the letters are already gone, those for other streams too, and for a suspended handler too; an
answer still being made is dropped. What it answers to the wipe itself is sent as usual. **Sending one** is declared; without
purge it is only logged.

**Told of an end.** An end is an event too, given after all others but a later shred. Nothing is cleared. A process manager
is told in every flow that recorded an event because of that stream; angzarr finds them in its store. The same holds for a
wipe, and what a flow recorded stays. For a flow that has itself ended, it is only logged.

**Given a shred.** Every stream that held a sensitive value of the shredded subject records a sensitive-data purge event,
which names the subject by its id. It reaches every kind of handler as any event does, and a process manager as an end does.
Each handler erases its own copies; a policy or a process manager may carry it on with an ordinary message. What angzarr
keeps for a handler loses only its encrypted values, which then read as erased. What an author kept there in the clear, the
handler must take out.

**Who has heard.** A wipe, an end or a shred may be asked for with a call that waits, and that names handlers of any kind:
each answers, or its error is given. One not named that was away hears when it is resumed, or a person has it catch up.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| angzarr keeps the entry and answers lookups | Each application does | Transient to durable is a real swap. The cost: a field and a service |
| angzarr alone keeps every place | A projector may keep its own | One way to be told, skip and catch up `[inferred]` |
| A person moves the alias, live | A setting of the host | No restart. The cost: a saved record and a call |
| A projector keeps a model or publishes | Both, publishing held back while it loads | A load can never send out old news |
| A policy or a reactor follows one aggregate | Several | Each aggregate is a domain; reacting across them is a process manager's work |
| A policy may not send to the stream it answers | It may | That is a decision of the stream's own aggregate, and invites loops `[inferred]` |
| Any event may begin a flow | Declared types only, others passed over | Events come in no fixed order; one passed over is lost |
| In a fork a flow has only what the fork holds | The event waits until a person forks the flow | Nothing hangs. The cost: what the flow knows on the main history is not seen |
| All parts of a split event come in one call | One by one | Places count whole events; a failure repeats them all |
| A caller may wait for all four kinds | For projectors only | It learns who has heard of a wipe or a shred |
| A transient reactor starts empty after a restart | Load its entry from the stream, as for a projector | It would run again on old events. The cost: one that must remember has to be durable |
| The author looks at the edition | angzarr holds back effects in a fork | angzarr cannot see an outside effect |

## Relies on
- One event in each call, in order; failures and waiting (Bus). Sequences, and repeats found by id (Aggregates).
- The place and a durable entry land in one write; a wipe takes both, and unsent messages with them (Store, Management).
- Backfill, skip and suspend (Management). Generated code asks for every call a kind needs (Code generation).
- Recording a shred, finding its streams, destroying the key, and encrypting what is kept (Sealing).
