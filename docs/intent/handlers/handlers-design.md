---
parent: high-level-design
prefix: HANDLER
---
# Handlers

## Purpose
A handler responds to events. This part covers the three kinds: what each is asked, answers and remembers.

It does **not** decide which events a handler is given, their order, or what follows a failure (Bus), whether a command is
accepted (Aggregates), or what a person may do (Management). The words stand in the [high-level
design](../../high-level-design.md). The rules are in the feature files, as `@HANDLER-...`. What `[proposed]`, `[open]`, `[inferred]`
and *(planned)* mean stands there too.

## More words
| Word | Meaning here |
|---|---|
| **Position** | How far a handler has got in a stream. angzarr alone keeps it, and always saves it. |
| **Integration aggregate** | An ordinary aggregate whose purpose is to join several others. Elsewhere often a [process manager](../../prior-art.md#process-manager), or a [saga](../../prior-art.md#saga). |

## What each kind is asked, and answers
| | Follows | Answers | Remembers |
|---|---|---|---|
| **[Policy](../../prior-art.md#policy)** | one aggregate | messages | nothing |
| **Reactor** | one aggregate | messages | nothing |
| **[Projector](../../prior-art.md#materialized-view)** | one aggregate or more | that it is done; or what to publish *(planned)* | its read model, which it keeps itself; or nothing |

**One aggregate, or several.** Each aggregate is a domain. What joins several is an integration aggregate (below), so a policy
or a reactor that follows two is refused. A projector may follow several, since it decides nothing. No order is promised
between them.

**Sending.** The business logic answers with messages, each with a payload and a root. They have no order among them, but that
a delete goes last; what depends on something having happened follows the event that records it. Any aggregate may be the target. It
follows from the message's type; if several aggregates take the type, or it is unknown here, the cover names which one. The
coordinator adds the rest of the [envelope](../../prior-art.md#envelope): the id (Aggregates), the [correlation](../../prior-art.md#correlation-identifier), the cause, and how many reactions led to this message.
angzarr counts them, and stops a chain that goes on past a limit (Bus, *When it fails*). A handler states no expected
sequence: sequences are for control, not data (Aggregates). The target decides on its present state.

**A wrong message is a permanent failure.** A handler declares the types it sends. A type not declared or a missing
root is found before any of the answer is sent. A message that its target cannot read or does not know is the
handler's error too, not a refusal; what other targets took stands. A policy may send
to any stream, the one whose event it answers included. While an application runs, angzarr does not look for messages that go
round in circles, it only counts; `angzarr lint app` warns of circles (Code generation, *When a declaration is wrong*).

**A fact that any aggregate may take**, such as the scheduler's alarm, is different: if its target does not take it, there
is an alert, no dead letter, and the event counts as handled. One such target must not stop a handler that serves all.

The description of a handler names those facts among the messages that it sends, so its coordinator can tell such a fact from a message
with a wrong target. The generator sees which they are; the author states nothing.

**A refusal comes back, and is compensated.** The handler that sent the command is called once, with the whole event, the command and
the refusal; a reactor's verdict is asked for with the same. If the stream of the event was deleted meanwhile, the handler gets the command, the refusal
and that the event was deleted, nothing that it held: its coordinator looks for that before it tells him. A delete in the same moment, or
one that another process has not heard of, can slip through. Its answer is a **[compensation](../../prior-art.md#compensating-transaction)**: one fact or none, for the stream whose event led to the command. The author names
no target. A policy [translates](../../prior-art.md#message-translator) here too; its aggregate decides what follows. Who else must know hears it from that aggregate's
event, by another policy. One message only, or a crash could fall between two; and a fact, since a command could be refused in turn,
without end. The same call is made for a command that its target cannot record because the subject of a value was shredded (Sealing).
If this call fails, the whole event is handled again later.

**That stream is the [saga log](../../prior-art.md#saga-log).** A target records nothing when it refuses, so a command sent again after a crash might be
accepted, after its refusal was compensated. So before a coordinator sends a command again, it looks in the stream of the event for the
compensation of that command, by its id. If it is there, the command is not sent, and the handler is not asked. If it is not
there, nobody has acted on a refusal, and the command may be decided afresh. In a program that is alone on its store, an event that came with its message looks
nothing up. Where other copies use the store, one of them may be at the event too; and for a handler fed by a broker that stream is at another coordinator. So there it looks only where a
compensation may be: when this handler has noted that it compensates the event, or when the event was read where its stream is. The note is
[intent and reconciliation](../../prior-art.md#write-ahead-intent): it is written in the handler's own store before the compensation is sent, only if the handler still stands at the event,
and saving the position clears it. Note and position are read together, just before each try of a command: if the handler no longer stands at the event, another copy has handled it, and
this one drops the rest of its work. An event that the other coordinator cannot give may be the compensation, so that look fails, and the command is not sent *(proposed)*. If the look finds that the stream was deleted since the event, wherever that stream is, the compensation may have gone with it, so no command
of the event is sent any more, one that was never tried included; the event counts as handled, and the handler is told of the delete next *(proposed)*. So an event that comes for the first time costs its aggregate no call, and its commands go out also while that aggregate is away *(proposed)*.

What stays, each time with a target that accepts what it refused before, so that the command and its compensation both stand:
- **Two copies at one event.** One has looked, and its command is on its way while the other's is refused, noted and compensated: for as long as one try may take, 30 seconds unless the host
  says otherwise. Or the other way round: one is refused, the other's command is then accepted, and the first notes that it compensates before the second is done with the event: for as long as the handler
  takes to answer the refusal. A command that goes out so late may also be accepted after those of later events of the stream.
- **A compensation that lands late.** The answer to it did not come, the event is handled again, and the look finds nothing yet. The command is sent; then the compensation is recorded. One copy is enough for that.
- **The note is lost**: the handler's store was restored from an older copy, or moved by an export and import, while a compensation was out; or a release that keeps no such note compensated just before the
  upgrade. The event then comes with its message once more.
- **A handler that compensated with nothing**, or whose aggregate recorded nothing for the fact.
- **A copy of a command that was delayed on its way** is decided when it arrives.

If the event's stream is over by the time of the compensation, that records
nothing: an end leaves a dead letter as any message to a stream that is over does (Bus), a delete an alert alone, for the event is gone.

The logic is not told that the
target stream has ended or was deleted: the event leaves a dead letter, and the handler goes on (Bus). Nor is it told of a
rejected fact, one that needs a new value for a shredded subject; the event that led to it goes on the DLQ (Sealing).

**A reactor** changes the outside world, where angzarr cannot see whether something was done. So before each act its own
logic is asked for a **verdict**: is this already done ([intent and reconciliation](../../prior-art.md#write-ahead-intent))? It answers *deliver*, and is told to act; or *skip*, already done,
perhaps with messages. The author writes one verdict for each event that the reactor follows, and one for a refusal.
If asking fails, nothing is done, and that is an ordinary failure. A reactor whose act does no harm twice
may declare itself idempotent, and is not asked. A slow act can be done twice too, if the platform gives up the call meanwhile. So the act is handed an [idempotency key](../../prior-art.md#idempotency-key), the same for every try of one event, by which the outside can recognise it.

**Of several copies of a reactor, one acts.** Two copies can come to one event at the same time (Bus). Both would hear
that nothing was done yet, and both would act. So a copy first records its **start** beside the reactor's position in that stream: the
event's sequence and the time. The write holds only if the position still stands before the event and no other start is open. This is the intent of
[intent and reconciliation](../../prior-art.md#write-ahead-intent), and the verdict the reconciliation. Only then is the verdict asked for, and
after it the act done. The position's own write closes the start.
- **A copy that finds a start open** asks for no verdict and does nothing. It has the broker bring the event again, or, without one, leaves the stream for a pause. That is no try.
- **An act that answered with a failure** closes its own start, since that copy is done with it. The next try, by whichever copy comes to the event, asks for the verdict as always. Each copy counts only the crashes that it saw itself, so with several copies there may be more in all than are set `[proposed]`.
- **An act that gave no answer**, because its call was given up at the limit or broke off, keeps its start until that is too old, for this copy too. It may
  still be going on outside, and the next verdict should see how it ended. The cost: that long a wait for the stream, each time.
- **A copy that died** leaves its start open. Once it is older than the limits of the verdict and the act together and ten seconds more, 70 seconds unless the platform sets other limits, another copy replaces it, again
  only if nobody was faster, and asks for the verdict. A copy still at work, as on the messages after its act, renews its start each time that a third of it is gone.
  A copy that waits tries again when the start runs out, at the latest. The time is the shared database's, so the copies' clocks need not agree `[proposed]`. SQLite goes by the copy's own: one file is on one machine, which has one clock.

A reactor that is declared idempotent records no start, and neither does one in a program that is alone on its store, as on a SQLite file, where there is never a second copy. The cost: one
small write more before each act, and after a copy's death its event waits until the start is too old. That holds for a program on a shared database too that runs as one copy: it cannot know that. What stays: a copy that was held up in the middle of its act for longer than
that time and then goes on may still act beside its successor, and so may one whose act has no time limit, if the store is away for longer than what is left of its start, 46 seconds at least; the idempotency key is for that.

**The verdict on a delete or an end may be left out**, and is then *deliver*, since most reactors do nothing outside for one. The cost: an author
who does act outside on a delete, and forgets its verdict, may do that act twice after a crash.

**A reactor does one act for each event.** Two acts are two reactors, each with a key, tries and dead letters of its own, so that
one can fail without the other. If the second must follow the first, it follows an event that the first one's message led to.

**An act that takes long is only started.** While a reactor acts, its stream waits, and at the platform's deadline the call is
given up though the outside may still be working. So the reactor starts the work, says so in a message, and answers. When the
work ends, its result comes in as a fact, sent by whatever part of the application the outside reports to. An alarm
(Scheduler) covers the case that nothing ever comes.

**A skip must bring all that is still owed:** every message of the act that may not have arrived. One
that had arrived does no harm. After a crash between the act and its messages, only this answer still brings them.

**A reactor that has to remember something** reports it as a fact, so that it is recorded with the aggregate. Its position is
always saved, so no restart, replay or catch-up makes it act again on what it has finished. Only an event whose
handling a crash cut off comes back, and then its verdict is asked for first.

## Joining several aggregates
Work that waits for several aggregates, such as an order that ships once it is placed and paid, is an **integration
aggregate** ([orchestration](../../prior-art.md#process-manager)). Without one, each policy just sends on what its
aggregate recorded ([choreography](../../prior-art.md#choreography)). Nothing in angzarr treats it differently from any other aggregate.

1. **In.** A policy on each aggregate sends it a fact, or a command where it may say no.
2. **Decide.** It records events of its own. It takes one message at a time in each stream, so two that arrive together
   are decided one after the other. Messages from different aggregates come in no fixed order; any may be the first.
3. **Out.** A policy that follows it sends what comes next.

```mermaid
flowchart LR
  order[Order] -->|OrderPlaced| p1[Policy] -->|fact| f[Fulfilment]
  payment[Payment] -->|PaymentTaken| p2[Policy] -->|fact| f
  f -->|ReadyToShip| p3[Policy] -->|Ship| shipping[Shipping]
```

**It never sends, because the decision has to be saved first.** A policy asked again after a crash reads the same event and
sends the same message under the same id, unless a new release came in between (Bus). The stream's root should be one that
every policy that feeds it can work out from its own source stream, such as the order's own id. The correlation id serves too,
but a delete carries that of its own request, so it does not lead there. A refused command comes back to the policy that sent it, whose compensation tells the aggregate. So may a policy that
is told of a delete, an end or a shred. An alarm reaches the aggregate as a fact.

**Wrapped events** *(planned)*. Many a policy on the way in would only pass the event on. angzarr can supply that
policy. When an integration aggregate has a fact handler for another aggregate's event, its coordinator follows that
aggregate, wraps each such event as a fact, and gives it to its own aggregate.

- It is a policy like any other, through the same interface; only, the coordinator of the aggregate that is fed runs it.
  Order, tries, dead letters and the position are a policy's.
- Nothing is declared: it follows from the handler. The aggregate's generated page lists the foreign events it takes,
  since a change of such an event reaches this aggregate too.
- The fact's id comes from the event. The root is the event's correlation id.
- Only what the aggregate decides is recorded, with the event as its cause.
- A fact that led to no event is judged again, on a newer state, if a crash comes before the position is saved.

An author still writes a policy where an event needs translating, another root, or the right to be refused.

## Reading a projector
**The projector keeps its read model itself**, in tables or files, and answers its own readers. The
position is saved after its answer, so an event can come twice, but never go missing. The projector saves each event's
sequence with its rows, in one transaction, and writes only if the sequence saved for the stream is lower than the event's. So an event given twice changes nothing,
and neither does a slow copy that comes late *(planned)*. The sequence must outlive the rows: were it removed with them at a delete, a slow copy could write one again. A caller who waits for it is told only that it is done.

**Other programs are fed by a projector.** What they are told is a form of projection too: messages made for others, in types of their own
([integration events](https://learn.microsoft.com/en-us/dotnet/architecture/microservices/multi-container-microservice-net-applications/integration-event-based-microservice-communications)).
The raw events are internal ([Bus, *Transports*](../bus/bus-design.md#transports)). A projector may write such messages by its author's own code to where the others read: a table, a file or a queue.
Each then needs an id that is the same at every try: the event's stream and sequence name the event.

**Publishing** *(planned)* is output one way: a projector answers with messages for the outside, and its coordinator hands them to the
publisher that the platform supplies. **Today a projector that answers a message to publish fails on that event, permanently**: the event goes on the DLQ,
and its stream waits for that projector.

It is best that a projector keeps a model or publishes, not both: a model made anew then never sends out
old news. A crash can publish an event twice, under the same id. Whether sensitive values leave in the clear is `[open]`.

**One event at a time, or several.** A projector written on the generated functions works on one event at a time, whatever its store allows.
If its code hangs and blocks, all its streams wait until it ends, and each event that waits past the limit gets a dead letter. One written on the
component's service works on several streams at once, and there only the one stream waits.

**A caller may wait** for handlers of any kind (Bus).

## A new name
A corrected projector gets a new name and is backfilled beside the old one (a [blue-green](../../prior-art.md#blue-green) rebuild), so readers have the old model until the new one
is whole. The answer to the backfill tells how each stream ended; then the application points its readers to the new one.
Both projectors run in one process, for now.

A handler whose name is new is given the whole history, also if it sends or acts. The platform can give a policy or a reactor, never a projector,
a start time (Bus).

**Known limit.** The old events of a stream that are read at once go to the aggregate's upcaster in one call, which has 30 seconds unless the
platform sets another limit. A stream whose old events need longer cannot be read: its aggregate does not load it, and a handler in another
program is not brought up to date on it.

## Deletes, ends and shreds
**Told of a delete.** A handler has copies of its own to erase. So a delete is given to every handler of the stream, as its
last event, in place of the events it had not reached. Its dead letters about the stream go with the stream, in the same
write (Store). If they are kept in another store, they go when the handler's coordinator hears of the delete. Until then an older event
may still be given; afterwards nothing. An answer that is still being made is sent all the
same, since its event did happen, but not a delete in it; and a refusal of it is told as always. The cost: a message can take effect for a stream that is gone, until
the handler's answer to the delete undoes it.

**Sending a delete** is declared like any message. It may be of the stream that the handler answers, a policy's too. It is sent
last, once every other message of the answer has been answered and any refusal among them has been handled, the handler's own stream behind any other `[proposed]`, and has its id and correlation like any message. A delete that
states a sequence, or names handlers to wait for, is the handler's error. The logic is not told what became of it. *No such
stream* and *deleted before* count as done. Two costs, both only when an answer is sent again after a crash: a stream that did
not exist, and was created meanwhile, is deleted then; and a command of the same answer to the deleted stream leaves a dead letter for
nothing. In a build that cannot delete, a program with a handler that declares deletes does not start (HANDLER-DELETE-003): a delete that is only logged is easily
overlooked, and the stream would stay. If only the target's build cannot, the event goes on the DLQ, and its stream waits. While the target is away, the event waits, with no dead letter (Bus).

**Told of an end.** An end comes after all other events but a later shred, so the handler knows that nothing more will come.
Nothing is cleared.

**Given a shred** *(planned)*. Destroying the key ([crypto-shredding](../../prior-art.md#crypto-shredding)) does not reach copies that a handler made in the clear. So the shred event, which
names the subject by its id, is given in order to every handler of a stream that held such a value (Sealing). The handler
erases its copies. If the events it follows hold sensitive fields and its author wrote nothing for a shred, it fails with
"unimplemented", which is a permanent failure.

**Who has heard.** A call that ends or deletes a stream may name handlers to wait for; each answers, or its error is given.
A call that shreds waits for none (Sealing). The stream has no next event, so for the rest:
- one that a crash cut off, or whose logic was away, hears by itself, at the latest at the next start, or by another copy;
- one that was suspended hears at the first start after its resume, on a shared database by itself soon after it, or when an operator has it brought up to date;
- one that was not in the program, or is fed by another program with no broker between and was away, hears only when an operator has it brought up to date (Bus).

## Decisions
| Decision | Refused | Why |
|---|---|---|
| A refusal is compensated with one fact or none, to the event's own stream, which serves as the saga log | Several messages to anyone; a log of refusals beside the events; the target keeps its refusals; one write for both sides; [two-phase commit](../../prior-art.md#two-phase-commit) | The event already says what was compensated, in one program or several. A log beside it is a second record of the same. A target that keeps refusals does so for every caller. The two sides have a coordinator and maybe a store each, so no write covers both, and a commit in two phases blocks the target while the sender is away. The cost: news for a third aggregate takes one event and one policy more |
| A projector keeps its read model itself | angzarr keeps one record for each stream, and answers lookups | Readers want to list, search and join, which they cannot do with a stored message. The cost: each projector needs storage, and saves each event's sequence there |
| angzarr alone keeps every position | A projector may keep its own | One way to be told and to catch up. The position is saved after the answer, so an event may come twice but is never lost |
| What joins several aggregates is an aggregate | A kind of its own that hears events and sends messages (a [process manager](../../prior-art.md#process-manager), a [saga](../../prior-art.md#saga)) | Such a kind sends on a decision that is not saved yet; after a crash or a failure it may decide differently, and both messages stand. Here the decision is an event first. The cost: a policy more, and people look for the kind they know |
| Wrapped events are a policy, run by the coordinator of the aggregate that is fed *(planned)* | A way into the aggregate of their own | Order, tries, dead letters and position are a policy's already. The cost: a fact that led to no event may be judged twice |
| Of several copies of a reactor, only the one that recorded its start acts | Leave it to the idempotency key; bind each stream to a copy; ask for a verdict only where a start is found open | Not every outside system knows a key, and two payments are real harm. A stream bound to a copy waits for that copy, and has to be moved at every change. A verdict left out saves a question, but a store that was restored from an older copy knows nothing of the acts done since, and only the outside does |
| A reactor does one act for each event | Several, each with a key of its own | Two reactors already keep two acts apart. The cost: one more reactor |
| A handler's delete goes last, a policy's of its own stream too | Send it with the other messages | The delete would take the rest of the answer with it. The cost: while the target cannot be reached, or cannot delete, the handler waits on that stream |
| A program whose handler declares deletes does not start in a build that cannot delete | Leave a dead letter for each; hold the delete back and log it | It is found before any event, and nobody takes a stream for deleted that is not. The cost: such a program cannot run in an ordinary build at all, though all else in it would work |
| What a reactor has to remember is a fact | angzarr keeps a state for each reactor and stream | An aggregate records it already, in order, where all can read it. The cost: a message, and an event more |

## Relies on
- **Bus**: *What the handler is given*, for the start time; *The outbox*, for what a crash cut off; order, failures, waiting callers and a handler asked again: BUS-STUCK-001, -002, BUS-CALL-001, -002.
- **Aggregates**: *Repeats and conflicts*, for a message's id; *Ended and deleted streams*, AGG-DELETE-001.
- **Store**: *Writing*, for the position; *Deleting a stream*, STORE-DELETE-001.
- **Management**: *Acting*, for backfill and suspend *(planned)*.
- **Code generation**: *What is made from it*, for the calls each kind must answer.
- **Sealing**: *The shred*, SEAL-SHRED-002.
