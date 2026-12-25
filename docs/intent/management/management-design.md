---
parent: high-level-design
prefix: MANAGE
---
# Management

## Purpose
Management is what an operator sees of a running application and does to it. This part owns the asking and the answer.

It does **not** own what an act does (the part named beside it), who may ask (the platform), or the grouping of alerts (monitoring). angzarr never
replays, resumes, deletes or shreds by itself; letters that the platform lets go back on the bus by age are the bus's. The words stand in the
[high-level design](../../high-level-design.md) and in the designs of the bus and of sealing. What `[proposed]`, `[open]` and `[inferred]` mean stands
there too.

## More words
| Word | Meaning here |
|---|---|
| **Operator** | Whoever runs the system. |
| **Look**, **act** | A look is a question that changes nothing. An act changes something. |
| **Processed** | Said of a letter when a replay would have nothing left to do. For an event: its handler has passed it. For a message: it was taken, or was refused for good because the target stream is over `[proposed]`. |
| **Alert** | An error in the platform's log with the handler, the stream, the event and the code of the cause. It quotes nothing else, which could be sensitive `[inferred]`. |

## Looking
| Look | Answers |
|---|---|
| **Letters** | Every letter of a handler, or of an aggregate that rejected a client's fact: which event or message, and its target; how often it failed, and why the first and the latest time; whether it is processed. A message is shown whole, but for its sensitive values. The list comes in pages, for one handler or for all, and can leave out what is processed or be limited to one error code; other ways to choose may follow. |
| **How a handler stands** | How many of its letters are not processed, and how old the oldest is; what is suspended, by whom or by the bus, and since when; whether it is disconnected. |
| **What is behind** | For one handler or all, on one stream or all: which has events still to handle, and how many the stream holds past its position. It gives the handler's start time, and counts apart the streams that the handler never began `[proposed]`. |
| **What a delete would take** | For one stream: the handlers behind on it, the unsent deletes, and the letters. |
| **Is it shredded, is it deleted** | Yes or no, for subjects or streams (Sealing). |
| **A stream's events** | What any reader is given (Platform and transports). It ends at an event that cannot be read, so an operator sees neither that event nor the later ones. |

The first two cost the same however long the history is. *What is behind* compares every stream of an aggregate with the handler's positions, at a
moment when the store may bear it least. So it runs only when asked. It reads no event. So a stream whose last event is older than the handler's start
time is counted as never begun, though it holds nothing for this handler. Only this look finds a stream that is behind without a letter, as when a
broker dropped its events.

**Measures.** For each handler angzarr also reports, without being asked, how many letters are not processed, how old the oldest
is, and whether it is suspended. They go out through OpenTelemetry, on the meter that the platform hands in. So a missed alert
still shows. How far a handler is behind is not among them, since that compares every stream.

Every component's coordinator follows the stream of shreds. There it is looked at, replayed and backfilled like a handler.

Each component answers for its own records, and one that could not be asked is named. An operator who needs proof compares the list with his own,
since it holds only components that made themselves known.

## Acting
| Act | What the operator names | What the operator is told | Whose effect |
|---|---|---|---|
| **Replay** | a letter; or a handler, for all of its letters or those with one error code | handled; or failed again, and why | Bus |
| **Delete letters** | those selected; one call selects all that are processed | how many were deleted | this part |
| **Backfill** | a handler, and one stream or all | how each stream ended | Bus |
| **Suspend, resume** | a handler, and one stream or all of one aggregate | what may still run; that it goes on | Bus |
| **Forget a handler** | the handler's name | beforehand, what would go; then, that it is gone | this part |
| **Move an alias** | the alias and the projector | which projector it stands for now | Handlers |
| **End, or delete, a stream** | the stream; handlers to wait for, if any; for a delete, the sequence expected | the coordinator's answer, and the handlers' | Aggregates |
| **Shred** | a subject | that its key is destroyed, or that it had none `[proposed]`; or that the shred is recorded and not yet done | Sealing |

**Replay.** The letter's event goes back on the bus, which gives the handler that event alone. What came after it on that stream comes with the
stream's next event, or with a backfill. A letter about a message has that message sent again. A processed letter runs nothing. The operator
waits for the outcome, so nothing is left half done after a crash `[proposed]`.
A replay of all the letters of a handler leaves out rejected facts, and says how many: each concerns a shredded subject, so an operator decides on
each by itself `[proposed]`.

**Many streams.** A replay of all, or a backfill of all, takes its ordinary place among other work, so that a repair does not hold up today's work.
Each stream is reported as it ends, and one that fails does not stop the others. If the operator ends the call, what has not begun is not done
`[proposed]`.

**Delete letters.** A letter can be deleted if it is processed, or if nothing else can settle it. That is so for a rejected fact that
nobody wants recorded, whose letter is the only copy; and for a handler's delete that the target's build cannot do, and then the unsent delete goes too. Any other delete is refused with "replay it". Otherwise a failure could vanish while its event is still to be
handled.

**Backfill** gives a handler all that it is behind on, for one stream or for each. A handler that sends or acts does so for every old event since its
start time, also on the streams it never began. So the operator is told their number first `[proposed]`. A stream that is suspended is left as it is.

**Suspend.** A suspension holds from the moment it is saved. The answer comes when nothing that it covers still runs, or after the platform's time,
with the calls that may still run `[proposed]`. Operators share it: any of them can end it. A stream can also be suspended together with its
aggregate, and a resume ends only the suspension it names. The bus sets one itself when too many streams of a handler are stopped by permanent
failures or crashes (Bus); an operator resumes the handler once the corrected release runs. Meanwhile nothing can be replayed.

**Forget a handler** removes all that is kept under the name of one that no longer exists: positions, entries, letters, unsent deletes, suspensions
and its place on the saved list. Events are not touched. It is refused while the handler is part of the running application. Under the same name a
handler would begin anew. Distributed, nobody has the store of such a handler open any more, so the supplied program does it, run once on that store.

**End, delete, shred.** None can be undone, and asking "are you sure" is the operator's tool's. An end or a delete stands whatever the named handlers
answer. Before a shred, *is it deleted* tells whether anything is recorded for that subject; a yes means that its id may be mistyped. Afterwards ask
*what is behind*, first for the coordinators in the stream of shreds and then for the handlers: one that has not been told yet does not look behind.

**An event that a handler cannot handle** keeps its stream waiting for that handler until a corrected release handles it,
or the stream is deleted. No operator can have it skipped for one handler. Blanking the event, for everybody, is planned (Store).

**Asked again.** What is already done is not done twice, so a call that was cut off can be repeated. An operator who names something unknown is told
so, and nothing changes. Each act, done or not, leaves one line in the log. It carries the call's correlation, so that it can be matched with the log
of whoever checked the caller `[inferred]`.

## How a call arrives
**Embedded**, the platform makes the calls in its own process. **Distributed**, one **admin application** stands before all components. It passes a call on to the
component it names, and passes back that component's own answer. It has no store. Each component makes itself known to it at its start and every few seconds after `[proposed]`,
and is itself asked what it can do, by gRPC reflection. One that has been silent for longer than the platform allows is shown as gone, since its letters would otherwise vanish from sight `[proposed]`. After a restart the admin application knows
only the components that are running.

angzarr does not check who asks. Whoever runs the application must put that check in front, since these calls can erase data. The supplied program
answers them on a port of their own (Platform). With what tool an operator acts, and who supplies the admin application, is `[open]`.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| A letter stays until an operator deletes it, its stream is deleted, or its handler is forgotten | Delete it when it is handled; keep a history of its replays | An operator also sees what failed and was put right. The cost: the list grows until someone clears it, and only the log says what was replayed when. |
| A replay is always in order | An operator replays an event out of order, with a warning | A handler never has to expect it. |
| Nobody can have a handler skip an event | An operator skips it for good | The event stays in the history, so whatever loads that history meets it again; and he would decide without knowing what the handler then lacks. Logic that copes with the event, or an upcaster, does it for every stream at once. The cost: the stream waits until the corrected release. |
| An operator has a retired handler forgotten | Remove what belongs to a name that is missing at a start | A handler left out by mistake, or run elsewhere, must not lose its place. The cost: old records stay until someone asks. |
| Before a delete, a look shows what it would take `[proposed]` | Afterwards, follow what each event caused through every store | It uses what is already kept. The cost: it does not list what others recorded because of the deleted events, and says so. |

## Relies on
- **Bus**: letters, tries, suspensions (`BUS-STUCK-001` to `-004`); waiting (`BUS-CALL-001`, `-002`); a lost connection, and the warning at a start (`BUS-RUN-003`, `-004`).
- **Aggregates**: ending and deleting a stream (`AGG-OVER-001`, `AGG-DELETE-001`).
- **Handlers**: the alias (`HANDLER-NAME-001`).
- **Store**: what a delete takes (`STORE-DELETE-001`).
- **Sealing**: closed values, the shred, the rejected fact, the two looks (`SEAL-VALUE-002`, `SEAL-SHRED-001`, `-005`, `-006`, `SEAL-LOOK-001`).
- **Platform and transports**: reading a stream, and the last sequence of each (`PLATFORM-READ-001`, `-002`).
