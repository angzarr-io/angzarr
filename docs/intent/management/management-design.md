---
parent: high-level-design
prefix: MANAGE
---
# Management

## Purpose
Management is what an operator sees of a running application and does to it. This part owns the asking and the answer.

It does **not** own the [DLQ](../../prior-art.md#dead-letter-queue) (Bus), what an act does (the part named beside it), who may ask (the platform), or the grouping of alerts (monitoring). angzarr never
replays, resumes, deletes or shreds by itself; putting dead letters back by age is the bus's. The words stand in the
[high-level design](../../high-level-design.md) and in the designs of the bus and of sealing. What `[proposed]`, `[open]`, `[inferred]` and *(planned)* mean stands
there too.

## More words
| Word | Meaning here |
|---|---|
| **Operator** | Whoever runs the system. |
| **Look**, **act** | A look is a question that changes nothing. An act changes something. |
| **Alert** | An error in the platform's log with the handler, the stream, the event and the code of the cause; for a store, which one it is and what it needs. It quotes nothing else, which could be sensitive. |

## Looking
| Look | Answers |
|---|---|
| **The DLQ** | Every dead letter, or those of one handler or one stream. The bus answers this itself (Bus, *The DLQ*). |
| **How a handler stands** | What is suspended, whether the bus did it, and since when; whether it is disconnected. |
| **What a delete would take** *(planned)* | For one stream: the dead letters. |
| **Is it shredded, is it deleted** *(planned)* | Yes or no, for subjects or streams (Sealing). |
| **A stream's events** | What any reader is given (Platform and transports). It ends at an event that cannot be read, so an operator sees neither that event nor the later ones. |

The first two cost the same however long the history is.

**Two measurements** *(planned)*. For each handler angzarr also reports, without being asked, how many dead letters it has, and how old the
oldest is. They go out through [OpenTelemetry](../../prior-art.md#opentelemetry), on the meter that the platform hands in. So a missed alert
still shows. How far a handler is behind is shown nowhere, since that would compare every stream. The cost:
nobody can see that a quiet stream waits for a handler that was added later, short of having it brought up to date.

Every component's coordinator follows the stream of shreds. There it is looked at, replayed and backfilled like a handler *(planned)*.

**Distributed** *(planned)*, each component answers for its own records, and one that could not be asked is named. An operator who needs proof compares the list with his own,
since it holds only components that made themselves known.

## Acting
| Act | What the operator names | What the operator is told | Whose effect |
|---|---|---|---|
| **Replay** | a dead letter, or all of one handler or of one stream | handled; or failed again, and why; or suspended, and nothing was tried | Bus |
| **Backfill** | a handler, and one stream or all | how each stream ended | Bus |
| **Resume**; suspend *(planned)* | a handler, and one stream or all of one aggregate | that it is done | Bus |
| **Forget a handler** *(planned)* | the handler's name | beforehand, what would go; then, that it is gone | this part |
| **End, or delete, a stream** | the stream, and an id for the request; handlers to wait for, if any; for a delete, the sequence expected | the coordinator's answer, and the handlers' | Aggregates |
| **Shred** *(planned)* | a subject | that its key is destroyed, or that it had none `[proposed]`; or that the shred is recorded and not yet done | Sealing |

**Replay** puts dead letters back on the bus. What it does, and when a dead letter leaves the DLQ, is on the Bus page (*The DLQ*). The operator waits
for the outcome of each dead letter's event. What waits behind it in its stream then follows without him.

**Many streams.** A replay of all, or a backfill of all, takes its ordinary place among other work, so that a repair does not hold up today's work.
Each stream is reported as it ends, and one that fails does not stop the others. angzarr sets no time limit. If the operator ends the call, or his connection breaks, what has not begun is not done;
it is safe to ask again. Only what waits behind a dead letter that was handled goes on all the same.

**Backfill** gives a handler all that it is behind on, for one stream or for each. That includes streams that it never began,
and those that ended or were deleted while it was away: a delete is found by the mark that it left. A handler that sends or acts does so for
every old event, from its start time on if the platform gave that policy or reactor one. A backfill of all compares every stream, so it runs only when asked. A stream that
is suspended is left as it is.

**Suspend** *(planned)*. A suspension holds from the moment it is saved. A call that already runs may still finish. Operators share it: any of them can end it. A stream can also be suspended together with its
aggregate, and a resume ends only the suspension it names.

**Suspended by the bus.** The bus sets a suspension itself (a [circuit breaker](../../prior-art.md#circuit-breaker)) when too many streams of a handler are stopped by permanent
failures or crashes (Bus); an operator resumes the handler once the corrected release runs. Meanwhile nothing can be replayed.
A resume looks for nothing: the handler takes up what it missed on a stream at that stream's next event, at the program's next start *(planned)*, or at a backfill.

**Forget a handler** *(planned)* removes all that is kept under the name of one that no longer exists: positions, dead letters
and suspensions. Until it is built, the dead letters of such a handler stay. Events are not touched. It is
refused while the handler is part of the running application. Under the same name a handler would begin anew. Distributed, nobody has the store of such
a handler open any more, so the supplied program does it, run once on that store.

**End, delete, shred.** None can be undone, and asking "are you sure" is the operator's tool's. An end or a delete stands whatever the named handlers
answer. Before a shred, *is it deleted* tells whether anything is recorded for that subject; a yes means that its id may be mistyped. Afterwards an
operator can bring up to date first the coordinators in the stream of shreds, and then the handlers.

**An event that a handler cannot handle** keeps its stream waiting for that handler until a corrected release handles it,
or the stream is deleted. No operator can have it skipped for one handler. Blanking the event, for everybody, is planned (Store).

**Asked again.** What is already done is not done twice, so a call that was cut off can be repeated. An operator who names something unknown is told
so, and nothing changes. Each act, done or not, leaves one line in the log.

## How a call arrives
**Embedded**, the platform makes the calls in its own process. **Distributed** *(planned)*, one **admin application** stands before all components. It passes a call on to the
component it names, and passes back that component's own answer. It has no store. Each component makes itself known to it at its start and every few seconds after `[proposed]`,
and is itself asked what it can do, by [gRPC reflection](../../prior-art.md#grpc-reflection). One that has been silent for longer than the platform allows is shown as gone, since its dead letters would otherwise vanish from sight `[proposed]`. After a restart the admin application knows
only the components that are running.

angzarr does not check who asks. Whoever runs the application must put that check in front, since these calls can erase data. The supplied program
answers them on a port of their own (Platform). With what tool an operator acts, and who supplies the admin application, is `[open]`.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| A replay is always in order | An operator replays an event out of order, with a warning | A handler never has to expect it. |
| Nobody can have a handler skip an event | An operator skips it for good | The event stays in the history, so whatever loads that history meets it again; and he would decide without knowing what the handler then lacks. Logic that copes with the event, or an upcaster, does it for every stream at once. The cost: the stream waits until the corrected release. |
| An operator has a retired handler forgotten *(planned)* | Remove what belongs to a name that is missing at a start | A handler left out by mistake, or run elsewhere, must not lose its place. The cost: old records stay until someone asks. |
| Before a delete, a look shows what it would take `[proposed]` *(planned)* | Afterwards, follow what each event caused through every store | It uses what is already kept. The cost: it does not list what others recorded because of the deleted events, and says so. |

## Relies on
- **Bus**: *The DLQ*, tries, suspensions (`BUS-STUCK-001` to `-006`); waiting (`BUS-CALL-001`, `-002`); a lost connection (`BUS-RUN-003`).
- **Aggregates**: ending and deleting a stream (`AGG-OVER-001`, `AGG-DELETE-001`).
- **Store**: what a delete takes (`STORE-DELETE-001`).
- **Sealing**: closed values, the shred, the two looks (`SEAL-VALUE-002`, `SEAL-SHRED-001`, `-006`, `SEAL-LOOK-001`).
- **Platform and transports**: reading a stream, and the last sequence of each (`PLATFORM-READ-001`, `-002`).
