---
parent: high-level-design
prefix: MANAGE
---
# Management

## Purpose
Management is what an operator sees of a running application and does to it. This part owns the asking and the answer.

It does **not** own the [DLQ](../../prior-art.md#dead-letter-queue) (Bus), what an act does (the part named beside it), who may ask (the platform), or the grouping of alerts (monitoring). angzarr never
replays, resumes, deletes or shreds by itself; what goes on by itself is the bus's. The words stand in the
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

**Measures.** Without being asked, angzarr reports how long commands and facts take, by aggregate, type and outcome; how long a handler takes with an event, by handler, target and outcome, each try by itself; and
whether a handler is suspended. No root is in a measure, since each would make a series of its own; for the same reason every type that nobody declared is the one label `_OTHER`, never what its sender wrote. For each handler there are two pairs more. The first says how many events wait for it in the outbox, and how old the oldest is: work still to be done, which happens by itself, one that is tried again and again included. The second says how many dead letters it has, and how old the oldest
is: what has failed and needs someone. An event is in one of them at most, so what waits behind a dead letter is counted in the first. One whose dead letter was put back counts in the first again, until it is handled or fails for good anew `[proposed]`. All of these go out through [OpenTelemetry](../../prior-art.md#opentelemetry), on the meter that the platform hands in. In the supplied program it is built in, and sends nothing until it is given the address of a collector, by OpenTelemetry's own variable `OTEL_EXPORTER_OTLP_ENDPOINT`.
A collection is given the numbers read last, so it never waits for the store, and where nobody collects nothing is read. A store that cannot be read is told of in the log, once; the last numbers are reported for an hour more, and then none until it can be read `[proposed]`: a gap says that nobody knows, where a 0 would say that all is well. So collect at least once an hour. Each copy of a program reports the whole: take the highest, not the sum.
Behind a broker nothing waits in a handler's outbox, so the age is that of the oldest event that the copy was brought and has not handled: one stream that is held shows though all others get on. A copy knows only what it was brought, so after a restart the age is there again once the event is.
A **target** is the aggregate that a message of the try went to. A try is measured once for each, as that one took its message, or a target that nothing gets through to would hide behind one that all is well with. If the handler's own logic failed, or nothing was sent, it is measured once, with no target.
What waits for a [broker](../bus/bus-design.md#transports) is in the first pair too, under the name `angzarr.publisher`, as of one more handler. It has no dead letters.
The limit: what was recorded before a handler was added, or before the release that brought the outbox, is in neither. Nobody sees that such a quiet stream waits, short of a backfill.

| The measure | What it says of a handler |
|---|---|
| `angzarr.outbox.entries`, `angzarr.outbox.oldest_age` | what waits for it |
| `angzarr.dead_letters.entries`, `angzarr.dead_letters.oldest_age` `[proposed]` | what it failed on |
| `angzarr.event.duplicates`, by outcome | how many events came to it twice: `skipped`, nothing was done for them; `discarded`, its logic ran and another copy was first |
| `angzarr.handler.suspended` | whether it is suspended |
| `angzarr.event.duration`, by target, outcome and failure | how long each try took, how it ended at each target, and why it failed |
| `angzarr.event.lag` | how long after its recording an event was handled |

`skipped` also counts an event whose first message comes after the handler has read the event from the store, because a later one came first. With several copies of a handler that is normal, and nothing can tell it from a repeat. So watch how the number changes, not that it is above 0.

Every component's coordinator follows the stream of shreds. There it is looked at, replayed and backfilled like a handler *(planned)*.

**Alert rules for Prometheus** (MANAGE-ALERT-001) are a chart of their own, `angzarr-alerts-prometheus` `[proposed]`, which whoever runs Prometheus installs once, however many applications it watches. An application's installation brings none and has no setting for them; it only sends its measures, once it is given a collector's address. The chart needs the Prometheus Operator, whose kind the rules are. Its thresholds and labels are values. Each says what it means, where to look and what to do, to somebody who does not know angzarr. The six `[proposed]`:

| Rule | Tells that |
|---|---|
| `AngzarrHandlerFallsBehind` | the oldest event that waits for a handler is older than 5 minutes |
| `AngzarrTargetKeepsFailing` | for 5 minutes a handler has tried and got nothing through to one target, or through its own logic |
| `AngzarrDeadLetters` | a handler has a dead letter |
| `AngzarrHandlerSuspended` | a handler is suspended |
| `AngzarrBrokerDisconnected` | an application has had no connection to its broker for two minutes |
| `AngzarrLogicCrashes` | the logic of a handler or of an aggregate crashes |

**A crash** is told of by the last of these from the first one on, and for as long as they go on. An event that crashes its handler is tried again and may have no dead letter for long, so nothing else reaches a person who does not read the log. It names the handler, or the aggregate whose command or fact crashed, and never the handler that sent it.
Two things count as one: logic that panicked and was caught, and a call that had begun and ended with no answer, as when its process ends. Logic that is not there, or answers too late, has not crashed. What each means for the program is Bus' (*When business code crashes*).

- **Caught**: the program lives on, and Kubernetes sees nothing, so angzarr reports every such try, of a command too that gets through on a later one. `angzarr.message.duration` counts it as `tried`, beside the command's own end, which is there once.
- **The program ended**: a command or fact that then fails for good is measured as that crash, since the program is only away for the tries after it. One that gets through on a later try is in no measure, for it is the cluster's own monitoring that notices a program that ended: the crash is in the program's log, and Kubernetes counts the container's restart. Alert on that by `k8s.container.restarts` of the [OpenTelemetry](../../prior-art.md#opentelemetry) collector's Kubernetes cluster receiver, or by kube-state-metrics' `kube_pod_container_status_restarts_total`.
- **The limits**: a crash that takes the whole program down, coordinator included, is in no measure; and a connection that breaks under a call looks like a crash.

Two tries of one event can lie 10 minutes and more apart, so what looks for failed tries looks back 15 minutes, and as long for a success. The cost: `AngzarrLogicCrashes` stays for 15 minutes after the last crash, and `AngzarrTargetKeepsFailing` comes up to 20 minutes after the last success.

**Which application** an alert is of, it says by OpenTelemetry's `service.namespace`. The application's chart sets it, to `<namespace>_<release>` unless told otherwise; `service.name` is the component's. Without it a trial and the application that customers use look like one, since their components have the same names, and what goes well in one hides what fails in the other.

The alerts fall silent with the application or its collector: that one of these has ended is for Kubernetes' own alerts to tell.

**Distributed**, each component answers for its own records. The admin application *(planned)* names one that could not be asked. An operator who needs proof compares the list with his own,
since it holds only components that made themselves known.

**Alerts on the measures** *(planned)*. An event that may pass is tried without an end, and is on no DLQ, so somebody has to be told that it waits for too long. angzarr reports each failed try and each crash through OpenTelemetry, by handler, by the target that failed and by the reason, and the monitoring system decides whom it wakes.
For Prometheus angzarr brings six rules, as a chart of their own, `angzarr-alerts-prometheus`: a handler falls behind; a target keeps failing; a handler crashes, from the first crash on and for as long as they go on; there are dead letters; a handler is suspended; a connection to the broker is down.
Whoever runs Prometheus installs the chart once, with thresholds and labels of his own (MANAGE-ALERT-001). No application's installation brings it, since its rules belong to the one who is woken by them.
The cost: with another monitoring system, or with none, nobody is told by the measures. The platform still has each alert in its log.

## Traces
A **trace** is the steps of one request, each under the step that led to it, in the sense of [OpenTelemetry](../../prior-art.md#opentelemetry).
Somebody sees that a request is slow, or that something did not follow, and the trace tells which step took the time, and in which program. It is a tool for finding
faults. What caused what is in the events, by cause and correlation, whether anybody traces or not.

| Step | Its name | Stands under | Tells |
|---|---|---|---|
| A command or fact, from being taken to being answered | `command`, `fact` | whoever sent it | accepted, refused or failed |
| The loading of the stream's history; each run of the business logic; each write to the store | `load`, `decide`, `write` | the command or fact | how many events were loaded, or written; which run, and that another write overtook it |
| One event at one handler, each try | `event` | the command or fact that recorded it | handler and its kind, which try, how it ended |
| The loading of what the handler missed; each message that it sends; a reactor's verdict, and its act | `load_missed`; `send`; `verdict`, `act` | the event at the handler | how many events were loaded; target and type; the verdict |
| A put-back, a backfill, and any other act of an operator | `operator` | whoever asked | which act |

An event that waits because something it needs is away, the target of its message for one, is tried once a round, and shows as one `event` for each round, with the messages sent in it; the wait between is in no step; the outbox's oldest age shows it.

Two commands to one stream do not wait for each other: one is run again when the other overtook it, and shows as a second `decide`. Handing a history to logic in another process is part of `decide` `[proposed]`.

**What an operator searches by** is in every step to which it applies, in every trace. So he finds by its correlation id a request and all that followed it, in whichever traces that was.

He searches by the correlation id; the id of a command or fact, and for an event the id of the one that recorded it; the aggregate and the root; the event's sequence; the message's type; the handler; the failure's code or the refusal's type; how it ended, and which try it
was; and what an operator did (MANAGE-TRACE-003). For an event the correlation id is that of its own request. What each is called stands in the one table for logs, traces and measures, the specification's [`logging.md`](https://github.com/angzarr-io/angzarr-project/blob/main/docs/design/logging.md).

A step also says how long it took and how it ended. **It never says what a message says**, and the text of a refusal or failure, which may quote it, is not in it: a log line goes to the log alone, and does not become part of a step. What an author's own steps say is the author's.

> **Never put anything personal in a root.** The root is in every trace, in clear, and no switch takes it out: without it an operator could not tell whose request was
> slow. It is a random UUID by default, and best left so. A root made from an email address points to its owner, in every event too, for good.

**One trace, across programs.** A trace follows a command or fact through every event it leads to and everything that handles them: projectors, policies, reactors, and [process managers](../../prior-art.md#process-manager), here integration aggregates. In whatever program each runs, an event at a handler stands in the trace of the command that recorded it. The trace goes beside
the message (Platform, *Transports*). The cost: it grows long where events lead to events, and a tracing system may cut it.

**Not saved.** No trace is stored with an event. One that is read from the store is handled in the trace of **what caused it to be read**: the arriving event that showed the gap, and so the command behind it, or an operator's put-back or backfill. A new trace
begins only where nothing with a trace caused it: an alarm, or an event that a start hands on from the [outbox](../bus/bus-design.md#the-outbox), each in a trace of its own `[proposed]`. The correlation id joins the event to its own request. An event that a broker gives again brings its trace with it, since the broker kept
the whole message `[proposed]`. While the events of one stream wait at a handler, the traces of its first 64 commits that wait are kept, and no more, so that what is kept does not grow with the wait. An event of
a later commit begins a trace of its own, and never stands in another request's `[proposed]`.

**One stream, one trace, at most.** A backfill of all streams in one trace would hold every event that it hands over, and all that follows from each. A tracing system may cut such a trace, or refuse a part of it, and it is slow to look at. OpenTelemetry has a usual way for this: each piece of work begins a trace of its own,
with a [link](https://opentelemetry.io/docs/specs/otel/overview/#links-between-spans) to the step that started it, which it names for batches and for "a long running asynchronous data processing operation". So a backfill of all streams gives each stream a trace of its own, linked to the
backfill's; a backfill of one stream stays in the operator's.

**Who listens** is the platform's to say. angzarr only tells when a step begins and ends, and where nobody listens that costs next to nothing. On one machine there are three
ways: a listener that writes each step with its duration to the program's own log, with nothing to install `[proposed]`; a viewer beside the program, such as
[Jaeger](https://www.jaegertracing.io/); or a system elsewhere. Which requests are recorded at all (sampling) is chosen in what the platform hands in, not here `[proposed]`.

## Log lines
Every line is a fixed key with named fields (MANAGE-LOG-001; why, and for whom: [high-level design](../../high-level-design.md#a-log-line-is-a-key-with-named-fields)). *(Planned: today Rust's lines are sentences with fields, some with a value in the text, and their fields and the measures' attributes have names of their own.)*

- **The names** `[proposed]` stand in one table, the specification's [`logging.md`](https://github.com/angzarr-io/angzarr-project/blob/main/docs/design/logging.md), which also says what each language logs through: `tracing` in Rust, `logging` in Python. A name of OpenTelemetry's is used where there is one, else ours under `angzarr.`.
- **The stream is two fields**, the aggregate and the root, as in a trace. So one search finds the line and the step, though the line is no part of the trace.
- **Without a setup of the program's** a library sets nothing up by itself.

## Acting
| Act | What the operator names | What the operator is told | Whose effect |
|---|---|---|---|
| **Replay** | a dead letter, or all of one handler or of one stream | at once: which are put back; and why any other is not, such as a suspended handler's | Bus |
| **Throw out** | one dead letter, by its id; and, of the only copy of a fact that its feed waits for, that it may be lost `[proposed]` | that it is gone | Bus |
| **Backfill** | a handler, and one stream or all | how each stream ended | Bus |
| **Resume**; suspend *(planned)* | a handler, and one stream or all of one aggregate | that it is done | Bus |
| **Forget a handler** *(planned)* | the handler's name | beforehand, what would go; then, that it is gone | this part |
| **End, or delete, a stream** | the stream, and an id for the request; handlers to wait for, if any (for a delete *(planned)*: one that names any is refused); for a delete, the sequence expected | the coordinator's answer, and the handlers' | Aggregates |
| **Shred** *(planned)* | a subject | that its key is destroyed, or that it had none `[proposed]`; or that the shred is recorded and not yet done | Sealing |

**Replay** puts dead letters back on the bus. What it does, and when a dead letter leaves the DLQ, is on the Bus page (*The DLQ*). The operator does not wait
for the tries. Whether his repair helped he sees on the DLQ afterwards, and in the measures of what waits. What waits behind the event in its stream follows by itself.

**Throw out** (MANAGE-DISCARD-001) removes a dead letter and its alert, and nothing else: whatever waited behind the event waits on (Bus). An ingester's fact is lost with
it, for the dead letter is its only copy. While its feed waits for it, the call is refused, and names the fact's type, stream and id. Only a caller who says `lose_only_copy` `[proposed]` has it thrown out all the same, and the feed goes on.
**Put it back once more first. If it is then on no new dead letter and waits no more, it is recorded. Look in its stream before you enter it by hand.**
**Warning: the fact may be a payment, and nothing brings it back.** Who put the same dead letter back meanwhile hears that it is there no more, never that it was
handled `[proposed]`. One line of the log says which one it was.

**Many streams.** A replay of all, or a backfill of all, takes its ordinary place among other work, so that a repair does not hold up today's work.
Of a backfill each stream is reported as it ends, and one that fails does not stop the others. angzarr sets no time limit. If the operator ends the call, or his connection breaks, what has not begun is not done;
it is safe to ask again. What a replay put back goes on all the same.

**Backfill** gives a handler all that it is behind on, for one stream or for each. That includes streams that it never began,
and those that ended or were deleted while it was away: a delete is found by the mark that it left. A handler that sends or acts does so for
every old event, from its start time on if the platform gave that policy or reactor one. A backfill of all compares every stream, so it runs only when asked. A stream that
is suspended is left as it is.

**Suspend** *(planned)*. A suspension holds from the moment it is saved. A call that already runs may still finish. Operators share it: any of them can end it. A stream can also be suspended together with its
aggregate, and a resume ends only the suspension it names.

**Suspended by the bus.** The bus sets a suspension itself (a [circuit breaker](../../prior-art.md#circuit-breaker)) when too many streams of a handler are stopped by permanent
failures or crashes (Bus); an operator resumes the handler once the corrected release runs. Meanwhile nothing of it is put back: resume first, then replay.
A resume looks for nothing: the handler takes up what it missed on a stream at that stream's next event, at the program's next start, or at a backfill. On a shared database the bus's own look for what waits finds these streams too, about 20 seconds later (Bus, *The outbox*).

**Forget a handler** *(planned)* removes all that is kept under the name of one that no longer exists: positions, dead letters
and suspensions. Until it is built, the dead letters of such a handler stay until an operator throws them out. Events are not touched. It is
refused while the handler is part of the running application. Under the same name a handler would begin anew. Distributed, nobody has the store of such
a handler open any more, so the supplied program does it, run once on that store.

**End, delete, shred** (a shred is *(planned)*). None can be undone, and asking "are you sure" is the operator's tool's. An end or a delete stands whatever the named handlers
answer. Before a shred, *is it deleted* tells whether anything is recorded for that subject; a yes means that its id may be mistyped. Afterwards an
operator can bring up to date first the coordinators in the stream of shreds, and then the handlers.

**An event that a handler cannot handle** keeps its stream waiting for that handler until a corrected release handles it,
or the stream is deleted. No operator can have it skipped for one handler. Blanking the event, for everybody, is planned (Store).

**Asked again.** What is already done is not done twice, so a call that was cut off can be repeated. An operator who names something unknown is told
so, and nothing changes. Each act, done or not, leaves one line in the log.

## How a call arrives
**Embedded**, the platform makes the calls in its own process. **Distributed**, each component is asked at its own address; one **admin application** *(planned)* is to stand before all components. It passes a call on to the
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
| The alert rules are a chart of their own *(planned)* | A part of the application's chart | One Prometheus serves many applications, and whoever is woken sets the thresholds. The cost: one more installation, and without it nobody is woken. |
| An operator has a retired handler forgotten *(planned)* | Remove what belongs to a name that is missing at a start | A handler left out by mistake, or run elsewhere, must not lose its place. The cost: old records stay until someone asks. |
| An event at its handler stands in the command's trace | A trace of its own, with a link, as OpenTelemetry's conventions for messaging have it by default | One trace then follows one request. The conventions allow it where messages are processed one by one, and angzarr hands a handler one event at a time. The cost: long traces. |
| The trace is not saved with an event | Save it in each event, as [Axon](https://docs.axoniq.io/axon-framework-reference/5.3/tracing/opentelemetry/) does | It would take some 55 bytes in every event for good, for what a tracing system usually keeps for days. The cost: what is read later shows in another trace than its own request's, and only the correlation id joins the two. |
| The root is always in a trace | A switch to leave it out; a hash in its place | Without it a trace cannot be found by its stream. The cost: whoever puts something personal in a root shows it in the traces. The warning says so. |
| Alert rules are a chart of their own, one installation for each Prometheus | Rules in the application's chart, switched on there | Who watches is not who installs an application, and has thresholds of his own. Rules of each application would call people several times for one thing. That leaves room for other charts for other monitoring. The cost: one more thing to install. |
| Before a delete, a look shows what it would take `[proposed]` *(planned)* | Afterwards, follow what each event caused through every store | It uses what is already kept. The cost: it does not list what others recorded because of the deleted events, and says so. |

## Relies on
- **Bus**: *When it fails*, *The DLQ*, suspensions (`BUS-STUCK-001` to `-004`, `-006` to `-010`); waiting (`BUS-CALL-001`, `-002`); a lost connection (`BUS-RUN-003`).
- **Aggregates**: ending and deleting a stream (`AGG-OVER-001`, `AGG-DELETE-001`).
- **Store**: what a delete takes (`STORE-DELETE-001`).
- **Sealing**: closed values, the shred, the two looks (`SEAL-VALUE-002`, `SEAL-SHRED-001`, `-006`, `SEAL-LOOK-001`).
- **Platform and transports**: *What the platform hands in*, for where logs go; what carries a trace, and who listens; reading a stream, and the last sequence of each (`PLATFORM-READ-001`, `-002`).
