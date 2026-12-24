---
parent: high-level-design
prefix: HOST
---
# Host and transports

## Purpose
How an application is put together, started and stopped; how business logic is reached wherever it runs; what carries
messages in and out; how recorded events are read; and what a process tells its supervisor.

It does **not** decide order, retry or what a stuck stream does (the bus), what an operator sees or repairs
(Management), or what is generated (Code generation). The words stand in the
[high-level design](../../high-level-design.md). The rules are in the feature files, as `@HOST-...` and `@HEALTH-...`.

## More words
| Word | Meaning here |
|---|---|
| **Host** | The program that uses angzarr as a library, and hands it all it needs. |
| **Business process** | A process that holds the business logic of one component, or one upcaster, and answers its gRPC service. |
| **Child** | A business process that angzarr launches on the host's machine because the host asked. |
| **Description** | What a component says of itself: its kind, name, version, and the message types it takes and sends. |
| **Subscriber** | Whoever is connected over gRPC to be sent events as they are recorded: a handler's coordinator, or a client. |

## What the host hands in
| The host gives | angzarr does with it |
|---|---|
| Its components, or the name of each and where its business process is | Gives each a coordinator |
| Open stores | Keeps events and each handler's records; the two may be in different stores |
| A connection for the test write, if the host opened the store's connections itself | Finds out that a full store can be written again; without it the start is refused `[proposed]` |
| One bus for each store, with any number of transports: in process, gRPC, NATS | Carries that store's events |
| Ways to connect: to a broker, to business processes, and to the coordinators elsewhere of targets and of handlers that callers wait for | Connects, and connects again when a connection drops |
| An outbox around a handler's coordinator, if it wants one | Keeps messages through a crash; without one they are sent directly |
| Tasks to run on, a clock, random numbers, files | Never makes its own |
| A server to answer on, and a check of who may see which stream | Adds its services; asks the check about each stream a caller is about to be shown |
| Where alerts, logs and measures go | Sends them there |

angzarr reads no settings and opens nothing of its own accord. What is needed and missing stops the start; what is
optional is off until given. The host also ensures what angzarr cannot see: that only one copy of a handler runs.

An application is built, called and stopped through one type, the **App**. It also loads a stream, handles a command
already in its own type, gives a digest of a state, and works on letters. What lies beneath it is not offered to
applications.

## One process, or many
**One coordinator for each component, always.** Embedded, they share a process and nothing else: each has tasks of its
own, and reaches another only through its gRPC service. So one that hangs or is away holds up only its own streams, and
what waits for its answer. A crash of the shared process still stops them all.

**Logic that hangs** in the application's own process can be given up on, not ended: it keeps its thread. So while a
call for a stream still runs, a handler is given nothing more of that stream: not the same event again, and not the next
one after a skip. Each due try alerts instead, and the stream goes on once the call has ended. A command to a stream
whose call has run past its limit is answered "try again", and starts no second call `[proposed]`. A hanging stream thus
costs one thread, not one for each try. Many hanging streams can still take every thread, and stop every component; only
a restart frees them. Logic that may hang belongs in a child.

**Distributed**, the host is a small program that angzarr supplies, the same for every kind of component. It reads its
deployment's settings, opens the store and the connections, and hands them to the same library. It learns the kind from
the component's description; the name is among its settings. Starting and replacing processes is the deployment
platform's work there.

**Switching** changes only what the host hands in; the business logic and its description stay as they are. A handler
keeps its place if its records move with it. What differs is what a network brings: time, memory for large messages, and
calls that fail.

## Business logic, wherever it is
angzarr calls the gRPC service of the component's kind. In the same process the same service is called directly, with
nothing turned into bytes. An answer that does not come in the time the host allows is given up.

**Described first.** Logic in another process is asked for its description before it is given work, and again whenever
its process comes back. A new release may take or send other types; from then on they hold. One of another name than the
host gave, or of another kind than before, is refused. Until there is a good answer, its coordinator gives it no work,
alerts, and answers a command for it "try again". Without an answer it asks again; after a refused one, when the process
comes back. The other components start and run.

**What a call says.** With each message comes its stream, its sequence once it has one, the message that caused it, and
the time it was recorded or, for a command or fact, accepted. So the logic needs no clock, and decides the same when
asked again.

**What a failure means.** A transient is what the logic itself calls one, or logic that crashed, hung or was not
reached. That holds in the same process as in another, and however often it happens: it is tried again and alerts, and
is never counted into a bug. All else is a bug: an error it does not explain, or an answer not fit to be recorded. A
refusal is an answer, not a failure.

**A child** is told one thing, where to listen, and is given work once it says that it is ready, through gRPC's standard
health service. One that says "not ready" is left running, and counts as not reached: for calls, for alerts and for
health. One that ends, or misses several health checks in a row, is ended and launched again, with pauses that grow up
to the host's limit, and no limit on tries, and an alert at each try after a few quick ones. A single call that hangs
does not end the child while it still answers its health checks: the call is given up on, and tried again. Only when
hanging calls keep it from answering the checks is it ended, with every call in it.

The pauses begin short again once it has stayed well for as long as the longest pause. A child sees by the end of its
input that its host is gone, even if the host crashed, and ends itself; one that is wholly blocked does not notice until
it goes on.

**An upcaster** is described like a component: the old types it takes, and the one type it makes of each. Each old type
must lead, by one path, to one type the component has now. For each event it is given it answers exactly one; any other
answer is its bug. It is asked only about the types it names, so current events never wait for it.

## Start and stop
**A start** checks that the parts fit, opens itself to calls, and goes on with the streams saved as waiting. It waits
for no component and no store server: it runs, not ready, until they are there, keeps trying, and alerts if it lasts. It
looks at every store that is there before it upgrades any, so a refused one leaves the others as they were, and fails
the start. One that was away and is refused when it comes stops the application; the others may be upgraded by then, and
going back needs their backup. The host waits for the App's end, and is given the reason there; whether its process then
ends is its own choice. The program that angzarr supplies ends with it. Parts do not fit when, for instance, two
components have one name, one store has two buses, or a handler follows an aggregate that is neither here nor reachable
by a connection given.

**A release that changes the tables.** The program that angzarr supplies never changes a store's tables on its way to
serving, since copies of the earlier release may still use them. A new copy that finds older tables ends. Its message
names the store, the form its tables have and the form this release needs; it says that nothing was changed and that the
earlier copies can go on, and what to do: stop those, make a backup, run the update.

The update is the same program with the same settings, told to update the store and nothing else: it opens the store
with leave to upgrade, says what it did, and ends `[proposed]`. It serves nobody, so it cannot be left switched on. Then
the new copies are started. Until then a new copy never says that it is ready and asks for no restart, though a platform
that starts it again gets the same message; the old copies stay ready. While the update runs nothing is ready, and
callers try again. An embedded application's host decides for itself.

**A stop** has the time the host gives. The application says that it is not ready, then refuses new calls from outside,
ends subscriptions and says so, answers the calls it has, and lets the bus finish what it can. What its own components
send each other still goes through. When the time is up it cuts off what still runs, and ends its children. A caller cut
off does not know whether its command was recorded; it sends it again under the same id.

## Transports
A transport connects, carries, and turns messages to and from bytes. The bus decides everything else.

| | Carries | How |
|---|---|---|
| **In process** | events, commands and facts | handed over as they are |
| **gRPC** | commands and facts, with their answers; a wait for a handler, with its output or error; events to a subscriber | a call to the coordinator of the target or the handler; one open connection for each subscriber |
| **NATS** | events | one lasting consumer for each handler, named by the host |

**Waiting.** A caller may wait for handlers of any kind, wherever they run. The coordinator of the command's stream asks
each named handler's coordinator directly, not through the broker, and is told what it put out, or its error
`[inferred]`.

**Subscribing.** A subscriber names one stream, one aggregate, or one correlation within an aggregate, and one edition
if it wants no other. It is told when it is connected, and is sent what that process records there from then on; what
came before, it reads. Whoever waits to be told and then reads has everything that process recorded, some of it perhaps
twice. If a second process writes to the same store, its events are not sent: a client that sees a gap in the sequences
reads again, and one that must miss nothing reads now and then. One that falls further behind than the host allows is
cut off, and told so.

**Who may.** Whether a call may be made is checked by the host, in front of angzarr's services. What a client's
subscription, correlation or list is about to show cannot be seen from there, so angzarr asks the host about each stream
before it shows it. What the host does not allow is left out, without a word; if the host's check fails, the call ends
with an error. A handler's coordinator is let in whole, or refused and alerted, since a handler must not miss events in
silence. Whoever may see a fork sees the parent's events that it begins with.

**Size.** Between angzarr's own processes, business processes and children included, gRPC carries whatever the store
takes: events, answers, and calls with a long history. There is nothing to set, and nothing is refused for it. A client
outside has a limit of its own, which angzarr cannot see. If it cannot take an answer, its command stands all the same:
it raises its limit, or reads the stream `[proposed]`.

**What cannot be carried.** An event too large for the broker, or one that cannot be translated, is announced without
its content. A handler's coordinator then reads it through the coordinator that recorded it. An error too long to carry
keeps its name and arguments: the outermost layer shortens the longest text in it, and the log holds it whole.

**NATS.** The host says how long and how much NATS keeps, never "until all have it": one consumer that did not return
would block everyone. It removes a consumer that will not come back; NATS removes one idle for the time the host set.

**Other releases.** Processes are not replaced all at once. So once released, a message format is only added to. A break
is a new version beside the old one, for as long as someone uses it. A process asked for a version it lacks says so: a
bug.

## Reading events
`[proposed]` as a task of this part. A reader is anyone the host lets ask: a client, a subscriber that wants the past,
an operator's tool. The coordinator of an aggregate, or of a process manager, answers for its own streams, and no
others: one stream or one correlation, all or a part, in the form the events have now. Who wants several aggregates asks
each. An event that cannot be put in its present form ends the answer with an error that names it, after those before
it. Only it knows the upcaster. The answer may begin with a snapshot. A list of streams gives the last sequence of each
and reads no event. Sensitive values stay closed.

## Health
A process answers two questions of whatever supervises it, by the standard gRPC health service.

| | *Restart me* | *Send me no calls* |
|---|---|---|
| A store is lost until a restart; a write of our own never ends | yes | only if no other store can be used |
| None of its stores can be used: full, away, damaged, or held by another process | no | yes |
| Not yet started; stopping | no | yes |
| The business logic of none of its components can be reached | no | yes |
| Only some stores or components cannot be used; an upcaster is away; a handler is stuck, suspended or disconnected; a busy store | no | no |

While only some cannot be used, only calls that need those fail. Asking for a restart in vain would restart the process
for ever.

## Ingesters
An ingester turns an outside feed into facts. It is intended, and not designed yet.

## Decisions
| Chosen | Refused | Why |
|---|---|---|
| One library for embedded and distributed, with a host around it | Two implementations | They would drift, and applications could not move. |
| A missing component does not stop the start | The whole application waits or fails | One part in trouble must not stop the others. The cost: only readiness and alerts show it. |
| An application starts while its store server is away | Fail the start | Recovery would depend on whatever supervises it. The cost: a wrong address looks like a slow server. |
| The supplied program changes tables only when an operator runs the update | By itself, with a warning; only changes that the release before can read | Copies of both releases run side by side in a rollout, and the old one would write in its own way. The cost: a short interruption and a step by hand at each such release. |
| Ready while at least one store can be used | Not ready if any of them fails | One full disk would stop unrelated work. The cost: a load balancer keeps sending calls that must be answered "try again". |
| A child is launched again without limit | Give up after some tries | It would stay down after the cause has passed. The cost: alerts until someone acts. |
| Components always run on tasks | Run them inside the caller's own call as well | Two ways of running behave differently. The cost: the host must supply something to run tasks on. |
| Logic that crashes or hangs is a transient | Call it a bug after some number of times | It alerts either way, and no count is kept. The cost: an event that always crashes it is tried until an operator has it skipped. |
| In the application's own process, no second call for a stream while the first still runs | Call again at each try; allow logic only in children | Each try would take one more thread, until none is left for any component. The cost: a call that never ends holds its stream until a restart, even after a skip, and many of them can still take every thread. |
| One way in, the App | Offer the parts beneath it too | Each part offered would have to stay as it is `[inferred]`. |
| Subscribing shows only what is new | Start from a place the subscriber names | Everyone reconnecting would load the past at once. The cost: each client joins what it reads to what it is sent, and spots repeats and gaps. |
| A subscriber too far behind is cut off | Switch it back to reading the past | angzarr would keep its place. The cost: the client connects and reads again. |
| One component for each business process | Several in one | One that fails or is replaced takes no other with it. The cost: more processes. |
| gRPC between angzarr's processes carries whatever the store takes | A largest size set by the host | What was recorded could otherwise not be handled elsewhere, and a move to another process could break an application. The cost: such a message is held whole in memory at both ends. |
| Announce what is too large for the broker | A separate store for large contents | The event store already has it. |

## Relies on
- **Bus**, "Transports": when a broker is told "done" (BUS-FEED-003); connecting again (BUS-RUN-003). Ours only connects and carries.
- **Bus**, "Start and stop": what the bus finishes and marks in a stop (BUS-RUN-002). Ours is around it.
- **Bus**, "Stuck": tries, pauses, alerts (BUS-STUCK-002, -003). Business processes follow the same.
- **Bus**, "A caller who waits": whom a caller waits for, how long, and what it is told (BUS-CALL-001, -002). Ours only carries it.
- **Aggregates**, "Repeats and conflicts": a repeat is known by its id (AGG-REPEAT-001). A caller cut off by a stop counts on it.
- **Handlers**, "What each kind is asked": a wipe, an end and a shred are handed to business logic (HANDLER-WIPE-001, -END-001, -SHRED-001).
- **Handlers**, "A new name, and the alias" (HANDLER-NAME-001): until a projector runs distributed, an alias is for one process `[proposed]`.
- **Store**, "A store from another release" (STORE-OPEN-002): which stores are refused. "When the store fails" (STORE-FAIL-001, -002):
  which failure is of which kind. "Reading": a stream, and the last sequence of each.
- **Aggregates**, "State, snapshots and old events" (AGG-STATE-002): which snapshot is fit, and why an old event becomes exactly one; "Forks, ended and wiped streams" (AGG-FORK-001): what a fork's events are.
- **Management**, "How a call arrives": its calls come in through the same server.
- **Sealing**, "Encrypting and opening": values are in the clear on the link to a business process, so the host secures it. SEAL-VALUE-002: what a reader sees.
- **Code generation** (awaited): descriptions, the services, and the small program around logic in another language.
