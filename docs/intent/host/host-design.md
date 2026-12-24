---
parent: high-level-design
prefix: HOST
---
# Host and transports

## Purpose
How an application is put together, started and stopped; how business logic is reached wherever it runs; what carries messages in and out; how recorded events
are read; and what a process tells its supervisor. An ingester, which turns an outside feed into facts, is intended here and not designed yet.

It does **not** decide order, retry or what follows a failure (the bus), what an operator sees or repairs (Management), or what is generated (Code
generation). The words stand in the [high-level design](../../high-level-design.md). The rules are in the feature files, as `@HOST-...` and `@HEALTH-...`.

## More words
| Word | Meaning here |
|---|---|
| **Host** | The program that uses angzarr as a library, and hands it all it needs. |
| **Business process** | A process that holds the business logic of one component, or one upcaster, and answers its gRPC service. |
| **Child** | A business process that angzarr launches on the host's machine because the host asked. |
| **Subscriber** | Whoever is connected over gRPC to be sent events as they are recorded: a handler's coordinator, or a client. |

## What the host hands in
| The host gives | angzarr does with it |
|---|---|
| Its components, or the name of each and where its business process is | Gives each a coordinator |
| Open stores | Keeps events and each handler's records; the two may be in different stores |
| A key store, if any component marks a field as sensitive | Seals and opens the marked values; without it the start is refused |
| A connection for the test write, if the host opened the store's connections itself | Finds out that a full store can be written again; without it the start is refused `[proposed]` |
| One bus for each store: the in-process one, which a handler elsewhere hears over gRPC, and a durable broker beside it if need be; and whether the bus keeps its unfinished list at every write | Carries that store's events. The list is written at an orderly stop in any case; at every write, it outlives a crash too. Off unless the host says so, and then on in every process that writes to that store |
| Ways to connect: to a broker, to business processes, and to the coordinators elsewhere: of targets, of handlers that callers wait for, and of every handler that follows an aggregate here | Connects, and connects again when a connection drops. A handler that an aggregate has no connection to cannot confirm that it erased its copies, so every purge that needs its word stays open |
| An outbox around a handler's coordinator, if it wants one | Keeps messages through a crash; without one they are sent directly |
| Tasks to run on, a clock, random numbers, files | Never makes its own. A client library elsewhere is handed its random numbers, for message ids, with its connection |
| A server to answer on, and a check of who may see which stream | Adds its services; asks the check about each stream a client is about to be shown |
| Where alerts, logs and measures go | Sends them there |

What is needed and missing stops the start; what is optional is off until given. If a field is marked, or a wipe declared, and the purge is not included, the
start warns `[proposed]`. The host also ensures what angzarr cannot see: that only one copy of a handler runs, in a release too: the old one is stopped before
the new one starts. An application is built, called and stopped through one type, the **App**. It also loads a stream, handles a command already in its own
type, gives a digest of a state, and works on letters. What lies beneath it is not offered.

## One process, or many
**One coordinator for each component, always.** Embedded, they share a process and nothing else: each has tasks of its own, and reaches another only through
its gRPC service. So one that hangs or is away holds up only its own streams, and what waits for its answer. A crash of the shared process still stops them
all. **Logic that hangs** in the application's own process can be given up on, not ended: it keeps its thread. The event leaves its letter at once, and the
logic is given no more of that stream until the call ends (the bus). A command to such a stream is answered "try again", and starts no second call
`[proposed]`. Many hanging streams can still take every thread, and stop every component; only a restart frees them. What may hang belongs in a child.

**Distributed**, the host is a small program that angzarr supplies, the same for every kind of component. It reads its deployment's settings, the component's
name among them, opens the store and the connections, and hands them to the same library. It learns the kind from the description. Starting and replacing
processes is the deployment platform's work there. Switching between the two changes only what the host hands in. A handler keeps its place if its records
move with it. What differs is what a network brings: time, memory for large messages, and calls that fail.

## Business logic, wherever it is
**Described first.** Logic in another process is asked for its **description** (its kind, name, version, the message types it takes and sends, and the numbers
of their sensitive fields) before it is given work, and again whenever its process comes back. A new release may take or send other types; from then on they
hold. One of another name than the host gave, or of another kind than before, is refused. Until there is a good answer, its coordinator gives it no work,
alerts, and answers a command for it "try again". Without an answer it asks again; after a refused one, when the process comes back.

**What a call says.** With each message comes its stream, its sequence once it has one, the message that caused it, and the time it was recorded or, for a
command or fact, accepted. So the logic needs no clock, and decides the same when asked again. **What a failure means.** A transient is what the logic itself
calls one, or logic that crashed, hung past the host's time, or was not reached, in the same process or another. All else is a bug, an unfit answer included.

**A child** is told one thing, where to listen, and is given work once it says that it is ready, through gRPC's standard health service. One that says "not
ready" is left running, and counts as not reached: for calls, for alerts and for health. One that ends, or misses several health checks in a row, is ended and
launched again, with pauses that grow up to the host's limit, and an alert at each try after a few quick ones. The pauses begin short again once it has stayed
well for as long as the longest pause. One call that hangs does not end a child that still answers its checks. A child sees by the end of its input that its
host is gone, even if the host crashed, and ends itself; one that is wholly blocked does not notice until it goes on.

**An upcaster** is described like a component: the old types it takes, and the one type it makes of each. Each old type must lead, by one path, to one type
the component has now. It is asked only about the types it names, so current events never wait for it.

## Start and stop
**A start** checks that the parts fit, opens itself to calls, and goes on with the streams on the bus's unfinished list. If the last stop was not orderly, it
passes on the bus's warning; two copies that overlap cause a false one, so the warning names both causes `[proposed]`. It waits for no component or store
server: it runs, not ready, tries on, and alerts if it lasts. It looks at every store that is there before it updates any, so a refused one leaves the others
as they were, and fails the start. One that was away and is refused when it comes stops the application; others may be updated by then, and going back needs
their backup. The host learns the reason at the App's end. Parts do not fit if two components have one name, or an aggregate is out of reach.

**A release that changes the tables.** A new copy of the supplied program that finds older tables ends, never ready and asking for no restart. Its message
names the store and both forms, and says that nothing was changed, that the earlier copies go on, and what to do: stop those, make a backup, run the update.
The update is the same program with the same settings, told to update the store and nothing else; it says what it did, and ends, so it cannot be left switched
on `[proposed]`. While the update runs nothing is ready, and callers try again.

**A stop** has the time the host gives. The application is not ready, refuses new calls from outside, ends subscriptions and says so, answers the calls it
has, and lets the bus finish what it can and save its unfinished list, within that time; what its own components send each other still goes through. When the
time is up it cuts off what still runs, and ends its children. A caller cut off sends its command again under the same id.

## Transports
A transport connects, carries, and turns messages to and from bytes. The bus decides everything else.

| | Carries | How |
|---|---|---|
| **In process** | events, commands and facts | handed over as they are |
| **gRPC** | commands and facts, with their answers; a wait for a handler, with its output or error; events to a subscriber | a call to the coordinator of the target or the handler, never through the broker; one open connection for each subscriber |
| **NATS**, a durable broker | events | one lasting consumer for each handler, named by the host, who removes one that will not come back; NATS removes one that is idle too long. The host says how long and how much NATS keeps, never "until all have it", or one missing consumer would block everyone |

**Subscribing.** A subscriber names one stream, one aggregate, or one correlation within an aggregate. It is told when it is connected, and is sent what that
process records there from then on; what came before, it reads (what a handler's coordinator is sent of it is the bus's). Whoever waits to be told and then
reads has everything that process recorded, some of it perhaps twice. If a second process writes to the same store, its events are not sent: a client that
sees a gap reads again, and one that must miss nothing reads now and then. One that falls further behind than the host allows is cut off and told.

**Who may.** Whether a call may be made is checked by the host, in front of angzarr's services. What a subscription, correlation or list will show cannot be
seen from there, so angzarr asks about each stream before it shows it to a client. What the host does not allow is left out, without a word; if the check
fails, the call ends with an error. A handler's coordinator is let in whole, or refused and alerted, so that it misses nothing in silence. A refused
credential is tried again with pauses, like any broken connection `[proposed]`: it may be mended on either side.

**Size.** Between angzarr's own processes, business processes and children included, gRPC carries whatever the store takes. A client outside has a limit of
its own, which angzarr cannot see. If it cannot take an answer, its command stands: it raises its limit, or reads the stream `[proposed]`. An event too large
for the broker, or one that cannot be translated, is announced without its content. A handler's coordinator then reads it through the coordinator that
recorded it. An error too long to carry keeps its name and arguments: the outermost layer shortens its longest text, and the log has it whole. **Other
releases.** Processes are not replaced all at once. So once released, a message format is only added to. A break is a new version beside the old one, for as
long as someone uses it. A process asked for a version it lacks says so: a bug.

## Reading events
A reader is anyone the host lets ask: a client, a subscriber that wants the past, an operator's tool `[proposed]`. The coordinator of an aggregate, or of a
process manager, answers for its own streams, and no others, since only it knows the upcaster: one stream or one correlation, all, or up to a sequence or a
time, in the form the events have now. Who wants several aggregates asks each. The answer may begin with a snapshot. An event that cannot be put in its
present form ends it with an error that names it, after those before it. A list of streams gives the last sequence of each and reads no event.

## Health
A process answers two questions of whatever supervises it, by gRPC's standard health service. A restart asked for in vain would come for ever.

| | *Restart me* | *Send me no calls* |
|---|---|---|
| A store is lost until a restart; a write of our own never ends | yes | only if no other store can be used |
| None of its stores can be used: full, away, damaged, or held by another process | no | yes |
| Not yet started; stopping | no | yes |
| The business logic of none of its components can be reached | no | yes |
| Only some stores or components cannot be used, so only calls that need those fail; an upcaster is away; a handler is behind, suspended or disconnected, or has letters; a busy store | no | no |

## Decisions
| Chosen | Refused | Why |
|---|---|---|
| A missing component does not stop the start | The whole application waits or fails | One part in trouble must not stop the others. The cost: only readiness and alerts show it. |
| An application starts while its store server is away | Fail the start | Recovery would depend on whatever supervises it. The cost: a wrong address looks like a slow server. |
| Ready while at least one store can be used | Not ready if any of them fails | One full disk would stop unrelated work. The cost: a load balancer keeps sending calls that must be answered "try again". |
| A child is launched again without limit | Give up after some tries | It would stay down after the cause has passed. The cost: alerts until someone acts. |
| Components always run on tasks | Run them inside the caller's own call as well | Two ways of running behave differently. The cost: the host must supply something to run tasks on. |
| One way in, the App | Offer the parts beneath it too | Each part offered would have to stay as it is `[inferred]`. |
| Subscribing shows only what is new, and one too far behind is cut off | Start from a place the subscriber names; switch it back to reading the past | Everyone reconnecting would load the past at once, and angzarr would keep each one's place. The cost: each client joins what it reads to what it is sent, and spots repeats and gaps. |
| One component for each business process | Several in one | One that fails or is replaced takes no other with it. The cost: more processes. |
| gRPC between angzarr's processes carries whatever the store takes | A largest size set by the host; a separate store for large contents | What was recorded could otherwise not be handled elsewhere, and a move to another process could break an application. The event store already has the content. The cost: such a message is held whole in memory at both ends. |

## Relies on
- **Bus**: when a broker is told "done", and connecting again ("Transports", BUS-FEED-003, BUS-RUN-003); what it finishes and marks in a stop (BUS-RUN-002); what a failure leaves ("A failure", BUS-STUCK-002, -003); a call given up; the unfinished list and the warnings ("An orderly stop", "Through a crash too", BUS-RUN-004); whom a caller waits for ("A caller who waits", BUS-CALL-001, -002).
- **Aggregates**: a repeat is known by its id ("Repeats and conflicts", AGG-REPEAT-001); which snapshot is fit, and one event for one ("State, snapshots and old events", AGG-STATE-002).
- **Handlers**: a wipe, an end and a shred are given to business logic ("Wipes, ends and shreds"); an alias is for one process until a projector runs distributed `[proposed]` ("A new name, and the alias", HANDLER-NAME-001).
- **Store**: which stores are refused, who starts an update, a server that comes back ("A store from another release", STORE-OPEN-002); kinds of failure (STORE-FAIL-001, -002).
- **Management**: its calls come in through the same server ("How a call arrives"). **Purge**: what is included for it, and whom it waits for. **Sealing**: what waits while the key store is away; values are in the clear on the link to a business process, so the host secures it; a reader of events sees none (SEAL-VALUE-002).
- **Code generation**: descriptions, message ids, the services, and the small program around logic in another language.
