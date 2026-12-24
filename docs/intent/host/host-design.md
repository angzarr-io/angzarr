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
| **Host** | The program that uses angzarr as a library, and hands it all it needs: the application's own, or the one that angzarr supplies. |
| **Business process** | A process that holds the business logic of one component, or one upcaster, and answers its gRPC service. |
| **Child** | A business process that angzarr launches on the host's machine because the host asked. |
| **Subscriber** | Whoever is connected over gRPC to be sent events as they are recorded: a handler's coordinator, or a client. |

## What the host hands in
| The host gives | angzarr does with it |
|---|---|
| Its components, or the name of each and where its business process is | Gives each a coordinator |
| Open stores | Keeps events and each handler's records; the two may be in different stores |
| A key store, if any component marks a field as sensitive | Encrypts and opens the marked values; without it the start is refused. Only the coordinator of the shreds needs the right to destroy a key |
| A connection for the test write, if the host opened the store's connections itself | Finds out that a full store can be written again; without it the start is refused `[proposed]` |
| One bus for each store: the in-process one, which a handler elsewhere hears over gRPC, and a durable broker beside it if need be; whether the bus keeps its unfinished list at every write; and the age at which it puts letters of transients back, if any | Carries that store's events. The list is written at an orderly stop in any case; at every write, it outlives a crash too. Off unless the host says so, and then on in every process that writes to that store |
| Ways to connect: to a broker, to business processes, and to the coordinators elsewhere: of targets, of handlers that callers wait for, of the aggregates followed here, and of those who send sensitive values here. TLS wherever real values cross a network: from a client to a coordinator, from there to its business process, and from a projector's coordinator to whoever looks something up | Connects, and connects again when a connection drops. Sensitive values are fetched from the coordinator that stored them. With no connection to a sender, its message leaves a letter, to be replayed |
| An outbox around a handler's coordinator, if it wants one | Keeps messages through a crash; without one they are sent directly |
| Tasks to run on, a clock with its timer, random numbers, files | Never makes its own. A client library elsewhere is handed its random numbers, for command ids, with its connection |
| A server to answer on, and a check of who may see which stream, delete, shred, ask whether something is shredded or deleted, and fetch sensitive values: whoever may fetch can open every value whose name he has | Adds its services; asks the check about each stream a client is about to be shown |
| Where alerts, logs and measures go | Sends them there |

What is needed and missing stops the start; what is optional is off until given. If a component marks a field, the App adds *Shreds*, the aggregate of the
shreds, by itself; distributed it is one more component. The host keeps it while a store holds sensitive values `[proposed]`. The host also ensures that only
one copy of a handler runs, in a release too: the old one stops first. An application is built, called and stopped through one type, the **App**. It also
takes a command as an object, loads a stream, gives a digest of a state, works on letters, and says whether something is shredded or deleted.

## One process, or many
**One coordinator for each component, always.** In one program they share a process and nothing else: each has tasks of its own, and calls another only by its
gRPC service, without the network. One that hangs or is away holds up only its own streams, and what waits for it; a crash stops all. **Logic that hangs**
inside the program can be given up on, not ended. The event leaves its letter at once; the logic is given no more of that stream until the call ends (the
bus), and a command to it is answered "try again" `[proposed]`. Each such call keeps a thread, and many can take them all: what may hang belongs in a child.

**Embedded, in any language.** One application may mix Rust components inside the program with children in any language, and no logic can tell. **Between Rust
components** a message is the object it is, shared and read only: not encoded for the hand-over, not decoded by each receiver. An event is encoded once, to be
stored; one that comes from the store is decoded once. Both sides must use the same generated type `[inferred]`. A handler still reads from its position (the
bus): it is given the objects just stored, while they are in memory, else the store's `[proposed]`. A child is sent bytes; an old form is translated first.

**One shell, driven in two ways.** The App is the one Rust shell around all components. A Rust application drives it in code, with its own components inside
and children beside them. For whoever writes no Rust, **the supplied program** drives the same shell from a file: the store, the bus, the key store, where to
listen, the coordinators elsewhere, and for each component the command that launches its business process, or its address. *Shreds* and the scheduler are in
the program; the file switches the scheduler on. Code can say all that the file can; it may also read the file and add components `[proposed]`. With the file
alone, Rust logic is a child, stores, brokers and key stores are those built in, and whoever may call may see and do all `[proposed]`.

**Local or distributed.** One component in the file is the **distributed** form, all of an application's the **local** one: one store, SQLite usually, the
in-process bus, and children. Only the values differ. A person or a service manager starts the local program like any other; its users are ordinary clients
over local gRPC. Its socket, like a child's, is in a directory that only its user can enter. Both need a machine with Unix sockets `[proposed]`.

**Moving between the two** changes only what the host hands in. A handler keeps its place if its records move with it. A network brings delay and calls that
fail. There the deployment platform starts and replaces processes. Whoever sets it up has logic in its own container stopped after its coordinator.

## Business logic, wherever it is
**Described first.** Logic in another process is asked for its **description** (its kind, name, version, the message types it takes and sends, and their
sensitive fields, by number, or by path inside another message) before it is given work, and again whenever it comes back. What a new release says holds from
then on; another name than the host gave, or kind than before, is refused until it comes back. Until its answer is good, its coordinator gives it no work,
alerts, answers its commands "try again", and asks again.

**What a call says.** With each message comes its stream, its correlation if it has one, its sequence once it has one, the message that caused it, and the
time it was recorded or, for a command or fact, accepted. So it needs no clock, and decides the same when asked again. **What a failure means.** A transient
is what the logic calls one, or a crash, a hang past the host's time, or logic not reached, anywhere. All else, an unfit answer too, is a bug.

**A child** is told one thing, where to listen, and is given work once it says that it is ready, through gRPC's standard health service. One that says "not
ready" is left running, and counts as not reached: for calls, for alerts and for health. One that ends, or misses several health checks in a row, is ended and
launched again, with pauses that grow up to the host's limit, short again once it has stayed well for as long as the longest, and an alert at each try after a
few quick ones. A hanging call does not end one that answers its checks. When its input ends, its host is gone, and it ends too, unless wholly blocked.

**An upcaster** is described like a component: the old types it takes, and the one type it makes of each. Each old type must lead, by one path, to one type
the component has now. It is asked only about the types it names, so current events never wait for it.

## Start and stop
**A start** checks that the parts fit, opens itself to calls, and goes on with the streams on the bus's unfinished list. If the last stop was not orderly, it
passes on the bus's warning; two copies that overlap cause a false one, so the warning names both causes `[proposed]`. It waits for no component or store
server: it tries on, and alerts if it lasts. It looks at every store that is there before it updates any, so a refused one fails the start and changes
nothing. One refused later, when it comes, stops the application; others may be updated by then, and going back needs their backup. The host learns the reason
at the App's end. Parts do not fit if two components have one name, or an aggregate is out of reach.

**A release that changes the tables.** A new copy of the supplied program that finds older tables ends, never ready and asking for no restart. Its message
names the store and both forms, and says that nothing was changed and what to do: stop the earlier copies, make a backup, run the update. The update is the
same program with the same settings, told to update the store and nothing else; it says what it did, and ends `[proposed]`. Meanwhile callers try again.

**A stop** has the time the host gives. The scheduler's clock ends first. The application is not ready, refuses new calls from outside, ends subscriptions and
says so, answers the calls it has, and lets the bus finish what it can and save its unfinished list, within that time; what its own components send each other
still goes through. When the time is up it cuts off what still runs, and ends its children. A caller cut off sends its command again under the same id.

## Transports
A transport connects, carries, and turns messages to and from bytes. The bus decides everything else.

| | Carries | How |
|---|---|---|
| **In process** | events, commands and facts | handed over as objects between Rust components |
| **gRPC** | commands, facts and deletes, with their answers; sensitive values, encrypted; a wait for a handler, with its output or error; events to a subscriber | a call to the coordinator of the target, the handler or the store with the values, never through the broker; one open connection for each subscriber |
| **NATS**, a durable broker | events | one lasting consumer for each handler, named by the host, who removes one that will not come back; NATS removes one that is idle too long. The host says how long and how much NATS keeps, never "until all have it", or one missing consumer would block everyone |

**Subscribing.** A subscriber names one stream, one aggregate, or one correlation within an aggregate. It is told when it is connected, and is sent what that
process records there from then on; what came before, it reads (what a handler's coordinator is sent of it is the bus's). Whoever waits to be told and then
reads has everything that process recorded, some of it perhaps twice. Events that a second process writes to the store are not sent: who sees a gap reads
again, and who must miss nothing reads now and then. One that falls further behind than the host allows is cut off and told.

**Who may.** Whether a call may be made is checked by the host, in front of angzarr's services. What a subscription, correlation or list will show cannot be
seen there, so angzarr asks about each stream before showing it to a client. What is not allowed is left out, without a word; if the check fails, so does the
call. A handler's coordinator is let in whole, or refused with an alert. A refused credential is tried again like a broken connection `[proposed]`.

**Size.** Between angzarr's own processes, business processes and children included, gRPC carries whatever the store takes. A client outside has a limit of
its own, which angzarr cannot see. If an answer is too large for it, its command stands: it raises the limit, or reads the stream `[proposed]`. An event too
large for the broker, or one that cannot be translated, is announced without its content. A handler's coordinator then reads it through the coordinator that
recorded it. An error too long to carry keeps its name and arguments, the longest text cut by the outermost layer; the log has it whole. **Other releases.**
Processes are not replaced all at once, so a released message format is only added to; a break is a new version beside the old. Whoever lacks a version says
so.

## Reading events
A reader is anyone the host lets ask: a client, a subscriber that wants the past, an operator's tool `[proposed]`. The coordinator of an aggregate, or of a
process manager, answers for its own streams, and no others, since only it knows the upcaster: one stream or one correlation, all, or up to a sequence or a
time, in the form the events have now. Who wants several aggregates asks each. The answer may begin with a snapshot. An event that cannot be put in its
present form ends it with an error that names it, after those before it. A list of streams gives the last sequence of each and reads no event.

## Health
A process answers two questions of whatever supervises it, by gRPC's standard health service. A restart asked for in vain would come for ever. Sensitive
values are fetched all the same, whenever the store can be read: a deployment must route that call even to a process that asks for no calls.

| | *Restart me* | *Send me no calls* |
|---|---|---|
| A store is lost until a restart; a write of our own never ends | yes | only if no other store can be used |
| None of its stores can be used: full, away, damaged, or held by another process | no | yes |
| Not yet started; stopping | no | yes |
| The business logic of none of its components can be reached | no | yes |
| Only some stores or components, or the key store, cannot be used, so only calls that need those fail; an upcaster is away; a handler is behind, suspended or disconnected, or has letters; a busy store | no | no |

## Decisions
| Chosen | Refused | Why |
|---|---|---|
| A component or a store server that is away does not stop the start | The application waits or fails | One part in trouble must not stop the others, and recovery would depend on whatever supervises it. The cost: only readiness and alerts show it, and a wrong address looks like a slow server. |
| A ready-made program, with one form of file for one component or all | A binding of angzarr inside each language; a file of its own for the local form | One program serves every language, and an application moves without a new file to learn. The cost: it is built for each platform, and there are at least two processes. |
| Ready while at least one store can be used | Not ready if any of them fails | One full disk would stop unrelated work. The cost: a load balancer keeps sending calls that must be answered "try again". |
| A child is launched again without limit | Give up after some tries | It would stay down after the cause has passed. The cost: alerts until someone acts. |
| Components always run on tasks | Run them inside the caller's own call as well | Two ways of running behave differently. The cost: the host must supply something to run tasks on. |
| One way in, the App | Offer the parts beneath it too | Each part offered would have to stay as it is `[inferred]`. |
| Subscribing shows only what is new, and one too far behind is cut off | Start from a place the subscriber names; switch it back to reading the past | Everyone reconnecting would load the past at once, and angzarr would keep each one's place. The cost: each client joins what it reads to what it is sent, and spots repeats and gaps. |
| One component for each business process | Several in one | One that fails or is replaced takes no other with it. The cost: more processes. |
| gRPC between angzarr's processes carries whatever the store takes | A largest size set by the host; a separate store for large contents | What was recorded could otherwise not be handled elsewhere, and a move to another process could break an application. The event store already has the content. The cost: such a message is held whole in memory at both ends. |

## Relies on
- **Bus**: when a broker is told "done", and connecting again ("Transports", BUS-FEED-003, BUS-RUN-003); what it finishes and marks in a stop (BUS-RUN-002); what a failure leaves ("A failure", BUS-STUCK-002, -003); a call given up; how a handler reads ("A turn"); the unfinished list and the warnings ("An orderly stop", "Through a crash too", BUS-RUN-004); whom a caller waits for ("A caller who waits", BUS-CALL-001, -002).
- **Aggregates**: the id of a fact, and that a repeat is known by its id ("Repeats and conflicts", AGG-REPEAT-001); which snapshot is fit, and one event for one ("State, snapshots and old events", AGG-STATE-002).
- **Handlers**: a delete, an end and a shred are given to business logic ("Deletes, ends and shreds"); an alias is for one process until a projector runs distributed `[proposed]` ("A new name, and the alias", HANDLER-NAME-001).
- **Store**: which stores are refused, who starts an update, a server that comes back ("A store from another release", STORE-OPEN-002); kinds of failure (STORE-FAIL-001, -002).
- **Management**: its calls come in through the same server ("How a call arrives"). **Sealing**: how values are fetched, and what waits meanwhile ("The claim check", SEAL-FETCH-001); the aggregate of the shreds ("The shred", SEAL-SHRED-001, -006); a reader of events sees no value (SEAL-VALUE-002). **Scheduler**: what it is handed ("Where it runs").
- **Code generation**: descriptions, command ids, the services, and the small program around logic in another language.
