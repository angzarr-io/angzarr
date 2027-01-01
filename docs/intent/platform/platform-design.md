---
parent: high-level-design
prefix: PLATFORM
---
# Platform and transports

## Purpose
How an application is put together, started and stopped; how business logic is reached; what carries messages; how recorded events are read; and what a process tells its supervisor.

It does **not** decide order, retry or what follows a failure (the bus). An ingester's coordinator, which takes in what an outside feed brings, runs in the application's own process, or beside the ingester's program as a sidecar. The words stand in the [high-level design](../../high-level-design.md). The rules are in the feature files, as `@PLATFORM-...`, those of health as `@PLATFORM-HEALTH-...`. What `[proposed]`, `[open]`, `[inferred]` and *(planned)* mean stands there too.

## More words
| Word | Meaning here |
|---|---|
| **Platform** | Whatever an application runs on: one host, a Kubernetes cluster, or potentially a service such as Cloud Run or Lambda. It acts through **the program**. |
| **The program** | What uses angzarr as a library and hands it all that the platform offers ([inversion of control](../../prior-art.md#inversion-of-control)): the application's own, or the one that angzarr supplies. "The platform gives" or "sets" something means that it comes in through this program. |
| **Business process** | A process that holds the business logic of one component, or of one upcaster, and answers its gRPC service. One for each, so that one that fails takes no other with it. |
| **Child** | A business process that angzarr launches on its own machine because the program asked (a [plugin process](../../prior-art.md#plugin-process)). |
| **Subscriber** | Whoever is connected over gRPC to be sent events as they are recorded: a handler's coordinator, or a client. |

## What the platform hands in
| The platform gives | angzarr does with it |
|---|---|
| Its components: the logic itself, or a name and where the business process is | Gives each a coordinator |
| Open stores, and a means to back one up if wanted | Keeps events and each handler's records, which may be in different stores |
| A key store, if a component marks a field as sensitive *(planned)* | Encrypts and opens the marked values. Without it only what holds such a value waits, with an alert |
| One bus for each store: the in-process one, which a handler elsewhere hears over gRPC, and a durable broker beside it if need be | Carries that store's events |
| The bus's options: the age at which dead letters of transients are put back; how many streams of a handler may be stopped by permanent failures or crashes before it is suspended | No age is set unless the platform sets one; the number is 128 |
| How many hops a message may be from the beginning of its chain: 100 unless the platform says otherwise, one number for the whole application | Sends none that is further, and the event that led to it goes on the DLQ |
| A start time, for one policy or reactor by its name, that is not to act on older history: a fixed date, the same at every start | Gives it nothing that is older. For any other name, a projector's too, the App does not start. In angzarr.yaml it is `handle_from` in the component's entry, in Kubernetes `handleFrom` in the chart `[proposed]`; without one, a reactor that is added to an application with a history acts on all of it |
| How many streams a policy, a projector or a reactor works on at once, for one of them by its name: 8 unless the platform says otherwise, in each copy | Works on so many, one event of each. For any other component, or for zero, the App does not start |
| Connections: to a broker, to business processes, and to the coordinators elsewhere of targets, of the aggregates followed here, of senders of sensitive values *(planned)*, and of handlers that callers wait for *(planned)* | Connects again when one drops. Without one to its sender, a message with sensitive values *(planned)* cannot be recorded, and the event that led to it goes on the DLQ |
| A publisher, for a projector that publishes *(planned)* | Hands it what is to be published |
| The address of the admin application, if there is one *(planned)* | Makes each component known to it |
| Tasks to run on, random numbers, files | Never makes its own. |
| The time: what time it is, how long something took, and a wait | Reads no other clock and starts no other timer. Without it an App does not start |
| How long business logic may take: 30 seconds unless the platform says otherwise, for everything or for one component; it can be switched off, and zero is refused | Gives up a call that takes longer |
| How long a coordinator elsewhere may take to answer a command or a fact: 30 seconds unless the platform says otherwise, for each one; zero is refused | Gives up the call, as a transient |
| How long a call of a generated client in Rust may take: 30 seconds unless the platform says otherwise, for one client or for one call; zero is refused | Gives up the call: whether it was recorded is not known, and the same id sent again tells |
| How many calls from outside an aggregate has under way at once: 256 unless the platform says otherwise `[proposed]` | Answers a further one "busy", at once. An event whose message is answered so waits (Bus) |
| A server to answer on, or two, so that management is apart; and a check of who may see which stream, which the ready-made coordinator does not have yet *(planned)* | Adds its services, and asks the check about each stream that a client is about to be shown |
| Whether business messages are written as protobuf, as JSON or by a serializer of the platform's own; protobuf if it says nothing *(planned)* | Turns them into bytes and back that way, and keeps the format's name beside them |
| How soon a machine that vanished is noticed: about a minute unless the platform says otherwise `[proposed]` | Pings a business process elsewhere while it waits for its answer. That process must permit pings that often, so the platform sets both |
| Where alerts and logs go, and an [OpenTelemetry](../../prior-art.md#opentelemetry) meter for the measures (Management) | Sends them there. The rules by which Prometheus calls somebody are no part of an application's installation (Management, *Alert rules for Prometheus*) |
| Who listens to traces, and a port that gives the present trace as text and goes on from such a text. One for OpenTelemetry comes with angzarr, as a cargo feature that is off until chosen | Tells when each step begins and ends (Management, *Traces*). Without it nothing is traced, and nothing else changes |

**Settings** may stand in a file, `angzarr.yaml`, and in environment variables ([the twelve-factor app](https://12factor.net/config)); a variable goes before the file, and the file before the default. The program reads both and hands them over, since angzarr never looks at the environment. A variable's name is made from the key: `store.path` is `ANGZARR_STORE_PATH`, and `dir` of the component `gift-card` is `ANGZARR_COMPONENTS_GIFT_CARD_DIR`. No file is needed, and in a pod there is none. A variable adds and removes no component. One that its setting cannot take stops the start, whether it is found when it is read or when it is used, and the error names it but not what it held; one that names no setting is only warned of, since Kubernetes adds such by itself. An empty variable is not set. `[proposed]`: a list is written as in the file, in one line; a relative path counts from the file's folder, also where there is no file; a child does not inherit the variables that a setting was taken from; what the program says in code goes before both. How to use it: [Settings of an application](../../embedded/configuration.md).

**One time for everything.** What is recorded, every pause, every limit and the scheduler's clock read the one time that the platform gives, so a test moves all of them by hand. What time it is follows the computer's clock, also when somebody sets it or the computer has slept. How long something took comes from a second reading, which never jumps; else a component in good health could be taken for dead after a sleep. The recorded time of a stream never goes back: an event is recorded at its stream's last time if the clock says something earlier. So after a clock that was an hour ahead is corrected, such a stream's time stands still for up to an hour, and a deadline worked out from it is late by as much `[proposed]`. The system's clock is ready made, and takes one short expression to hand in. Only a test inside the program can do that. One in another language, which starts the supplied program *(planned)*, sends the alarm's own fact instead, for no service moves the program's clock: whoever reached it could move it for a real application too.

Whatever is needed and missing stops the start, but for a key store; what is optional is off until given, but for the limits in the table, which have a default. Each part names further settings of its own, such as how often something is tried (Bus) or a snapshot taken (Aggregates).

**The App** is the one type through which an application is built, called and stopped. It also loads a stream, gives a digest of a state, and offers every look and act of Management. What lies beneath it is not offered.

***Shreds*** *(planned)*, the small aggregate that records shreds (Sealing), is added by the App if a component marks a field, in the store that the platform gives it, unless the platform names where it is `[proposed]`. Distributed, the platform always names it, and it is one of the aggregates followed. It is kept for as long as a store holds sensitive values `[proposed]`.

**Two things are the platform's to ensure**, since angzarr cannot see them. A reactor that owns something only one may hold, such as a device, has one copy only, in a release too: its host holds a lock, or stops the old one before it starts the new. And real values cross a network only under TLS: from a client to a coordinator, from a coordinator to its business process, and from a projector's coordinator to whoever looks something up.

## Which platforms fit
**A coordinator needs two things of its platform** `[proposed]`:
- it is kept running between calls, since it works on what waits, and listens for events, when nobody calls it;
- it is told before it is stopped, and given time to finish.

**Several copies** of a policy, a projector or a reactor may run, and share its events (Bus, "How it works"), if its records are in a shared database that all of them reach. What they share is brought by a broker, or saved by one of them: of that the others hear only if it leaves it behind, and then take it up by themselves (Bus, *The outbox*). Several copies of an aggregate on one shared database may run too, since a write that lost a race is decided again `[proposed]`. On Kubernetes such a component is a Deployment, with as many replicas as wanted, and a release may start the new copy before the old one stops. If the new release reads an aggregate more, restart a new copy once the old ones are gone, if an old one connected again meanwhile (Bus, *Transports*). A SQLite file is not shared between pods, so a component that keeps its records in one has one copy.

One host can give both, and so can a Kubernetes cluster. A service that freezes a process between calls, as Lambda does unless its instances are managed, gives neither, so a coordinator cannot run there as designed. A Cloud Run service can be kept running, and is told ten seconds before a stop. **Business logic** needs less: it only answers gRPC calls, so it can run wherever those reach it. Running coordinators on a platform that stops them between calls is `[open]`, and nothing is designed for it.

## One process, or many
**Each component has a coordinator of its own, always.** In one program the coordinators share a process and nothing else: each has its own tasks, and calls another only by its gRPC service, without the network ([location transparency](../../prior-art.md#location-transparency)). So a component that hangs or is away holds up only the streams it was working on, and whoever waits for its answer. Logic that hangs inside the program is given up on at its limit. If it only waits, it is ended there. If it blocks its thread, it cannot be ended: it keeps the thread, and nothing more of its stream is given to the logic until it ends. Commands of one stream that were under way together can each keep one, and many such streams can take them all. What may hang belongs in a child.

**angzarr stays up when a component goes down**, in each form by another means:

| Form | What a crash of the business logic ends | How it comes back |
|---|---|---|
| Pods | Its own program. The coordinator is another program, and runs on. | Kubernetes starts that container again, and no other |
| One application with children | That child. The application and its other components run on. | The application launches the child again, at once if it ended by itself; one that stays unhealthy is so far given up after three starts, with an alert (Decisions) |
| All in one program | The one call: a panic is caught, and is that call's failure. | There is nothing to start again |

In the last form nothing stands between the logic and angzarr. Logic that ends the whole program ends every component in it, and so does any panic where the application's own Cargo profile says `panic = "abort"`. The event that did it is given again at each start, with no dead letter, until a corrected release.

**What does not go on meanwhile** is what depends on that component's answer. Commands and facts to an aggregate that is away are answered UNAVAILABLE, and may be sent again. An event waits if its handler is away, or the target of its message, and so do the later events of its stream; no try is counted for that time, and it goes on by itself afterwards. An event that crashes the logic each time is no outage: the coordinator, where it is not in the program that ended, keeps the count while the logic is away, and after the few tries the event is a dead letter (Bus).

**Any language** (Rust now, the others *(planned)*). One application may mix Rust components inside the program with children in any language, which are sent bytes. The logic cannot tell the difference.

**Between Rust components** a message is handed over as the object it is, shared and read only, so an event just stored was encoded once, for the store. An event that comes from the store is decoded once for each reading. Both sides must use the same generated type.

**One shell, driven in two ways.** The App is the one Rust shell around all components.
- **In code**, by a Rust application, with its own components inside and children beside them.
- **From a file**, by **the supplied program**, `angzarr-app`, for whoever writes no Rust. The file names what the table above asks for, and for each component the command that launches its business process, or *(planned)* its address. The scheduler is built in, and the file switches it on; *shreds* are to be *(planned)*.

**The supplied program is installed** *(planned)* with an author's own tools, and he needs no Rust: for Python it is the package `angzarr-app` on PyPI, a finished program for Linux and macOS, Intel and Arm. An image may follow. A name in the file is the component's own, the one that it was declared under or that the program gave it, or the application does not start.

Code can say whatever the file can, and may read the file and add its own components `[proposed]`. A file cannot bring code. So Rust logic takes part as a child; stores and brokers are those built in; which publishers and key stores are is `[open]`; and there is no check of who calls, only two ports.

**The supplied program answers its callers on two ports.** Whoever reaches a port may use all that it offers, so the platform decides who reaches which: by the network's rules, or a gateway.

| Port | Offers | For `[proposed]` |
|---|---|---|
| **Ordinary calls** | commands and facts; reading and subscribing; waiting for handlers (between programs *(planned)*); between coordinators, a handler's delete, which names the handler and the event that led to it | clients, and other coordinators |
| **Management** | every look and act of Management, ending or deleting a stream included, and shredding *(planned)*; and, between coordinators, the fetching of sensitive values *(planned)* | operators, programs that delete or shred, the admin application, and other coordinators; not ordinary clients |

**Who is reached.** Once an application's port for ordinary calls is set, a client reaches every aggregate behind it that does not say `expose: none`, with facts as with commands. Either port may be opened on any address. The program warns of both at each start: nothing is encrypted, and nobody is asked who he is. The cost: an aggregate that is added later is reachable until somebody keeps it back.

**Local or distributed.** One program that holds all of an application's components is the local form: one store, usually SQLite, the in-process bus, and children. The supplied program for it, with its file, is *(planned)*. It is started like any other program, and its users are clients over local gRPC. Its two ports are two sockets, so that both forms are alike `[proposed]`. Like a child's, they are in a directory that only its user can enter, so the machine must have Unix sockets `[proposed]`. On Windows, whoever writes a part in another language works in WSL: a part in a process of its own is reached by such a socket, and Windows itself would need a second way. That is built only if a real need arises. The distributed form is built: one coordinator beside one business process, in a program of its own; the scheduler's few components are a program too (Scheduler, *Where it runs*). It has no file; the environment alone tells it where things are.

### The coordinator of one component
`angzarr-coordinator` is the supplied program's distributed form `[proposed]`, as far as it is built.

**What it is told.** Environment variables say where the business process, the database and the broker are, and every other has a default; the table is in `crates/angzarr-coordinator-app/src/settings.rs`, and the chart sets them. It asks the process what it is, so nothing names the component or its kind. It finds another aggregate's coordinator by the aggregate's name. On a broker the application has a name, which the Helm chart makes from its namespace and its release, so that no two installations share a queue; another can be given, and begins with empty queues.

**An application has one Postgres database**, and in it each component's coordinator has a schema of its own, whose name it is told beside the address; `migrate` makes the schema with the tables. The Helm chart names it as the component is named, and takes one address for the whole application. A component can be given an address of its own, for another database or another login. Two installations need two databases: in one, components of the same name would share their tables. Not a schema named after the installation too: with a namespace, a release and a component in it the name can be longer than Postgres takes, and an application that is installed anew under another release name would not find its events.

**A connection pooler** may stand between the components and Postgres (STORE-POOL-001). It is tested with PgBouncer, lending its connections by session or by transaction; other poolers are not tested. Each transaction says its component's schema as it begins, and a single read is a short transaction for that. So whichever connection it is given, it reaches its component's own tables, and leaves nothing there for the next program. The cost, with a pooler or without: a single read takes one more trip to the database. Three things are left to the operator:
- **Statements kept apart.** A pooler that lends by transaction must not mix up the statements that its programs have prepared: one component's could run with another's values. PgBouncer keeps them apart by itself from 1.24 on, and from 1.21 on with `max_prepared_statements` above 0. A program that finds it otherwise does not start, and says what to set. The check is very likely to find it, not certain; a statement that collides later fails with the same words. Not statements that are never prepared ahead: each would take a trip more, for everybody.
- **Enough connections.** A pooler that lends by session needs as many connections to Postgres as all coordinators' pools together, for each keeps those that it has; with fewer, calls wait and fail.
- **The schema named on its own**, as the chart does it, and not within the address: a pooler loses what a connection is told as it begins.

**Its tables** are updated by a run for that alone, `migrate`, which the Helm chart does at the first installation, and at an upgrade when told to. An update interrupts the component: its old copies are refused by the newer tables, and restart until the new ones take their place. `helm rollback` does not undo an update, so going back takes a backup of the database too. A handler's store that is restored, or moved by an export and import, while a compensation was on its way has lost the note of it: if the event comes from the broker once more, the refused command is sent again and may be accepted, beside its compensation (Handlers).

**From start to stop.** Its ports are open from the start, for Kubernetes starts the business process only once the coordinator is alive; until the component is there a caller is told to send again. `drain`, run by the hook before a stop, has it finish its work while the business process still answers. The business process's own hook waits for that end at a third port, which answers nothing else. What only a new start takes, a policy that comes back with other inputs or outputs, ends it, and the platform starts it anew.

**It comes as two images.** The ordinary one refuses every delete, and does not start a component that declares that it sends them. `angzarr-coordinator-delete` deletes streams for good. With that one, whoever may send an aggregate commands can delete its streams too, for a handler's delete goes where its commands go.

**What it does not have yet** *(planned)*: a wait for a handler, which it refuses, since the handler is in another program; and a choice of the tries and their pauses, of when a handler is suspended, of dead letters that go back by themselves, of snapshots, calls at once and hops, of how long an ingester knows an id, or of memory for states, each of which has its default.

### From one form to the other
**Moving between the two** *(planned)* changes only what the platform hands in. A store moves whole, and a handler keeps its position if its records move too. A broker that is new after the move is sent only what is recorded from then on; handlers read what is older from the source. A library that exports a store and imports it (`angzarr-store-transfer`) is there; a move to Postgres is not tested. Distributed, the platform starts and replaces processes. Whoever sets it up has logic in a container of its own stopped after its coordinator, which needs it to finish.

## Business logic, wherever it is
**Described first.** Logic in another process is asked for its **description** before it is given work: its kind, name and version, the commands and facts it takes or the aggregates it follows, the message types it sends, and which fields are sensitive. It is asked again whenever its process comes back, since a new release may say something else. Another name than the platform gave, or another kind than before, is refused. Until there is a good description, the coordinator gives the logic no work, alerts, and answers its commands "try again". A process that something else runs, as Kubernetes does, is never started or stopped by its coordinator, which asks again with growing pauses and alerts once the quick tries are spent `[proposed]`. A policy, a projector or a reactor that comes back following other aggregates, or a reactor that says otherwise whether its acts may be repeated, is refused with an alert too, and is taken when its coordinator starts anew `[proposed]`.

**A business program of its own** `[proposed]` serves one component, an aggregate, a policy, a projector or a reactor. Its author's `main` names the component, hands in the place that the platform chose, and when to stop; the rest has a default. The place is the absolute path of a socket, or an IP address with a port: a program listens on its own machine, so it takes no host name. Its coordinator may be given one, and looks it up at each dial. It ends when it is told to, by SIGTERM or Ctrl-C, never because its input ends, which a container's has from the start; it lets the calls under way end, for 20 seconds unless the author says otherwise. Whoever serves an address lets in everyone who reaches it. It never cuts a connection for its age, since its coordinator would be out of service until it had asked again. An upcaster is served in the same way, from a program of its own beside its component's; an aggregate that brings its upcaster within its own program is refused.

**An ingester's program** `[proposed]` is served in the same way, and answers there only for what it is and that it is alive: angzarr calls nothing else of it. It calls its coordinator, on a second socket in the pod, `ANGZARR_COORDINATOR_SOCKET`, by the same generated client as in one program. No port offers that, so nobody but the pod's own program can hand facts in. A call that comes before the coordinator knows its component waits. Its pod needs no broker: its facts go to the aggregates' pods by gRPC, and are recorded while the broker is away. **That it is alive does not say that it reads its source.** angzarr cannot tell a reader that stands still from a source with nothing new, so the author lets his program end when one of its tasks does, and watches the source's lag. How it stops, and what two copies do, is in the specification's `ingesters.md`.

**What a call says.** With each message comes its stream, its sequence once it has one, its correlation if it has one, the message that caused it, and the time when it was recorded or, for a command or fact, accepted. A command that came without a correlation has its own id as one. So the logic needs no clock, and decides the same when it is asked again.

**One stream for each thing.** A business process is called by one gRPC stream for each thing that it handles: opened, the thing sent, answered, closed. To decide a command, an aggregate is sent its history event by event, beginning with a snapshot if there is one, and then the command. So no history is too large. The logic keeps nothing between two, and an author's function is the same as inside the program. A stream that breaks off before its proper close is a crash of the logic, one try (Bus), and a history that came in part is thrown away whole. Logic to which nothing could be sent is not reached, and no try is counted. A machine that vanished closes nothing. gRPC's pings find it after about a minute `[proposed]`.

**What a failure means.** A transient is what the logic itself calls one, or a crash, a hang past the platform's time, or, for a client's command or fact, logic that could not be reached. An event whose handler's logic, or whose message's target, could not be given it has not failed, and waits without a dead letter (Bus). All else is permanent, an answer that is not fit to be recorded included.

**A child** is told where to listen, and is given work once it says that it is ready, by [gRPC's standard health service](../../prior-art.md#grpc-health). While it says "not ready" it is left running and counts as not reached. If it ends, or misses several health checks in a row, it is ended and launched again. If only the connection to it closes, as HTTP/2 closes one after many calls that ran out of time, the same child is connected to again, given work once it answers for its health, and no restart is counted. The pauses between tries grow up to the platform's limit, and begin short again once it has stayed well for as long as the longest; after a few quick tries each one alerts. A single call that hangs does not end a child that still answers its checks. The end of its input tells a child that the program is gone, and it ends too, unless it is wholly blocked.

**A process that something else runs** `[proposed]`, as in Kubernetes, is asked the same by its coordinator, whose connection to it stays open though it hangs. While it does not answer, it gets no work, its coordinator is not ready and alerts. An upcaster that does not answer is one that is away, for which the coordinator stays ready. angzarr stops neither: the coordinator says which of them hangs, on its management port, and the liveness probe of that program's container asks there, so an author needs no command in his image and no port for it. The chart sets both probes. A hang is ended after about a minute, one from the program's start on after two. The price is that a coordinator that is gone for half a minute has its program restarted too, which had no work without it. Whoever holds a program with a debugger sets `restartHung: false` for its component in the chart.

**An [upcaster](../../prior-art.md#upcasting)** belongs to one component, of any kind, and is described like one: the old types it takes, and the one type that it makes of each. Each old type must lead, by one path, to one type that the component has now. It is asked only about the types it names, so current events never wait for it, and are not decoded and encoded for it. A policy, a projector or a reactor has one for the events that waited in a broker while its new release came, which it would else pass over without a word. It does not say which types it handles, so of its upcaster's rules only two for one old type, and a circle, are refused; and until its upcaster has first said which types it takes, all its events wait `[proposed]`. The version that an upcaster gives need not change with the code of a rule: an operator tells two builds apart by the image's tag `[proposed]`.

## Start and stop
**A start** checks that the parts fit. They do not if two components have one name, or if a handler follows an aggregate that is neither here nor among the connections. Then the application takes calls.

A start waits for no component and no shared database: it tries on, and alerts if that lasts. It looks at every store that is there before it updates any, so if one is refused the start fails and no store is changed. A store that was away and is refused when it comes stops the application, and the platform learns the reason at the App's end. On a shared database, the supplied program updates the store only when it is run once for that purpose `[proposed]`; why is Store's.

**A stop** has the time that the platform gives.
1. The application says that it is not ready, takes no new call from outside (its sender is told that the component has stopped, and to send the same again), ends its subscriptions and says so. A program with a scheduler stops its clock before.
2. It answers the calls that it has, and lets the bus finish what it can. What its components send each other still goes through, and it answers for sensitive values until its end, since a target may need them for a message just sent.
3. When the time is up it cuts off what still runs, and ends its children. That leaves what a crash leaves: a write that the store has not answered may have been recorded. A caller who was cut off sends his command again under the same id.

**A release** shuts no caller of an aggregate out `[proposed]`. The old pod's coordinator still takes calls for three seconds after Kubernetes began to end the pod, since some still come. Then it tells each kept connection that it takes no new call there, answers those that it has, and only after that stops the application. The caller's gRPC client connects anew, which leads to the next pod. One call may still be lost: a call that is sent in the very moment in which its connection ends. A read is then answered as unavailable, a transient (`angzarr-ports-store-unavailable`), and a command or fact `ANGZARR_REASON_HANDLER_UNAVAILABLE`. The caller asks again at once, a command under the same id. What a handler sends is sent again with the event that led to it, which the bus gives it again.

## Transports
A transport connects, carries, and writes and reads bytes. The bus decides everything else.

**From message to bytes** *(planned)*. A business message is turned into bytes once, beside the business logic, by the serializer that the platform hands in, protobuf if it says nothing. The store keeps those bytes, and a broker is sent the same, at every try. The name of their format travels beside them, over gRPC, over a broker (built, as the header `angzarr-format`, see [Bus](../bus/bus-design.md)) and into the store; what names none is protobuf. A coordinator passes bytes and name on, and never converts. An event whose format the logic does not have waits, with an alert `[proposed]`. Two formats come with angzarr: protobuf, and JSON as [Protobuf defines it](https://protobuf.dev/programming-guides/json/) `[proposed]`. Every component reads both, so nothing is declared; the platform chooses which is written. The cost of JSON: it keeps the names of fields, so a renamed field loses its old values. A coordinator reads no business message: the generated code beside the logic checks that a message goes to the stream that its marked field names, and makes a fact's id from its marked parts. In process a message is handed over as the object it is.

| | Carries | How |
|---|---|---|
| **In process** | events, commands and facts | handed over as objects between Rust components |
| **gRPC** | commands, facts and deletes, with their answers ([request-reply](../../prior-art.md#request-reply)); a wait for a handler *(planned)*; sensitive values, encrypted; events to a subscriber | a call to the coordinator concerned; one open connection for each subscriber |
| **[NATS JetStream](../../prior-art.md#nats)**, the event bus, a durable broker | events | one lasting consumer for each handler (a [durable subscriber](../../prior-art.md#durable-subscriber)), which all of its copies share. The platform names it, and removes one that will not come back; JetStream removes one that is idle too long. The platform says how long and how much JetStream keeps, never "until all have it", or one missing consumer would block everyone |
| **RabbitMQ**, the event bus, a durable broker | events | one lasting queue for each handler, which all of its copies share. It has every event recorded since it was made, until that is handled; the operator removes one that is not needed any more |

**Commands and facts go over gRPC, never over a broker.** Whatever wants an answer goes by a call, so an application's broker does not decide how its commands travel.

**The trace.** Beside each message goes the trace that it belongs to, in the form of [W3C Trace Context](../../prior-art.md#trace-context), never inside the message. In one program it is handed on with the object. Between programs, and to
a child, it is a header of the gRPC call or of the message at the broker (NATS JetStream, RabbitMQ), `traceparent`, with `tracestate` beside it. A subscriber is sent many events in one call, so there it stands beside the events of each commit. What brings no trace, or one that cannot be read, begins a new one, and is handled as
any other. Logic in the program runs inside its step, so what its author traces lands under it; in another process the author's own library goes on from the header.

**Subscribing.** A subscriber names one stream or one aggregate. The first message it is sent says that it is connected; then comes what that process records there from then on. What came before, a client reads; a handler is given it at the stream's next event (Bus). A client that waits to be told and then reads has everything, some of it perhaps twice. What a second process writes to the same store is not sent, so with two copies of an aggregate's coordinator a subscriber hears only what the one that it reached has recorded. A client that must miss nothing also reads now and then. A subscriber that falls further behind than the platform allows is cut off and told so, since keeping events for it would use up memory `[proposed]`.

**Who may.** A program of your own hands in this check; the ready-made coordinator has none yet *(planned)*, and lets in whoever reaches its port. The platform checks, in front of angzarr's services, whether a call may be made: to send, read, delete, or *(planned)* shred or fetch sensitive values. What a subscription or list will show cannot be seen from there, so angzarr asks about each stream before it shows it to a client. What is not allowed is left out without a word; if the check fails, so does the call. A handler's coordinator is let in whole, or refused with an alert, so that it misses nothing in silence. A refused credential is tried again like a broken connection.

**Size.** Between angzarr's own processes, business processes included, gRPC carries whatever the store takes. A subscriber is told of an event that cannot be translated without its content. An event that is too large for a broker is announced without its content, and its handler reads it at its source. It is to travel *(planned)* as a [claim check](../../prior-art.md#claim-check): a reference stands in the place of its content. Before it sends, the bus's driver compares the size with what its bus carries, and the receiving driver fetches the content before anyone sees the event. The reference names the event in the event store, where it is anyway, read through the coordinator that recorded it `[proposed]`; other places may follow. While that coordinator is away, the event waits (Bus). An event too large even so is not sent, and an alert says that the limit is too low `[proposed]`. A client outside has a limit of its own. If an answer is too large for it, its command stands: it raises the limit, or reads the stream. An error that is too long has its longest text cut; the log has it whole.

**Other releases** *(planned)*. Processes are not all replaced at once. So a released message format is only added to, and a break is a new version beside the old one ([parallel change](../../prior-art.md#parallel-change)).

**Before 1.0 nothing older is supported**, so whoever runs angzarr upgrades with care. A coordinator and the business logic beside it are upgraded together: in a mixed pair the events of policies and projectors turn into dead letters instead of being handled, and are put back once both are of one release. A program that follows another's streams is upgraded no later than the one it follows: an older one passes over a page that only names its event, the one for an event that could not be translated, and says nothing.

**A new event type** is released to the handlers that know it first, and then to the aggregate that records it, or whose upcaster makes it of old events `[proposed]`. A handler of the older release passes over a type that it does not know, says nothing, and is not given the event again. An upcaster helps only the other way, with old events at a new handler.

**Editions.** Every address has a place for an edition's name, on each message and in a broker's subject. Until editions are built, whatever names one is refused at the door as "unknown edition", an event or an import too. A subscription or read that names none means the real history ([Editions](../editions/editions-design.md)).

## Reading events
Anyone may read whom the platform lets: a client, a subscriber that wants the past, an operator's tool. The coordinator of an aggregate answers for its own streams and no others, since only it knows the upcaster. It gives one stream: whole; from a sequence, up to another if one is named; from a time, always to the latest event *(planned)*; or as it was at a point. The events come in the form that they have now, with sensitive values closed. It may begin with a snapshot *(planned)*. At an event that cannot be put in its present form it ends, with an error that names the event. A list of an aggregate's streams gives the last sequence of each, leaves out deleted ones, and reads no event.

## Health
A process answers two questions of whatever supervises it ([health check](../../prior-art.md#health-check)), by [gRPC's standard health service](../../prior-art.md#grpc-health). It asks for a restart only if that helps; one asked for in vain would come forever.

| | *Restart me* | *Send me no calls* |
|---|---|---|
| A store is lost until a restart | yes | no |
| A write of our own never ends | yes | no |
| Not yet started; stopping | no | yes |
| The business logic of none of its components can be reached `[proposed]` (distributed; embedded *(planned)*) | no | yes |
| Stores, one or all, are full, away, damaged, busy, or held by another process | no | no |
| Some components, or the key store *(planned)*, cannot be used, so only calls that need those fail; an upcaster is away; a handler is behind, suspended or disconnected, or has dead letters | no | no |

**A store never makes a process unready.** It answers "try again", alerts, and the work that waits is tried again with growing pauses (Store). It is unready while the logic of all its components is gone (distributed; embedded *(planned)*), since angzarr sees by itself when that comes back, and needs no call for it. Sensitive values are fetched even then, so a deployment routes the management port to a process that is not ready too `[proposed]` *(planned)*.

## Decisions
| Chosen | Refused | Why |
|---|---|---|
| A component or shared database that is away does not stop the start | The application waits or fails | One part in trouble must not stop the others. The cost: only alerts show it, and a wrong address looks like a slow server. |
| Ready whatever its stores do | Not ready while one of them, or all, cannot be used | Every copy uses the same store, so no other would answer either. The caller gets a clear "try again" and not a lost connection, and the calls themselves show when the store is back. The cost: only alerts show the trouble. |
| Each setting can be given by a variable, whose name comes from its key | A file alone; a list of names kept by hand | A deployment differs from the next in its environment, not in its files. A new key has its variable at once. The cost: names are long, and two components whose names differ only in `-` and `_` cannot start together. |
| A read or a subscription is of streams | Everything of one correlation, across streams | It would need an index written with every event, and has no true order. A projector can build that view. The cost: whoever follows a flow across streams needs one, or the log. |
| A child is launched again without limit `[proposed]`; one that is stopped because it stays unhealthy is so far given up after three starts, unless set otherwise *(planned)* | Give up after some tries | It would stay down after the cause has passed. The cost: alerts until someone acts. |
| One gRPC channel to a business process is one connection, dialled again only by the coordinator `[proposed]` | The channel dials again by itself, as gRPC's do | A process that came back would be given work before it was described. The cost: a call made in the moment between the two fails, and is sent again. |
| A ready-made program with one form of file *(planned)* | A binding of angzarr inside each language | One program serves every language. The cost: it is built for each operating system and processor, and there are at least two processes. |
| Every aggregate is reachable once the port is set | Each one opened by name | An application works as soon as it has a port. The cost: one that is added later is open until it is kept back. |
| Subscribing shows only what is new | Start from a place that the subscriber names | Everyone who reconnects would load the past at once. The cost: each client joins what it reads to what it is sent. |
| gRPC between angzarr's processes carries whatever the store takes | A largest size set by the platform | What was recorded could otherwise not be handled elsewhere. The cost: a large message is held whole in memory at both ends. |
| An event too large for a broker travels as a reference to the event store *(planned)* | A limit on what may be recorded; a storage of its own for large events | What a broker carries must not limit an aggregate, and the store has the event anyway. The cost: each handler that is sent it asks the coordinator that recorded it. |
| One gRPC stream for each thing handled | A single call that carries the whole history; one stream held open for each component | A history has no limit then, and a stream that breaks off shows a crash. The cost: the history travels again with each command, and while nothing is handled only the health check shows that the logic is gone. |
| Two ports in the supplied program | One port for everything; a check of its own | A network rule can tell ports apart, but not calls. The cost: one more setting. Whoever reaches management may do all of it; a finer check needs a program of your own. |

## Relies on
- **Bus**: "How it works", "Two cases to know", "A call given up", "A caller who waits", "Stops and crashes"; BUS-RUN-001 to -003, -005, BUS-FEED-003, -004, BUS-STUCK-002, -003, BUS-CALL-001, -002.
- **Aggregates**: "Repeats and conflicts", AGG-REPEAT-001, for ids; "State, snapshots and old events", AGG-STATE-002, for translating.
- **Handlers**: "Publishing"; "Deletes, ends and shreds", which the logic is told of.
- **Store**: "A store from another release", STORE-OPEN-002; "When the store fails", STORE-FAIL-001, -002.
- **Management**: "How a call arrives", through a port of its own; "Log lines", for what a program sends where it likes.
- **Sealing**: "The claim check", SEAL-FETCH-001; "The shred", SEAL-SHRED-001; SEAL-VALUE-002, for readers.
- **Scheduler**: "Where it runs". **Code generation**: descriptions, services.
