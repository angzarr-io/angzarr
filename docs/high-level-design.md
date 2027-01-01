# High-Level Design: angzarr

This page and the part designs say what angzarr should be, which may differ from what is built. In the part designs, a mark covers the sentence that it ends: `[proposed]` is designed but not yet approved by the owner; `[inferred]` was read out of the code or an earlier decision, and is not confirmed; `[open]` is not decided. On every page, *(planned)* marks what is wanted but built later: the section, paragraph, row or words that it stands at.

## Problem

Software reacts and responds. Something happens, other parts must act on it, and what they do makes more things happen. Most systems keep only the latest state, so what happened is gone before anything can react to it, and each reaction is wired by hand into the code that caused it.

Recording what happened puts reacting first. Any part can respond to an event without the part that recorded it knowing, new reactions can be added later, and the history and as many views as readers need come with it.

Few teams work this way, because the plumbing is hard: getting every event to everything that responds to it, in order, retrying, spotting repeats, recovering, and keeping it all. It is harder still outside the few languages that have a framework for it.

## Approach

angzarr is a [CQRS](prior-art.md#cqrs) and [event-sourcing](prior-art.md#event-sourcing) framework: the base that applications are built on, in any language. Business logic may be written in any language that speaks [gRPC](prior-art.md#grpc): Rust and Python now, the others *(planned)*. angzarr itself is written in Rust: the coordinators, the bus, the stores and everything that supports them. For each language it offers, angzarr generates the code that surrounds the business logic, with a small client library where that helps; neither holds any of angzarr's rules.

Each piece of business logic has a **coordinator** beside it, which is angzarr's part of the work. angzarr runs in two ways, and the interfaces are the same gRPC services in both:

- **Embedded**: one program on one machine holds all of the application's coordinators. That does not mean a single process. The business logic runs inside the program, in child processes that it starts, or some of each, so components in any language can take part. Several copies of such a program may also share one store, if that is a server and the program opens it itself; the ready-made start (`angzarr-app`) opens SQLite only.
- **Distributed**: each component has its coordinator in a process of its own, a [sidecar](prior-art.md#sidecar), on as many machines as needed. Built for every kind of component, for tests or a closed network; encrypted links and a check of who calls are *(planned)*.

Embedded, the program is a Rust shell. A Rust application drives it in code, with its own Rust components inside; or the ready-made program that angzarr supplies, `angzarr-app`, drives it from a configuration file.

The application writes small pieces of business logic: what to decide, and how to respond. angzarr carries each event to whatever responds to it, in the order of its stream, carries each response to where it belongs, and keeps the record.

- **Event sourcing.** The events are the record. An aggregate's state is what its events add up to, and a [snapshot](prior-art.md#snapshot) only saves reading them again. An event is never edited; a mistake is corrected by a later event.
- **Commands and queries are separate (CQRS).** Changing something and reading something take different paths. Commands go to aggregates, on the write side. Readers use read models ([projections](prior-art.md#materialized-view)), on the read side, which projectors build from events in whatever shape the reader needs. No reader sends a command to learn something, and no command writes a read model.
- **[Aggregates](prior-art.md#aggregate) decide, and stay pure.** A command is accepted or refused by the aggregate it is addressed to, and accepted commands are recorded as events. An aggregate never looks outside. It is fed facts and data from the outside world, and decides on what it knows, so the same question always gets the same answer (a [decider](prior-art.md#decider)).
- **Components pass messages.** Whatever reacts to events is a **handler**. It is told of events, and reacts with commands and facts.
- **"What if" is a question you can ask.** An **edition** is a named what-if beside the real history (a [parallel model](prior-art.md#parallel-model)). Someone changes or invents data in it, and the same business logic works out all that follows, without touching what really happened. It is planned, and built after the rest.
- **The system is eventually consistent.** A handler that missed something on a stream, because of a stop, a crash or anything else, takes it up when that stream's next event arrives, or when a person asks for it. What a stop or a crash cut off is taken up by itself at the program's next start, or by another copy that stands.

## Target Users

- **Teams building applications** in any language, who write business logic and choose where it runs. The first users are ctxloom, taskloom and cherenkov, which prove angzarr embedded.
- **Large enterprises**, above all those that grow by merger and have to join systems that will never share a codebase: several languages, .NET and the JVM among them, and several platforms. They already run brokers, databases, a key service and monitoring of their own. angzarr is made to fit what they have: each of these is an interface that a driver or the platform fills.
- **Operators**, who watch alerts and readiness, and repair by hand what angzarr could not.

## Goals

What angzarr promises those who build on it:

1. **You write only business logic**: accept or refuse, what happened, and what to send. In any language.
2. **What is recorded is never lost or changed.\*** A mistake is corrected by a later event.
3. **Order holds.** No handler is given one stream's events out of order, not even by a replay.
4. **No failure is silent.\*\*** What angzarr tried and could not do is tried again, or shown to someone who can act on it.
5. **You change where it runs, not what you wrote.** The interfaces are the same embedded and distributed ([location transparency](prior-art.md#location-transparency)).
6. **History does not slow it down.** Starting, connecting and reading cost the same after years as on the first day. Working on one stream for the first time, or without a usable snapshot, costs as much as that stream is long.

\* Unless someone deliberately erases it:

- **Sensitive data** *(planned)* that was marked as such can always be erased from the record, in every build. Each value is encrypted for its *subject*: a person, a company, a contract, whatever the application names by an opaque id. Destroying the subject's key shreds all of its data, and the unreadable remains are then deleted too; personal data is the leading case, not the only one. Every stream that held the data records an event that says so, so that projectors and reactors erase their own copies.
- **A whole stream** that is no longer needed or wanted can be deleted, but only in a **delete build**, a build with the feature `delete`: by a person, or by a handler that declares that it sends deletes. In any other build a program with such a handler does not start.
- **An edition**, a what-if, is not a record of what happened, and can be deleted in every build.

\*\* What a stop or a crash cuts off is still in the store, and is taken up as said above. What angzarr was never told of, such as an event that a broker had dropped, is not a failure that it has seen.

## Non-Goals

- Giving a handler each event exactly once. After an interruption it may be given one again; a projector must recognise it, and a reactor's outside effect may be repeated.
- Resolving permanent failures or long outages. angzarr retries and alerts; monitoring and people do the rest.
- Guaranteeing that a reactor has only one copy, where it must have one, or deciding who may command, replay or delete. The platform does.
- A second implementation of angzarr in another language.
- Storing encryption keys.
- Noticing that a store was restored from an older copy. Its handlers' positions must go back with it.
- A web interface for operators, for now.
- Trying out other **logic** beside the real history. That is another deployment; an edition tries other data.

## Tenets

- **Small enough to hold in one head.** One person can know the whole design: this document and one short design for each part.
- **Close to bulletproof, without promising it.** Order, repeats, retries and recovery are hard in any system. angzarr takes them on once, so that no application has to. What will happen now and then in real use gets machinery. In a few limited situations, each needing a freak chain of events, it makes no such claim: they are named where they arise, and left for a person to repair, rather than given another moving part.
- **Order over progress.** A stream waits rather than skip an event.
- **angzarr stays up when a component goes down.** A component that crashes, unless it ends the program that angzarr itself runs in, holds up only what needs its answer, and that goes on once it is back. If the payment aggregate's program crashes, orders and stock go on; a command to payment is answered UNAVAILABLE, so its sender may send it again; and an event that leads to a command for payment waits, and is given again once payment is back ([how each form keeps this](intent/platform/platform-design.md#one-process-or-many)).
- **Eventual over immediate.** Stale data is normal; work is not added to hide it.
- **angzarr carries messages and does not read them.** A coordinator knows a message's type, its stream, its ids, its cause, its time and the name of its format: the [envelope](prior-art.md#envelope). What the message says belongs to the application. angzarr adds nothing to it, decides nothing by it, and cannot check, filter or protect it, but for one thing: a value that its message marks as sensitive is taken out and stored encrypted *(planned)*, whatever it says. Two things do open messages: the component library, which hands them to the business logic, and angzarr where the message is its own, such as an alarm or a deletion. `[proposed]`
- **Exchangeable over built in.** Where enterprises differ, such as in brokers, stores and keys, angzarr defines an interface and a shared set of tests, not one product.
- **Standards over our own.** An existing standard is used before anything is invented.

## System Design

### The words

A **stream** is the events of one thing, such as one order, in order.

One order, from start to end: a client sends the **command** "place order 42". The aggregate Order accepts it and records the **event** "order placed", as number 1 in the stream of order 42. A projector adds a line to the list of orders. A policy answers the event with a command to Shipping, which records its own event, in its own stream. If the shipping company reports a delivery, that comes back to Order as a **fact**.

A message travels with its **cover**, which says which stream it belongs to: the aggregate, such as Order, and the **root**, which order. A root is a random UUID by default (version 7, which also shows when it was made). Never put anything personal in one: it stays in every event for good, and is shown in logs and traces. Written as text, a cover is `order/<uuid>`, and one event of it `order/<uuid>#17`. In an edition it is `order/<uuid>@trial`; without a name, the real history is meant.

An event is known by its cover and its number in the stream, its **sequence**. A command or fact has no sequence yet, so it carries an **id**: the same id is the same message again, and is not applied twice (an [idempotent receiver](prior-art.md#idempotent-receiver)). How far a handler has got in a stream is its **position**. A sender may give its command a **[correlation](prior-art.md#correlation-identifier)** id, and every message and event that follows from it carries the same one. It shows what belongs together.

What a handler failed on goes on the **DLQ**, short for [dead letter queue](prior-art.md#dead-letter-queue). Each entry is a **dead letter**: the event itself, with the cause.

| Message | Means | Can it be refused? |
|---|---|---|
| **Command** | a request to an aggregate to do something | yes |
| **Fact** | something that already happened elsewhere, given to an aggregate to record | not by its business logic. In a few cases angzarr itself does not take it, for instance if the stream has ended |
| **Event** | what an aggregate recorded; never changed | no |

| Component | Its business logic | What it does with the outside world |
|---|---|---|
| **Aggregate** | decides on commands, records events | none: it is fed facts and data from it, in messages, and decides on what it knows |
| **Projector** | builds a read model from events; or publishes outside *(planned)* | writes out to it, and hears nothing back |
| **Policy** | turns an event of its aggregate into commands or facts; remembers nothing | none |
| **Reactor** | does something outside, then reports what it found | acts on it, and hears back what came of it |
| **Ingester** | turns an outside feed into facts (a [channel adapter](prior-art.md#channel-adapter)) | reads from it; never writes to it |

**Nothing outside ever writes to a projector.** The outside world gives commands and facts to an aggregate. The aggregate records them as events, and the projector writes its read model from those events. There is no other way in.

An **[upcaster](prior-art.md#upcasting)** is a helper, not a component. It is business logic that turns an old event, command or fact into its current form, one for one, and a coordinator calls it when it meets one. It has no coordinator of its own and receives no messages.

### Components and coordinators

How events travel. Every arrow goes one way:

```mermaid
flowchart LR
  client[Client] -->|command| order[Aggregate: Order]
  order -->|events| bus((Bus))
  payment[Aggregate: Payment] -->|events| bus
  bus -->|"Order's events"| policy[Policy]
  bus -->|"Payment's events"| policy2[Policy]
  bus -->|"Order's events"| projector[Projector]
  bus -->|"Order's events"| reactor[Reactor]
  policy -->|"fact"| fulfilment[Integration aggregate: Fulfilment]
  policy2 -->|"fact"| fulfilment
  fulfilment -->|events| bus
  bus -->|"Fulfilment's events"| policy3[Policy]
  policy3 -->|"command or fact"| shipping[Aggregate: Shipping]
  projector -.->|writes| own[(Its read model)]
  own -->|is read by| reader[Reader]
  reactor -->|"1. acts on"| ext[/External system/]
  ext -->|"2. says what came of it"| reactor
  reactor -->|"3. fact"| order
```

- **A policy** usually sends to other aggregates, but may send to any stream, the one whose event it answers included. What an aggregate does next belongs in the aggregate itself wherever it can decide it.
- **An integration aggregate** joins several others. It is an ordinary aggregate, here Fulfilment: policies on Order and Payment give it facts, it records how far the whole has got, and a policy that follows it sends what comes next. Elsewhere this is often called a [process manager](prior-art.md#process-manager) or a [saga](prior-art.md#saga) ([Handlers](intent/handlers/handlers-design.md)).
- **A reactor** acts on an external system and is told the result. It then reports that result as a fact, and an aggregate records it. The external system itself never sends anything to an aggregate here.
- **A projector** is a handler like the other two, but it sends no messages. What comes out of it is a read model. The projector keeps it itself, in tables or files, and answers its own readers. Its author's code may also write messages made for other programs: the events themselves are internal. (That angzarr publishes outside what a projector answers is *(planned)*: [Handlers, *Reading a projector*](intent/handlers/handlers-design.md#reading-a-projector).)

Every component, of any kind, has two halves. The **business logic** is the application's. Its **coordinator** is angzarr's: it loads and stores, delivers in order, retries, and has the final say on routing. The two talk only through the component's gRPC service:

```mermaid
flowchart LR
  in["Command, fact or event"] --> c
  subgraph one[Any component]
    c[Coordinator] -->|"1. asks, by gRPC"| l[Business logic]
    l -->|"2. answers"| c
  end
  c -->|"saves"| store[("Store")]
  c -->|"passes on"| out["Events, or messages"]
```

Components pass messages to each other through their coordinators, never directly ([how](#components-communicate-by-passing-messages)).

### Where it runs

The platform makes two separate choices, and the business logic knows neither:

- **The event bus**, which carries events alone: in process, gRPC to another process, or a broker. NATS JetStream and RabbitMQ are the first brokers. Commands and facts are no part of this choice: between processes they go over gRPC, always.
- **The store**: SQLite or Postgres.

Both are interfaces, and what stands behind them can be exchanged ([ports and adapters](prior-art.md#ports-and-adapters)). More brokers and stores are added as applications need them. A new one changes nothing in the business logic, nor in the rest of angzarr. How a store does its work, a cache of its own included, is up to its driver.

| | Embedded | Distributed |
|---|---|---|
| Coordinators | all in one program | one process beside each component |
| Business logic | in the same program, in child processes, or both | in a process of its own for each component |
| Calls to business logic | the gRPC service: a direct call inside the program, local gRPC to a child | the gRPC service, over the network, one stream for each thing handled |
| Usual event bus | in process | a broker |
| Usual store | SQLite | Postgres |

Every bus passes one shared set of tests, and so does every store. That is what makes one as good as another, a new one included.

### The parts

| Part | Responsible for | Not responsible for |
|---|---|---|
| **Aggregates** | Accepting or refusing commands; recording events | Who hears of them |
| **Handlers** (projectors, policies, reactors) | Business reactions; choosing where their messages go | Delivery, order, retry |
| **Bus** | Who wants an event, order for each stream, repeats, gaps, waiting, retry; its DLQ, with listing, replay and throwing one out | Carrying bytes; business meaning |
| **Platform and transports** (in process, gRPC, NATS JetStream, RabbitMQ) | Assembling, starting and stopping an application; running its parts together or apart; carrying events for the bus, and commands and facts between processes over gRPC; reading events, and answering "done" or "again later"; saying whether a process is ready | Order, retry policy |
| **Store** | Events; separately, each handler's positions | Checking one against the other |
| **Management** | What else an operator does: look, backfill, suspend *(planned)*, delete a stream, and ask for a shred *(planned)* | Anything automatic |
| **Editions** (planned; only their name is built in now) | A what-if on changed data: where it diverges, what it changed, what stands in for the outside | Other business logic; accepting its outcome |
| **Code generation** | Component interfaces and wiring from the message definitions | Business logic |
| **Sealing** *(planned)* | Keeping sensitive values apart from their messages, encrypted for their subject, so that destroying the subject's key erases them | Holding the keys |
| **Scheduler**, for those who want it | Telling an aggregate that a time it asked for is reached | What that means; anything in the core |

## Key Design Decisions

### Nothing sweeps the store
No start, connection, resume or read searches or replays the store. A start reads only the [outbox](prior-art.md#transactional-outbox): a small table with an entry for each event that a handler of the program, or its broker, has not had yet. So what a stop or a crash cut off goes on by itself. On a store that several copies use, each looks into that table every 10 seconds, for what a copy that is gone left. Comparing every stream was the alternative; it floods the system exactly when it is weakest. The accepted cost: what a handler missed for another reason, such as being added later, waits for its stream's next event or for a person.

### A reader reads what is there
A reader never asks for a read model to be brought up to date. The projector keeps it, in tables or files of its own that can list and search, and answers its own readers. angzarr keeping one record for each stream was the alternative; a stored message is hard to work with for whoever reads.

A caller that must see its own write names the projector in its command, and is answered once the projector is done. If the projector fails, its error comes instead, and the command stands.

### A caller may wait for any handler, within one stream
A command, or the call that ends or deletes a stream, may name handlers of any kind to wait for. Each answers with what it made of the event, or with its error, which stops none of the others. A message to another stream is reported as the handler decided it; whether it was accepted may not be known yet. Waiting for the whole chain of reactions was the alternative; one slow aggregate far down it would fail every caller, and hide what had already been done.

### What a reactor has to remember is a fact
angzarr keeps no state for a reactor. One that has to remember something reports it as a fact, so that it is recorded with the aggregate. Its position in each stream, the last sequence it finished, is always saved. So a restart, a replay or a catch-up does not make it act again on what it had finished. Only an event that a crash cut off is given again, and then the reactor is first asked whether the act was already done.

### What is meant is recorded first
Where one act changes two things that no single transaction covers, angzarr relies on [write-ahead intent with reconciliation](prior-art.md#write-ahead-intent). The event is saved before anything is done because of it, and the handler's position is saved after. If a crash falls between them, the event is given again at the program's next start, at its stream's next event, or by another copy, and only what is missing is done: a target knows a repeated message by its id, a reactor is asked whether its act was done, and a refused command is not sent again once its compensation is recorded. Where one transaction covers both, or a repeat does no harm, nothing more is used.

### A reactor is asked before it acts
After an interruption angzarr cannot know whether a reactor's last action took place. So before each action it asks the reactor whether that was already done ([intent and reconciliation](prior-art.md#write-ahead-intent)). Only a reactor declared idempotent is not asked. This makes a repeat rare, not impossible.

### A sensitive value never travels with its message *(planned)*
The author marks a field as sensitive. angzarr takes its value out of the message and stores it encrypted, under the key of its subject; the message carries a reference (a [claim check](prior-art.md#claim-check)). Whoever needs the value fetches it through the coordinator that stored it, and business logic is given the real value, in a type that says that it is sensitive. Carrying encrypted values along was the alternative; copies would lie in every broker and store on the way. The accepted cost: a handler elsewhere waits while the coordinator that stored the value is away. And only the component library keeps the value out of the message (Sealing has the warning).

### Shredding destroys a key, and is recorded *(planned)*
The shred is recorded in a small aggregate that angzarr adds to an application with sensitive fields, and the key is destroyed at once after ([crypto-shredding](prior-art.md#crypto-shredding)). Then nothing can read the subject's values again; they read as erased, and never as a failure. The caller is answered, and waits for nobody else. A shred that a crash cut short goes on at the next start `[proposed]`, or when a person asks again. Each coordinator, as it hears of the shred, records a shred event in every stream of its own that held such a value, and deletes the value. So every handler hears of it as of any event, and erases its own copies. Destroying the key alone was the alternative; copies that handlers made in the clear would stay. angzarr does not know whether everybody has done its part; one that was away may hear only at the next shred, or when an operator has it caught up.

### A stream can be ended
A person, or the aggregate itself, can end a stream. Its events stay and can be read; it takes no new command or fact, its sender is told why, and its handlers are told that it is over. Leaving this to each aggregate's own refusals was the alternative; angzarr and the handlers could then not tell that a stream is finished.

### A handler is known by its name
angzarr keeps a handler's position in each stream under its name. A new name is a new handler: it begins each stream at its first event, or at a date the platform sets, when that stream next has an event, or when a person has it brought up to date (a **backfill**). That is also how a read model is rebuilt after its projector was wrong: the corrected projector gets a new name, is backfilled beside the old one, and the application then points its readers to it (a [blue-green](prior-art.md#blue-green) rebuild). Starting the old one again was the alternative; its model would be incomplete until the end.

### What reacts belongs to one aggregate
Each aggregate is a domain of its own. A policy and a reactor each follow the events of exactly one. What joins several is an **integration aggregate**: policies feed it facts, and a policy that follows it sends. Its decision is thus saved before anything is sent because of it. A policy and a reactor may send commands and facts to any aggregate. Letting any handler react to several was the alternative; it joins domains where nobody sees it.

A projector may follow several, because it decides nothing and sends no commands. Order holds within each stream; between aggregates none is promised.

Where a component runs has nothing to do with this: it may follow an aggregate from another process.

### Decisions belong to aggregates
No component decides from a read model something that would be wrong if the model were stale. It sends a command, and the aggregate refuses it if need be.

### One bus, with transports beneath it
Local and distributed delivery share one implementation of order, waiting and retry. Separate delivery code for each would behave differently, and applications could not switch.

### The distributed form is a layer on the same core
The core does everything that angzarr promises, over whatever store and bus it is handed. It opens and names no database, and knows nothing of pods, brokers or sidecars. Two programs open a store and hand it in: the embedded one SQLite, the sidecar Postgres. So distributed adds transports, a store and packaging, and never a second way to do what the core does; what the core promises is also tested through the finished sidecar. A second path for distributed was the alternative; the two would drift apart, and what works in one program would fail in a cluster. The accepted cost: what the distributed form needs is built into the core for both, or not at all `[proposed]`. A check of the build (`archlint-layers.toml`) holds what can be seen in the code: who depends on whom, and who names a database, a broker or a transport. A second way that names none of them it does not see.

### Failures are transient or permanent
A **transient failure**, or transient, passes by itself, such as a database that is away: angzarr tries again, ever more slowly, until the event is handled ([retry](prior-art.md#retry)). A **permanent failure** does not pass until someone acts, such as a fault in the business logic or an event whose content cannot be decoded. It puts the event on the DLQ at once, with its cause. A crash may be either, so it is tried again like a transient, but not for ever: only once it has come as often as the platform sets does the event go on the DLQ. So the DLQ holds what will not heal unless someone acts, and nothing else. The event goes there itself, though the store still has it, so that who watches sees event and cause in one place. The bus manages its DLQ, and a dead letter leaves it as soon as its event is given again, or when an operator throws it out. Putting a transient there too, after a few tries, was the alternative; after each outage someone would have to put back what needed only time. The accepted cost: a fault that calls itself passing shows in the alerts and the measures alone.

While something that an event needs is away, such as the handler's store, its business logic or the target of its message, nothing goes on the DLQ: angzarr alerts, and goes on by itself when it is back. A refused command is no failure: it is an answer, given to its sender. A permanent failure or a crash met by a client's own call is alerted, but nothing is saved: the client gets the error and still holds its command.

### Order over progress
After a failure the handler's position stays before the failed event. The stream's next event finds it there, and is given only after the failed one is handled. So nothing is passed over, and an outage or a corrected release mends itself on every stream that goes on. A quiet stream with a dead letter stays behind until a person has that put back (a **replay**), or, if later events wait behind the failed one, until the program next starts; nothing else tries again what no repeat could mend. Other streams go on. Only when 128 streams of one handler, a number that the platform can change, are stopped by permanent failures or crashes is the whole handler suspended (a [circuit breaker](prior-art.md#circuit-breaker)), until a person resumes it: then most likely the release is wrong, and not one stream. Going on without the failed event was the alternative; it breaks the order. The accepted cost: on a stream with a permanent failure, each new event asks for the failed one again.

One failure holds nothing up: a message to a stream that has ended or was deleted. Its event goes on the DLQ at once, for it is a mistake that someone must see, and the handler goes on, for a stream that takes nothing has no order to keep.

### Components communicate by passing messages
Business logic only answers with messages; it never calls another component. Coordinators carry them. **Events** go over the bus, to whoever wants them. This is the **event bus**, with any number of subscribers ([publish-subscribe](prior-art.md#publish-subscribe)). **Commands and facts** go to one aggregate ([request-reply](prior-art.md#request-reply)): inside a program they are handed over, and between programs they go by a gRPC call to its coordinator. The answer, accepted or refused, comes back the same way. The sender sees no difference. A policy or a reactor whose command was refused may answer with one fact for the stream whose event caused it (a [compensation](prior-art.md#compensating-transaction)). It waits for the answer, so its own event store keeps the work safe, and no bus has to. While the target is away, the event that led to the message waits, for as long as it takes, and an operator is alerted. A queue that keeps commands until the target is back was the alternative; the sender would have to go on without an answer, a refusal would come long after, and what the queue lost nobody would miss.

### The coordinator has the final say
Business logic chooses which aggregate and root a message is for. Everything after that (delivery, sequence, storage) is the coordinator's.

### angzarr's plane and the application's stay apart
What angzarr needs to carry, order, repeat and find a message is angzarr's: ids, sequences, positions, correlation, time limits, whom to wait for, what became of a delivery. What the message says is the application's. The two never share an object, a set of names or a meaning. So angzarr adds nothing to a business message, and in generated code what is said about sending stands in an object of its own. Business logic may read some of it, such as when the message was recorded, from a read-only *context* beside the message; a sequence there says where an event stands, and no business meaning is to be drawn from it. An author may mark a field of his own, such as the one that names the stream or those that make up a fact's id: angzarr then reads that field, and adds nothing to the message. One object for both was the alternative; it is shorter, but every name that angzarr adds can then clash with a field, and business logic comes to depend on how messages are carried. The scheduler, an application of angzarr, names an alarm by the sequence of the event that set it.

### A log line is a key with named fields
Every line that angzarr or one of its libraries logs, in any language, is a fixed key with named fields, never a text with values in it. A thing has one name everywhere: in every language, and in logs, traces and measures alike *(planned: today they differ)*. Each library logs in one way, through its language's standard interface, and the program decides where the lines go and in which form. A readable sentence was the alternative; a search or an alarm then finds only some of the lines. The accepted cost: what a key means stands in the documentation, not in the line. The names are Management's (*Log lines*).

### An edition is a what-if in the same store
An edition begins at one point in each stream, holds only what it changed, and shows everything else as it was at that point. What follows from a change carries the edition's name and stays in it. No real reactor is ever called for it: a stand-in is, or nobody, and the application can supply the answer. A copy of the whole application was the alternative; it holds far more than was changed, and needs a deployment for each question. Now, the edition's name only has its place in every address, and a message that names one is refused, so that no program built today can take a trial for the real thing. The feature follows later, embedded and distributed ([Editions](intent/editions/editions-design.md)).

### Waiting for a time is an aggregate's work
angzarr's core knows no timers. "If no payment arrives within 15 minutes" is a command to the **scheduler**, a small package of ordinary components that angzarr brings and an application deploys if it needs one (applications depend on it, it depends on angzarr, and nothing in angzarr depends on it): a policy sets an alarm there or cancels it. A clock outside angzarr's core says when an alarm is due, and the target aggregate is given that as a fact with a fixed id, so a repeat is recorded once. Time is thus an input like any other, and replaying old events never looks at a clock. [Timers](prior-art.md#durable-timer) inside a coordinator were the alternative; they would be state that no stream records.

### The platform is in control
The **platform** is whatever an application runs on: one host, a Kubernetes cluster, or potentially a service such as Cloud Run or Lambda. angzarr meets it through one program, the application's own or the ready-made one, which hands in what the platform offers ([inversion of control](prior-art.md#inversion-of-control)). As a library, angzarr opens no connections, reads no settings and starts nothing by itself. So a new platform changes that program and what it hands in, never the business logic. What a platform must offer is on the [Platform page](intent/platform/platform-design.md).

### Business logic is driven through gRPC
All of an application's business logic, in any language and of every kind (aggregate, projector, policy, reactor, and the upcaster that helps them), implements a gRPC service defined in the specification, and angzarr drives it only by calling that service. An ingester is the exception: its program calls angzarr, by such a service too, and nothing calls it. Business logic in the same process implements the same service and is called without the network, never through a second interface; between Rust components in one process a message is handed over as the object it is. A native interface for each language was the alternative; each would drift from the others.

## Known patterns
Where angzarr does what is known elsewhere, it uses that name, and the name leads to its row in [Prior art](prior-art.md). That page says for each pattern, system and standard what it is, where angzarr has it, who describes it, and what we do otherwise. It also says what is [our own](prior-art.md#what-is-ours).

## What we give up

Speed first of all: in most arrangements a good part of the time goes into encoding, decoding and the network. That, and what else these choices cost, stands on [a page of its own](what-we-give-up.md).

## Success Metrics

- No start or connection gets slower as the store grows.
- Every moving part in the code traces to a rule, and every rule to these documents. One that does not is removed.
- The code gets dramatically smaller.

## References

- Wire contract and scenarios: the `angzarr-project` repository (`proto/`, `features/`). A requirement is a Gherkin `Rule:` there.
