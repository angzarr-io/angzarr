# High-Level Design: angzarr

This page says what angzarr should be, which may differ from what is built.

## Problem

Software reacts and responds. Something happens, other parts must act on it, and what they do makes more things happen. Most systems keep only the latest state, so what happened is gone before anything can react to it, and each reaction is wired by hand into the code that caused it.

Recording what happened puts reacting first. Any part can respond to an event without the part that recorded it knowing, new reactions can be added later, and the history and as many views as readers need come with it.

Few teams work this way, because the plumbing is hard: getting every event to everything that responds to it, in order, retrying, spotting repeats, recovering, and keeping it all. It is harder still outside the few languages that have a framework for it.

## Approach

angzarr is a CQRS and event-sourcing framework: the base that applications are built on, in any language. Business logic may be written in any language that speaks gRPC. angzarr itself is written in Rust: the coordinators, the bus, the stores and everything that supports them. For each language it offers, angzarr generates the code that surrounds the business logic, with a small client library where that helps; neither holds any of angzarr's rules.

It runs in two ways: **embedded**, inside the application's own process, and **distributed**, across many. The embedded host is a Rust program; logic in another language runs as its child process. The interfaces are the same gRPC services in both.

The application writes small pieces of business logic: what to decide, and how to respond. angzarr carries each event to whatever responds to it, in the order of its stream, carries each response to where it belongs, and keeps the record.

- **Event sourcing.** The events are the record. An aggregate's state is what its events add up to, and a snapshot only saves reading them again. An event is never edited; a mistake is corrected by a later event.
- **Commands and queries are separate (CQRS).** Changing something and reading something take different paths. Commands go to aggregates, on the write side. Readers use read models, on the read side, which projectors build from events in whatever shape the reader needs. No reader sends a command to learn something, and no command writes a read model.
- **Aggregates decide.** A command is accepted or refused by the aggregate it is addressed to, and accepted commands are recorded as events.
- **Components pass messages.** Handlers are told of events and react with commands and facts.
- **The system is eventually consistent.** A handler that missed something catches up on one stream when that stream's next event arrives, or when a person asks for it.

## Target Users

- **Teams building applications** in any language, who write business logic and choose how it is hosted. The first users are ctxloom, taskloom and cherenkov, which prove angzarr embedded in one process.
- **Operators**, who watch alerts and readiness, and repair by hand what angzarr could not.

## Goals

What angzarr promises those who build on it:

1. **You write only business logic**: accept or refuse, what happened, and what to send. In any language.
2. **What is recorded is never lost or changed.\*** A mistake is corrected by a later event.
3. **Order holds.** No handler is given one stream's events out of order, not even by a replay.
4. **Nothing fails silently.** What has not been handled is retried, or shown to someone who can act on it.
5. **You change where it runs, not what you wrote.** The interfaces are the same embedded and distributed.
6. **History does not slow it down.** Starting, connecting and reading cost the same after years as on the first day. Working on one stream for the first time, or without a usable snapshot, costs as much as that stream is long.

\* Unless someone deliberately erases it:

- **Sensitive data** that was marked as such can always be erased from the record, in every build. Each value is encrypted for its *subject*: a person, a company, a contract, whatever the application names by an opaque id. Destroying the subject's key shreds all of its data; personal data is the leading case, not the only one. In a purge build, the unreadable remains are then deleted too. Every stream that held the data records an event that says so, so that projectors and reactors erase their own copies.
- **An aggregate root** can be wiped, in a purge build only: by a person, or by a handler that declares that it sends wipes. In any other build its coordinator sends none.

## Non-Goals

- Giving a handler each event exactly once. After an interruption it may be given one again; a projector must recognise it, and a reactor's outside effect may be repeated.
- Resolving bugs or long outages. angzarr retries and alerts; monitoring and people do the rest.
- Guaranteeing that only one copy of a component runs, or deciding who may command, replay or wipe. The host does.
- A second implementation of angzarr in another language.
- Storing encryption keys.
- Noticing that a store was restored from an older copy. Its handlers' places in the streams must go back with it.
- A web interface for operators, for now.
- Trying out a "what if" beside the real history, for now. Whoever wants one copies the data into a separate deployment, without the real keys or the real reactors.

## Tenets

- **Small enough to hold in one head.** One person can know the whole design: this document and one short design for each part.
- **Cover the uncommon, not the far-fetched.** What will happen now and then in real use gets machinery. What takes a freak chain of events is documented and left for a person to repair, rather than given another moving part. The line may move if angzarr ever has to be bulletproof, which is hard to reach in an event-sourced system.
- **Order over progress.** A stream waits rather than skip an event.
- **Eventual over immediate.** Stale data is normal; work is not added to hide it.
- **Standards over our own.** An existing standard is used before anything is invented.

## System Design

### The words

A **stream** is the events of one thing, such as one order, in order.

A **page** is one command, event or fact. A **book** is just a group of pages, which can be regrouped into different books at any time without changing what they mean. A book keeps metadata together with its pages: the **cover**, which says which stream they belong to, and other related data, such as a snapshot to start from. The cover names the aggregate and the **root** (which order).

An event is identified by its cover and its sequence in the stream. Wherever a string is wanted, as in a log or a command line, a cover is written `order/<uuid>`, and an event `order/<uuid>#17`. Every language's library writes and reads this one form ([Aggregates](intent/aggregates/aggregates-design.md#a-cover-as-text)). A command or fact has no sequence yet, so its page also carries an **id**. The id tells a repeat from a conflict. The same id is the same message again: it is not applied twice, and is answered with the events it recorded. Another id with an outdated sequence is a sequence error, unless the command's type lets it pass. The recorded events are the only memory of ids, so a refused command is decided afresh. angzarr logs what became of each.

| Message | Means | Can it be refused? |
|---|---|---|
| **Command** | a request to an aggregate to do something | yes |
| **Fact** | something that already happened elsewhere, given to an aggregate to record | not by its business logic; angzarr rejects one that needs a value of a shredded subject |
| **Event** | what an aggregate recorded; never changed | no |

| Component | Its business logic | The outside world |
|---|---|---|
| **Aggregate** | decides on commands, records events | may read it, never changes it |
| **Projector** | builds a read model from events, or publishes them outside | only writes to it, and expects no answer |
| **Policy** | turns an event of its aggregate into commands or facts for any other; remembers nothing | none |
| **Process manager** | the same, across several aggregates and steps; remembers where it is. Elsewhere often called a saga | none |
| **Reactor** | does something outside, then reports what it found | acts on it and hears back |
| **Ingester** | turns an outside feed into facts | only reads it |

An **upcaster** is a helper, not a component. It is business logic that turns an old event, command, fact or snapshot into its current form, always one for one, since an event's sequence must name exactly one event, and a coordinator calls it when it meets one. It has no coordinator of its own and receives no messages.

### Components and coordinators

Every component has two halves. The **business logic** is the application's. Its **coordinator** is angzarr's: it loads and stores, delivers in order, retries, and has the final say on routing. The two talk only through the component's gRPC service. Components pass messages to each other through their coordinators, never directly: events over the **bus**, commands and facts by a gRPC call to the target's coordinator.

```mermaid
flowchart LR
  caller[Caller] -->|command| ac
  subgraph A[Aggregate]
    ac[Coordinator] <-->|gRPC service| al[Business logic]
  end
  ac <--> store[(Event store)]
  ac -->|events| bus((Bus))
  subgraph H[Policy, reactor, process manager]
    hc[Coordinator] <-->|gRPC service| hl[Business logic]
  end
  subgraph P[Projector]
    pc[Coordinator] <-->|gRPC service| pl[Business logic]
  end
  bus --> hc
  bus --> pc
  hc -->|"commands, facts (gRPC)"| ac
  pl --> model[(Read model)]
  reader[Reader] --> model
```

### Where it runs

The host makes two separate choices, and the business logic knows neither:

- **The bus**: in process, gRPC to another process, or a broker.
- **The store**: SQLite, or Postgres.

| | Embedded | Distributed |
|---|---|---|
| Coordinators | all in the application's process | one process beside each component |
| Calls to business logic | the gRPC service, without the network | the gRPC service, over the network |
| Usual bus | in process | a broker |
| Usual store | SQLite | Postgres |

Every bus passes one shared set of tests, and so does every store.

### The parts

| Part | Responsible for | Not responsible for |
|---|---|---|
| **Aggregates** | Accepting or refusing commands; recording events | Who hears of them |
| **Handlers** (projectors, policies, reactors, process managers) | Business reactions; choosing where their messages go | Delivery, order, retry |
| **Bus** | Who wants an event, order for each stream, repeats, gaps, waiting, retry | Carrying bytes; business meaning |
| **Host and transports** (in process, gRPC, NATS) | Assembling, starting and stopping an application; running its parts together or apart; moving events, reading them, and answering "done" or "again later"; saying whether a process is ready | Order, retry policy |
| **Store** | Events; separately, each handler's positions | Checking one against the other |
| **Management** | What an operator does: look, replay, skip, backfill, suspend, wipe, and ask for a shred | Anything automatic |
| **Code generation** | Component interfaces and wiring from the message definitions | Business logic |
| **Sealing** | Encrypting sensitive data for its subject, so that destroying the subject's key erases it | Holding the keys |

## Key Design Decisions

### Nothing sweeps the store
No start, connection or read lists or replays the store. The alternative, comparing every stream at a start or on connecting, floods the system exactly when it is weakest. The accepted cost: an event a handler was never offered, because of a crash or because the handler was away or came later, waits for its stream's next event or for a person.

### A reader reads what is there
A reader never asks for a read model to be brought up to date. There are two kinds of read model:

- **Kept**, in files or a database. It is whole after a restart, and can list and search.
- **Cached**, in memory, for looking up one thing by its cover. It is a projection known to be transient. A lookup that misses loads that one stream from the event store through the projector, and answers as if the data had always been there. It answers "does not exist" only after asking the event store. If the stream cannot be loaded, it says so.

A caller that must see its own write uses the synchronous command and names the projector, whose result comes with the answer. If the projector cannot answer, its error comes instead, and the command stands. Sent again with the same id, the command is not applied twice: the answer holds the events it recorded, and the projector's result only if the projector had still to handle them. Otherwise it says that they were already handled, and the caller reads the read model.

### A caller may wait for any handler, within one stream
A synchronous command, or the call for a wipe, an end or a shred, may name handlers of any kind to wait for. Each answers with what it made of the event: a projector its projection, a reactor what it did, a process manager what it recorded, and all but a projector what they decided to send; or with its error, which stops none of the others. The wait does not leave the stream: a message to another stream is reported as sent, not as accepted. Waiting for the whole chain of reactions was the alternative; one slow aggregate far down it would fail every caller, and hide what had already been done.

### Transient first, durable when it is needed
What a projector or a reactor knows of one stream may be transient, in memory, or durable, kept as a snapshot is. Changing between them is the host's choice and changes no business logic. That storage is limited on purpose: one entry for each stream, found by its cover. angzarr hands the handler its last entry with each event, keeps the new one, and answers readers who look up a projector's entry. A projector that must list or search keeps its own storage, and saves each event's sequence with its rows, so that it recognises one given twice.

Transient is the usual choice for prototyping and early development, and may stay the right one where streams are short and traffic is low, since a projector's miss reads a whole stream. A transient reactor starts empty after a restart: how far it got is always saved, so it never acts on old events again, and what it knew is gone. So **a reactor that must remember is durable**, and one may stay transient only if its actions are idempotent, since its last one may be done twice.

### A reactor is asked before it acts
After an interruption angzarr cannot know whether a reactor's last action took place. So before each action it asks the reactor whether that was already done. Only a reactor declared idempotent is not asked. This makes a repeat rare, not impossible.

### Shredding destroys a key, and is recorded
The key is destroyed first, so nothing can read the data again; it then reads as erased, and never as a failure. Then angzarr records a sensitive-data purge event in every stream that held the data, one that has ended included. It finds them in an index of where encrypted values are. The event names the subject's id and nothing of its data. It reaches every handler as any other does, and a policy or process manager may carry it further. What angzarr keeps for a handler loses only the encrypted values. A shred cut short is finished by asking again. Destroying the key alone was the alternative; copies that handlers made in the clear would stay.

### A stream can be ended
A person, or the aggregate itself, can end a stream. Its events stay and can be read; it takes no new command or fact, its sender is told why, and its handlers are told that it is over. Leaving this to each aggregate's own refusals was the alternative; angzarr and the handlers could then not tell that a stream is finished.

### A handler is known by its name
angzarr keeps a handler's place in each stream under its name. A new name is a new handler: it begins each stream at its first event, or at a time the host sets, when that stream next has an event or a person asks for a backfill. That is also how a read model is rebuilt after its projector was wrong: the corrected projector gets a new name and is backfilled beside the old one, and a person then moves its readers over with an alias, while everything runs. Starting the old one again was the alternative; its model would be incomplete until the end.

### What reacts belongs to one aggregate
Each aggregate is a domain of its own. A policy and a reactor each follow the events of exactly one. Only a **process manager** reacts to several: working across aggregates is its purpose. A policy, a reactor and a process manager may send commands and facts to any aggregate. Letting any handler react to several was the alternative; it joins domains where nobody sees it.

A projector may follow several, because it decides nothing and sends no commands. Order holds within each stream; between aggregates none is promised.

Where a component runs has nothing to do with this: it may follow an aggregate from another process.

### Decisions belong to aggregates
No component decides from a read model something that would be wrong if the model were stale. It sends a command, and the aggregate refuses it if need be.

### One bus, with transports beneath it
Local and distributed delivery share one implementation of order, waiting and retry. Separate delivery code for each would behave differently, and applications could not switch.

### Failures are transients or bugs
A **transient** passes by itself, such as a database that is away: angzarr tries again, with growing pauses. A **bug** does not, such as a fault in the business logic or an event it cannot read: it is not tried again, but saved with its cause, alerted, and left for a person: after a corrected release they replay it, or have the handler skip it. A restart does neither. Logic that crashes or hangs is retried like any transient, and alerts like one. Trying everything again was the alternative; it repeats a bug, and a reactor's outside effect, for nothing. A refused command is neither: it is an answer, given to its sender. A bug met by a client's own call is alerted too, but nothing is saved: the client gets the error and still holds its command. Once a failure is a bug, or a transient has outlasted a few quick tries, angzarr alerts as loudly as it can, at every failure. Grouping and quieting alerts is monitoring's work.

### A stuck stream waits, and says so
While an event or message is stuck, everything behind it in that stream waits, for that handler alone; readiness shows it. The bus hands over the next one only when the handler has acknowledged the one before. One that arrives ahead of its turn is answered "out of sequence": a synchronous call then brings the handler up to date first, and an asynchronous one waits behind what is blocking it. Nothing passes a stuck message until it is handled, or a person has the handler skip it. No failure stops a whole handler; only a person may suspend one.

### Components communicate by passing messages
Business logic only answers with messages; it never calls another component. Coordinators carry them. **Events** go over the bus, to whoever wants them. **Commands and facts** go to one aggregate, by a gRPC call to its coordinator, and the answer comes back the same way: accepted, or refused. If the target is away, the message waits and is tried again; an outbox keeps it through a crash. Sending commands through a broker was the alternative; every aggregate would need a queue of its own, and a way back for refusals.

### The coordinator has the final say
Business logic chooses which aggregate and root a message is for. Everything after that (delivery, sequence, storage) is the coordinator's.

### Waiting for a time is an aggregate's work
angzarr's core knows no timers. "If no payment arrives within 15 minutes" is a command to the **scheduler**, an ordinary aggregate that angzarr brings and an application deploys if it needs one: a policy or process manager sets an alarm there or cancels it. A clock outside angzarr says when an alarm is due, and the target aggregate is given that as a fact with a fixed id, so a repeat is recorded once. Time is thus an input like any other, and replaying old events never looks at a clock. Timers inside a process manager's coordinator were the alternative; they would be state that no stream records.

### The host is in control
angzarr opens no connections, reads no settings and starts nothing by itself. The host hands these in.

### Business logic is driven through gRPC
All of an application's business logic, in any language and of every kind (aggregate, projector, policy, reactor, process manager, ingester, and the upcaster that helps them), implements a gRPC service defined in the specification, and angzarr drives it only by calling that service. Business logic in the same process implements the same service and is called without the network, never through a second interface. A native interface for each language was the alternative; each would drift from the others.

## Success Metrics

- No start or connection, and no read of a kept read model, gets slower as the store grows.
- Every moving part in the code traces to a rule, and every rule to these documents. One that does not is removed.
- The code gets dramatically smaller.

## References

- Wire contract and scenarios: the `angzarr-project` repository (`proto/`, `features/`). A requirement is a Gherkin `Rule:` there.
