---
parent: high-level-design
prefix: GEN
---
# Code generation

## Purpose
An author declares components in message definitions (`.proto` files) and writes business logic. This part makes
everything between the two, a typed client for callers, and a new project to start from.

It does **not** decide what happens to a message when the component runs (Aggregates, Handlers, Bus), how a component
joins a running system (Platform), or how sensitive data is encrypted (Sealing). Nothing it makes holds a rule of
angzarr's. The words stand in the [high-level design](../../high-level-design.md). The rules are in the feature files,
as `@GEN-...`. What `[proposed]`, `[open]`, `[inferred]` and *(planned)* mean stands there too.

## More words
| Word | Meaning here |
|---|---|
| **Declaration** | What an author writes in the message definitions to say what a component or a message is to angzarr. |
| **Description** | What a running component answers when its coordinator asks what it is. |
| **Generated file** | Made again at every build, and edited by nobody. |
| **Starter file** | Written once for an author, who owns it from then on. |

## What an author declares
| About | Declared | Needed because |
|---|---|---|
| **A component** | its name and its kind; for an aggregate also the message that holds its state, if angzarr is to keep a snapshot of it | the name keeps its position in each stream |
| **An aggregate** | its commands and facts; which events each may record; which refusals a command may give; what an outdated command meets | its coordinator checks every answer against this |
| **An event** | only which events it does not conflict with, if any ([conflict detection](../../prior-art.md#conflict-detection)) | its coordinator can then stack commands |
| **An ingester** | the facts it may hand in; no command, no delete and no event | its coordinator refuses to take in others |
| **A handler** | the events it follows, and the messages it sends, a delete included, but never a shred; one that names a delete starts in a delete build alone; for a reactor, whether it is idempotent | the generated code passes over all other events, and its coordinator refuses to send other messages |
| **A field** | that it names the message's stream; that it holds a sensitive value *(planned)*; in a fact, that it is part of the id | generated code can then address, and seal, the message |

Marks, and the two names that are saved, a component's and an aggregate's, are standard [Protobuf](../../prior-art.md#protobuf) options. **Another type is
referred to by a field**, in a nested message with a fixed name, so `protoc` finds a wrong one. No data is ever put in it.

```proto
message PlayerTablePolicy {
  option (io.angzarr.v1.component) = { component_name: "policy-player-table" policy: {} };
  message Follows { MoveDecided move_decided = 1; }
  message Sends   { Hit hit = 1; Stand stand = 2; }
}
```

The other fixed words are `Takes` for an aggregate, `Emits` for a command or fact, `Refuses` for a command, and `Keeps` for
an aggregate's state and `CommutesWith` for an event. A component's declaration stands in a file of its own, in the same package, since
files may not import each other in a circle.

An event says neither who records it nor who follows it, so a reaction is added without touching the aggregate. Everything
that can be worked out is worked out, and cannot be stated as well: two statements of one thing can disagree. The aggregate
that records an event is worked out from the commands and facts that emit it, and the aggregates that a handler follows from
its events. A policy or a reactor with events of two is refused.

A command, a fact and a refusal stand in the package of their aggregate: together they are its contract. Its state may
stand elsewhere, so that it can change without a new version of the commands. So may an event, and any type that a
message holds: a package may hold types alone. A fact that any aggregate may take, such
as the scheduler's, names no aggregate. It stands in its sender's package, and each aggregate that takes it lists it
among its facts. The fact says nothing of what an aggregate records, so the aggregate does, in a message that it nests under
the fact's name:

```proto
message Order {
  option (io.angzarr.v1.component) = { component_name: "agg-order" aggregate: {aggregate: "order"} };
  message Takes {
    PlaceOrder place_order = 1;
    io.angzarr.scheduler.v1.RecordAlarm record_alarm = 2;
  }
  message RecordAlarm {
    message Emits { OrderCancelled order_cancelled = 1; }
  }
}
```

These are the only events that the fact is answered with. One for which nothing is recorded has an empty `Emits`; one of which
nothing is said is refused, and the build shows the line to add. So are two facts of one name in one aggregate.

An aggregate's name holds only ASCII letters, digits, `-` and `_`, and starts with a letter. Its component has a name of its own, which is that of its
streams with `agg-` before it: `agg-order` keeps the streams `order`. The names may be chosen otherwise, but then the chart and `angzarr.yaml` call one part by two names. The scheduler follows this too: its component is `agg-scheduler`, its streams are `scheduler`.

A message nested more than about 100 deep, which only one of a type that contains itself can be, is written but cannot be
read back. Such an event is stored, and its stream then takes no command; angzarr does not check it. So write a tree flat, as
a list whose entries name their parent.

A projector may answer messages to publish, and nobody has to declare what it publishes. Publishing is *(planned)*: today a projector
that answers such a message fails on that event, permanently, and the event goes on the DLQ
([Handlers, *Reading a projector*](../handlers/handlers-design.md#reading-a-projector)).

An [upcaster](../../prior-art.md#upcasting) is not declared: only its code knows which old types it takes, and it says so itself when asked. Its author
registers a function for each old type with the client library, and that function's shape gives exactly one message,
always of one type.

## What is made from it
**The description** holds the declaration, the marks on fields included, and the version of the build. Of the events that a
handler follows it names only the aggregates. Of the messages that a policy or a reactor sends it says which are facts that
any aggregate may take. The component answers with it unchanged, and its business logic is not involved.

**The version** must differ whenever the logic does. A snapshot of any other version is dropped, so an unchanged number
would keep a state that a mended release works out differently. So the application's build injects its version, and
angzarr uses it as it is. A build that adds the commit to the number cannot forget to raise it.

**Functions to fill in.** There is one for each message a component takes, with that message's own type, and one for
each further question its kind is asked, such as what follows a refusal. A reactor that is not idempotent has a second one for each event that it
follows, and for a refusal: its **verdict**, whether the act was already done (Handlers).
An aggregate has one more for each event it records, which brings the state up to date (a [decider](../../prior-art.md#decider)). It may
be left empty, but not left out, so an event added later cannot be forgotten.

An **ingester** has none. Its author writes any program, such as a web server or the reader of a queue, with as many tasks as they
like, and angzarr calls nothing of it. The generator makes the client that it hands its facts in by, to its own coordinator: a function for each fact
that the declaration names, in the form of an aggregate's client, and none for anything else. Done means saved, with the
coordinator; the aggregate records it after that, so the answer holds no events. It says whether the fact was taken in or was known:
the ingester keeps the ids that came in, for a while, and a repeat is not recorded again, whatever its type and its feed, and whichever stream it names now.
**Two facts from one record need two ids**, whatever their types: with one, the second is taken for a repeat. Two kinds of source:
- **One that keeps its own place**, as a webhook's sender does: `bank.record_paid(order).cents(100).send("t-1")`.
- **One read by position** is a **feed**, asked for by its name, which says where it stands. The place that it moves on to is said
  before the fact, `statement.at(number).record_paid(order).cents(100).send("t-1")`, and both are saved, or neither.

The client is cloned freely, and any number of tasks may send by it. A feed is read by one task: in two it does not compile. Of two that
asked for the same feed, as two copies of the program in a release, the second to send is refused, nothing of its call is saved, and it
asks again. Facts are handed in one at a time; a record that is two facts sends the first without the feed and the last with it.
In one program its coordinator is the application's own: the host registers the ingester by its generated descriptor alone
(`Registry::described_ingester`), and makes the client over `App::ingester`. In an author's own tests `testing::Intake` stands for it. In a pod of
its own the program makes the same client over `angzarr_component_serve::coordinator`, the socket of the coordinator beside it, and says
what it is by `Component::ingester` `[proposed]`; nothing else in it differs. `Components` has no field for an ingester, and the scaffold writes no file.

In Rust the interface also has `fold`, which nobody writes: a list of the aggregate's events, as `App::read_stream`, or `read_stream` in a client's own program, answers
them, folded by those same functions from a fresh state. So who shows or checks a stream folds it as the aggregate does.

What a function may answer is a closed choice: the events or refusals declared for that command, or the messages
declared for that handler. Several events are answered as the list that they stand in; a list of any of the aggregate's
events is no answer. Two commands, or two facts, of one aggregate that record the same events have one type of answer, if
neither command can be refused or both with the same single refusal; one with several refusals has a type of its own. It is named after the one that the aggregate takes first; the other's name is another name of it. What a handler answers to a refusal, its [compensation](../../prior-art.md#compensating-transaction), is one fact of the aggregate that it follows, or none; no target is named. A fact's function has no way to refuse.
Any answer of an aggregate may also end its stream, or be the end alone, and nothing can be added after that; no message
declares it. In Python it is `end_stream()`, last of the events in the list.
- **In a language that is checked before it runs**, a wrong or a missing answer does not build.
- **In any other**, such as Python, a missing function stops the component from starting `[inferred]`. A function that
  ends without an answer has failed; it has not answered "nothing". A wrong answer is caught by the coordinator, which
  checks every answer in any case.

**A shred, a delete and an end** reach every handler of the stream. Its generated interface has a function for a delete and one
for an end, and, where an event that it follows holds a marked field, one for the shred *(planned)*. Each fails with
"unimplemented" until the author writes it. So the project builds, and the first one leaves a dead letter and an alert. This
default is generated code, not a starter file, so it is there too when a marked field comes later. The starter file has both
functions too, and `--missing` adds them to a file that lacks one: each is **one line to delete**, whose text says so, over code that does
nothing. Until it is deleted that line fails when it is run; in Rust it also shows as a warning at each build
(`unwritten!`). Every other function that the author has not written, and that can fail, has the same line in Rust. A reactor's verdict on a delete or an end
may be left unwritten without that, and is then *deliver*; what it costs, Handlers says. A shred where no followed
event holds a marked field is passed over `[proposed]`.

**The same list each time.** The messages of one answer are sent in no fixed order. But those of one type to one stream must be
listed alike each time the logic is asked, so never straight from a set or a hash map. After a crash the logic is asked again, and a message is known by its
rank among them: listed otherwise, one is done twice and another is lost. No language can check this, so the text beside
each generated function says it.

**The wiring** is one generated adapter for each component, between its gRPC service and these functions. It picks the
function by the message's type, and folds the events into the state. For an event that a handler does not follow it answers that
there is nothing to do. Between two Rust components in one program it
passes the message as the object it is; for that, an application's message types are generated once and shared. The list of a project's components is generated too, and asks for the logic of each, by its name (`Components { .. }` in
Rust, keyword arguments in Python): a value that the author's own `main` built, with whatever it needs. So one that was added
and not connected does not build, or does not start.

A policy, a reactor or a projector may be connected several times, each time with a name and a value of its own; the declared name is
the default. The positions and dead letters of each are kept under its name. An aggregate may not: its name is where its streams are.

**One call makes all of it** (`angzarr_build::generate()` in Rust), at every build, from every message definition in the
project's `proto/`; so a file that is added is in no list. What it makes is one file, and one line
(`angzarr_embedded::include_generated!()`) makes it part of the crate. Another layout, or a component that its author
wires by hand, is said to a builder.

**A type is generated once**, in the crate that has its definition, a package of types alone as any other. A crate hands
its definitions, and where their types are, to the crates that depend on it; so an import is found, and its types are the
other crate's, without a table. In Rust that is the metadata that Cargo hands on for a crate with a `links` key. An import
that no crate has, and a package that two hand out, are refused. Policies and reactors between the aggregates of other
crates can be a crate of their own, which then has no types.

**Addressing.** Where an author marked the field that names a message's stream, the generated code takes the root from
it. If that field is empty, the message is refused. Where none is marked, it asks for a root of the target's aggregate,
or, for a fact that any aggregate may take, for the aggregate too. A root of another aggregate does not
build, or, in a language not checked before it runs, is refused when it is given.

The marked field holds either the root itself or, if it is text, a **business key** from which the root is computed. It
is computed alike everywhere, and for good: another result would start a second stream for the same thing. A business
key must not be sensitive data: a root made from an email address points to its owner in every event, forever, and no
shred reaches it. It is in every trace too (Management, *Traces*). This page and that one warn of it; angzarr checks nothing, and refuses nothing.

**Times and durations.** A field that holds an instant or a duration has the type that the language's best library for time gives
it: in Rust [jiff](../../prior-art.md#jiff)'s `Timestamp` and `SignedDuration`, which can be compared and calculated with. A
message with an instant that does not exist, or that this type cannot hold, is refused as one that cannot be read. The cost: in
Rust the last day or so of the year 9999, which Protobuf allows, cannot be used to say "never". Wherever the Rust library takes a
duration, it takes either jiff's or Rust's own; a negative one counts as zero. In JSON, too, both are read and written by jiff: where it reads
more or less than Protobuf's JSON allows, that is accepted, and what it writes, other languages can read.
In Python it is not a library but the standard library's own `datetime` and `timedelta`, since every Python program has them. `[proposed]`: always with the zone, UTC; one without a zone is refused as the author's mistake; and
digits beyond the microsecond are lost, also those of a time that Rust wrote. A time that angzarr gives, when an event was
recorded or a message accepted, has none (Platform, *One time for everything*), nor has one worked out from it in whole
microseconds. An author who puts a finer one in a message, from a clock of his own for instance, gets it back
from a component in Python cut, and it is then no longer equal to the one he sent.

**The parts of an id.** An author may mark the fields of a fact that say which one it is, as the field that names its
stream is marked. A fact sent without an id is then known by those fields (Aggregates). A command's fields
cannot be marked so: its caller gives the id. A sensitive field cannot be a part, since its value could be guessed from
the hash. Changing the marks of a released type is a break: a copy sent before and one sent after would count as two.

**The typed client** gives a caller one function for each command and fact. Where no field of the message is marked as its stream's, the caller names the root. He gives the id and a time
limit. In a language without named arguments, such as Rust, the function gives a
builder: one step for each field, then the sending. A field that is missing is an error that names it, and nothing is
sent.

**What a policy or a reactor sends is built the same way**: a function for each message of the target, a step for each
field, then the sending. It takes no id, which angzarr makes, and its answer is not waited for: it gives back the
outputs, so several messages are one chain. A compensation is built so too, and names no stream.

```rust
Outputs::new().reserve_stock(stock).item(&event.item).quantity(2).send()
order.place_order(root).item("lamp").quantity(2).send(id).await?
Ok(Compensation::new().record_shortage().left(refused.left).send()?)
```

A message that the handler's declaration does not list, or a root of another aggregate, does not build. Nor does a
chain without its last `send()`.

In Rust these functions are a trait of the target, `<Aggregate>Outputs`, or `<Fact>Outputs` of a fact that any aggregate may
take. If the target is in another crate, a line brings them in:

```rust
use shop::domain::shop::v1::OrderOutputs as _;
```

If two targets each have a message of one name, say `Cancel`, and both traits are brought in, the compiler cannot tell
their functions apart, even if the handler sends only one of them. Then bring in one trait alone, name it in the call,
`OrderOutputs::cancel(outputs, root)`, with its `use` line without `as _`, or send the message whole.

**What the builder gives up.** In Rust the compiler does not find a field that nobody gave, nor one that was added to the
message later:

- One that must have a value is found when the code runs. A caller gets an error; in a handler nothing is sent, and the
  event becomes a dead letter that names the message and the field.
- One that may be left out, a list or a map is **found by nobody**. Compare whole messages in a policy's tests.

**A message may also be sent whole**, in every place where one is sent, and in one chain with those that are built. Then
the compiler finds both. Use it where a policy copies many fields, or a message grows often:

```rust
Outputs::new().send_to(stock, ReserveStock { item, quantity: 2 })
order.send_to(root, PlaceOrder { item, quantity: 2 }, id).await?
Ok(Some(RecordShortage { left }))
bank.send_to(order, RecordPaid { cents: 100 }, "t-1").await?
statement.at(number).send_to(order, RecordPaid { cents: 100 }, "t-1").await?
```

`send` is for a message that marks the field that names its stream, `send_to` for one that marks none, and
`send_to_any` for a handler's or an ingester's fact that any aggregate may take. The id, the options and the answer are those of the
builder.

**The message and its sending are two objects.** The builder holds the message's fields alone. What a caller says about
the sending is in a second one, the same for every message: the id and the time limit, and, if he wants them, a
sequence for a command, a correlation and the handlers to wait for. Where the id and the limit are all, he gives them
directly.

**A name that the generated code has itself** is refused, with an error that names the author's field, message or event:
nothing is renamed silently. One exception: a message named like a function that sends (`Send`), or, for a handler, like
another function of its outputs (`Delete`), only has no builder there. Nor has a handler or an ingester one for a fact
that any aggregate may take and that has a field `send`. It is sent whole, and the generated text says so.

**We prefer builders where a language has no named arguments.** Every value then stands beside its name, so two of the
same type cannot be swapped unseen, and a message's fields may be reordered. A language with named arguments, such as
Python or C#, uses those instead. The generator serves many languages, and so a call names the same fields in each of
them, in the form that is usual there.

**The answer.** A command's answer is accepted, with its events, or refused, with one of the
refusals declared for it. A caller may name handlers of any kind to wait for, and is given what each answered, or its
error.

An accepted answer can come without its events, where they are too large for what carries it. Asking for them is then an
error that says so, and never an empty list, which means that nothing was recorded.

**Sensitive values** *(planned)*. In the generated code a marked field is a `Sealed`, whose shape is Sealing's. One is made only
from the value and its subject's id together, and the id has a type of its own. So logic or a caller that names no
subject does not build, or, in a language not checked before it runs, is refused by the coordinator.

**The marks go into the description** *(planned)*, for every message that the component takes, records, sends or keeps as its state: by
the field's number, and for a field inside another message by the path of numbers down to it `[proposed]`. They tell
the coordinator that the component needs a key store. That a marked field is empty in the message the library checks, by the same marks; logic written without
it has no such check (Sealing). A message inside a field that may hold any type is not covered, since nothing
tells of its mark.

A mark *(planned)* is refused on a root, on anything below a map's value, inside another marked value, in a refusal, and in a type
that contains itself, which has no such path. Generation cannot see the past, so it is the author who keeps marks off
types that were ever released. A full marked field met in an old event is a permanent failure, by a name of its own.

**JSON forms** of messages can be generated by a library module that an application may call. angzarr itself does not
use it; it is kept because applications build on it.

**An edition.** The wiring of every handler refuses an event that names an edition, before any of the author's code
runs. So a program built today can never take a trial for the real thing ([Editions](../editions/editions-design.md))
`[proposed]`.

## When a declaration is wrong
The check looks at all the definitions of one generation, before anything is written. An error names the declaration and
the mistake, by the same stable name that a platform uses when it meets that mistake at a start. What only the whole
application shows, such as one name used by two separately built components, is the platform's to find.

Refused are, among others: a nested message in a component's declaration that is none of the fixed words; in a
command, fact or event, one that is none of them and that no field uses; an event that commands of two aggregates emit; and
a handler that follows an event that nobody emits. If that event's aggregate is generated elsewhere, there is only a warning.

A declaration that works, but is seldom meant, is generated, and `angzarr lint app` warns of it: a command that can never be refused (is it a
fact?), a ring of handlers that feed each other, or an aggregate that takes and records nothing. A ring may be meant, as
in a game, so it is no error.

## The client library
It is small: only what is the same in every generated file, or what a caller of any aggregate needs.

- **It computes a root** from an aggregate and a business key.
- **It writes a cover, or an event, as text, and reads it back** *(planned)*, with one function that refuses any other spelling.
- **It reads a failed call**: what went wrong, by its stable name; and *(planned)* whether sending the same message again may help, and
  whether it may have been recorded.
- **It holds the type `Sealed`.** *(planned)*
- **In Rust, it gives up a call after 30 seconds**, unless the client, or the one call, says otherwise.

**What the caller hands it** is a connection, set up as the caller likes. The library
makes none, reads no settings, and never sends again by itself; gRPC can do that, if the caller sets it up.

**An id is never random**, and the library makes none. For a command it is a required argument. So it is for a fact,
unless its type marks the parts of its id: then a caller may leave the id out, and the library makes it
from them. So a message can always be sent again, by the caller or by gRPC, and is not done twice. The text
beside each generated function says: use the outside system's id if there is one; and where the id may be left out, that two facts
of one stream which are alike in those fields count as one. A sequence that the caller left out is
not added either, since it would be judged as if chosen.

Reading events back needs no library: that is a plain gRPC service. Business logic is functions from values to values,
so its tests need no helpers.

## Languages
Every language but Rust is *(planned)*.

The generator is one program, in Rust, with one reading of the declarations and one output for each language. Rust and
Python come first, as the proof that angzarr works across languages; others follow, such as C++, C#, Go, Java and
TypeScript. So no rule leans on what only one language can do. Where the rules tell languages apart, they ask only
whether a program is checked before it runs.

A further language needs an output of the generator, the small client library, and a pass in the shared scenarios.
Nothing else changes. Until then, business logic in it implements the plain gRPC service with the standard tools, and
hands over the description that the generator made.

**One repository** holds the specification, the runtime, the generator, the client libraries and the examples, laid out
by kind and then language, as in `src/client/python`. Each such directory is an ordinary project of its language. **One
version** covers it all, so one number means one contract in every language.

**Without Rust** *(planned)*. The generator is a finished program, which an author installs with his own language's tools: for Python the package `angzarr-cli` on PyPI, for Linux and macOS, Intel and Arm. It is also to come as a container image that
holds `protoc`, `uv` and every other tool that writing a project needs, so that its user installs nothing but a container runtime. The image comes after the generator writes whole Python projects, which settles what the tools are.

**In Python** the library is `angzarr`, installed and imported under that name. angzarr's own messages are at `angzarr.proto` in it, since their first folder, `io`, is a module of Python's own.

## A new project
One command makes a project that builds: message definitions compiled, functions waiting to be filled in, and, in Rust,
a small program that starts. A project in another language gets instead the program that serves its components, and the
file that sets up the program angzarr supplies *(planned)*. It has no Rust in it. The project names the version of the generator that
wrote it, for everything it takes from angzarr.

Starter files are the author's at once. A second command writes them for one component that the author names, and
refuses if one is there already. The platform's file is a starter file too, so that command shows the lines to add to it
`[proposed]`. A build never writes, changes or deletes one. A message added later shows up as a function that the build,
or the start, says is missing.

**A drawing of an application** *(planned)*: `angzarr graph` draws the components of a project and what passes between them from its message definitions, as a [Mermaid](https://mermaid.js.org/) chart.

## Decisions
| Decision | Refused | Why, and the cost |
|---|---|---|
| Declarations stand in the message definitions | A language's own annotations; a separate file | One place, read alike in every language. |
| A declaration refers to a type by a field | By its name, as text | `protoc` finds a wrong one. The cost: fixed words, and a small unused type for each list. |
| The handler names its events | The event names its handlers | A new reaction must not edit the aggregate. The cost: an event's definition does not show who follows it. |
| A library's types for time are shown to authors | Protobuf's own; a type of angzarr's | Protobuf's have no order and no arithmetic, and one of our own would be a small copy of the library. The cost: a new major version of the library is one of ours |
| Python's times are its standard library's | A better library for time, as in Rust | Every Python author knows them, and no package is added. The cost: microseconds, where Rust has nanoseconds; so angzarr gives no finer time in any language |
| The generator is installed as a finished program *(planned)* | Built from source by each author | He needs no Rust. The cost: angzarr builds it for each operating system and processor |
| Generated wiring for each component | A router library in each language | Nothing written by hand drifts between languages. The cost: more generated lines. |
| One event declares that it and another do not conflict | Both declare it | One line for each pair, and no check that two lists agree. The cost: whoever changes the other event does not see the promise. |
| A sensitive field keeps its own type, and is marked *(planned)* | A wrapper message for each sensitive value | The type still says what the value is. The cost: a library that ignores the mark would send it in the clear, so all pass one shared test. |
| A clashing name is refused | An underscore after it | The author sees his own names everywhere. The cost: he renames a field that another language would have allowed. |
| A message is built, or sent whole, in every place alike | One form alone; a builder that counts its fields as it is compiled | The builder reads alike in every language; the whole message keeps the compiler's check. The cost: two forms to know, and a field that the usual one does not miss. |
| Inputs that record the same share one type of answer, but for a command with several refusals | A type for each input | One function answers both. The cost: an event added to one input parts the types, and such a function no longer builds. |
| The build reads a folder, and finds other crates' definitions by itself | A list of files, and a table of where each package's types are | Nothing is said twice, or forgotten. The cost: a Rust crate that hands on its definitions needs a `links` key, by which Cargo refuses two versions of it in one program, and the crate that names their types must depend on it directly. |
| A command's id comes from its caller; a fact's from its sender, or from marked fields | A random one when the message is built | Sending again is safe, for a command built anew too. The cost: each caller needs an id to give. |
| One repository, by kind and then language | One for each language; `src/main/{language}`; language first | A contract change is one commit, and what must stay alike stands side by side. The cost: it is tested with every language's tools, and a folder that moves breaks users of Go, Python and C++. |
| One version for all | A version for each library | One number to compare. The cost: a mended fault in one library releases them all, and a break in one is a major version for all. |
| An unwritten delete, end or shred *(planned)* fails when it is first needed | A build error; pass it over | A copy that was not erased is never overlooked. The cost: its author learns so only then, and one that has nothing to do must say so. |
| Another language's project gets a file for the supplied program | A small Rust program | Its author needs no Rust. The cost: a component missing from that file is not run, and the start does not say so; `angzarr scaffold app` and `angzarr lint app` do. |
| Starter files are written once, by a command | The build adds missing files or functions | A file that its author deleted cannot be told from a new one. The cost: one command for each new component. |
| The application's build injects its version | angzarr works one out as a hash of the source code | It is the version that people know, and says which build ran. The cost: a build that does not raise it keeps snapshots that may be wrong. |

## Relies on
| Part | Heading, rule | For |
|---|---|---|
| Aggregates | From arrival to answer, AGG-DECIDE-002, -003; Repeats and conflicts, AGG-SEQ-001, AGG-REPEAT-001; State, snapshots and old events, AGG-STATE-002; Failures, AGG-FAIL-001; A cover as text; What is kept about each message, AGG-RECORD-001 | Checking an answer; ids; the version; upcasters |
| Handlers | What each kind is asked, and answers, HANDLER-FOLLOW-001, -SEND-002, -REFUSED-001, -ACT-001; Reading a projector, HANDLER-READ-001; Deletes, ends and shreds, HANDLER-DELETE-001 to -003, -END-001, -SHRED-001 | The functions of each kind |
| Bus | How it works, BUS-ORDER-001, -002, BUS-CALL-001 | One event in each call; order; waiting |
| Sealing | Marking; What the logic is given, SEAL-VALUE-001, SEAL-ERASED-001; The shred, SEAL-SHRED-001 | What may be marked; `Sealed` |
| Scheduler | How it works | A fact that any aggregate may take |
| Platform and transports | What the platform hands in, PLATFORM-GIVEN-001; One process, or many, PLATFORM-OBJECT-001; Business logic, wherever it is, PLATFORM-CALL-001, -UPCAST-001; Start and stop, PLATFORM-START-001; Reading events | The supplied program; the description; what a call says |
