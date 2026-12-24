---
parent: high-level-design
prefix: GEN
---
# Code generation

## Purpose
An author declares components in message definitions (`.proto` files) and writes business logic. This part makes
everything between the two: the functions the author fills in, the wiring to the component's gRPC service, the component's
description, a typed client for callers, and a new project to start from.

It does **not** decide what happens to a message when the component runs (Aggregates, Handlers, Bus), how a component
joins a running system (Host), or how sensitive data is encrypted (Sealing). Nothing it makes holds a rule of angzarr's:
if a generated line had to change because delivery, order or retry changed, that line would be in the wrong place. The
words stand in the [high-level design](../../high-level-design.md). The rules are in the feature files, as `@GEN-...`.

## More words
| Word | Meaning here |
|---|---|
| **Declaration** | What an author writes beside a message, as a standard Protobuf option, to say what it is to angzarr. |
| **Description** | What a running component answers when its coordinator asks what it is. |
| **Generated file**, **starter file** | Made again at every build, and edited by nobody; or written once for an author, who owns it from then on. |

## What an author declares
| About | Declared | Needed because |
|---|---|---|
| **A component** | its name, its kind, and the message that holds its state, if angzarr is to keep it (a snapshot, or a projector's or reactor's entry); with none declared, the state is a type of the author's own, made from the events each time `[inferred]` | the name keeps its place in each stream |
| **An aggregate** | its commands and facts; which events each may record; which refusals a command may give; what an outdated command meets; which events do not conflict | its coordinator checks every answer against this |
| **An event** | the one aggregate or process manager that records it | the aggregate a handler follows is worked out from it |
| **A handler** | the events it follows, and the messages it sends, a wipe included; for a reactor, whether it is idempotent | its coordinator asks for these events, and refuses to send others |
| **A field** | that it names the message's stream; that it holds a sensitive value | generated code can then address, and seal, the message |

A handler lists the events it follows, as it lists what it sends. An event says nothing about who follows it, so a
reaction is added without touching the aggregate. Everything that can be worked out is worked out, and cannot be stated as
well: two statements of one thing can disagree.

A command, a fact and a refusal stand in the package of their aggregate: together they are its contract. Its state may
stand elsewhere, so that it can change without a new version of the commands.

A projector that declares a state answers that state, and one that declares none may instead answer messages to publish,
in the type that angzarr has for that. So nobody declares what a projector publishes, and it cannot do both. An ingester
is kept as a kind, and not designed yet.

An aggregate's name holds only ASCII letters, digits, `-` and `_`, and starts with a letter; a name with anything else
is refused `[proposed]`.

An upcaster is not declared: which old types it takes is known only to its code, and it says so itself when asked. So
nothing is generated for it: its author registers a function for each old type with the client library, and that
function's shape gives exactly one message, always of one type.

## What is made from it
**The description** holds the whole declaration, the marks on fields included, and the version the component was built as.
**The version must differ whenever the logic does**: snapshots of any other version are dropped, and an unchanged number
would keep a state that a mended release works out differently. So the build takes it from what it was made from, not from
the package's number, which people forget to raise. The cost: snapshots are dropped after any rebuild from changed
sources. The description is the same whatever the language. The component answers with it unchanged, and its business
logic is not involved.

**Functions to fill in.** One for each message a component takes, with that message's own type, and one for each further
question its kind is asked, such as what follows a refusal, or whether an outside effect already happened. An aggregate
and a process manager have one more for each event they record, which brings the state up to date; it may be left empty,
but not left out, so an event added later cannot be forgotten. With the message each function is given its stream, its
cause, its sequence if it has one, and its time; a reactor also gets the key it passes outside. What a function may answer
is a closed choice: the events or refusals declared for that command, the messages declared for that handler. A fact's
function has no way to refuse. In a language that is checked before it runs, a wrong or a missing answer does not build.
In one that is not, such as Python, a missing function stops the component from starting `[inferred]`, a function that
ends without an answer has failed rather than answered nothing, and a wrong answer is caught by the coordinator, which
checks every answer in any case, since logic may be written without the generator.

**A shred, a delete and an end** reach every handler of the stream. Where an event that a handler follows holds a marked
field, its generated interface has a function for the shred, which fails with "unimplemented" until the author writes
it. The project builds, and the first shred leaves a letter and an alert. This default is generated code, made again at
each build, not a starter file, so it is there too when a marked field comes later. A delete, an end, and a shred where
no followed event holds a marked field are passed over if nothing is written for them `[proposed]`.

**Order matters in an answer.** Messages of one type to one stream must come in the same order each time the logic is
asked, so never straight from a set or a hash map: after a crash the logic is asked again, and a message is known by its
place among them. In another order one is done twice and another is lost. No language can check this, so the text beside
each generated function says it.

**The wiring** is one generated adapter for each component, between its gRPC service and these functions. It reads the
message, picks the function by the message's type, folds the events it was given into the state, and writes the answer.
It is the same for a component in the application's own process, but that between two Rust ones there it passes the
message as the object it is. For that, the message types of an application are generated once, and its Rust components
share them `[inferred]`. There is no router library beside it: the generator already knows every type, so nothing need
be looked up or registered while running. The list of a project's components is generated too, and asks for the logic of
each, so one that was added and not connected does not build, or does not start. The functions need no gRPC library;
only the wiring of a component in another process uses one.

**Addressing.** Where an author marked the field that names a message's stream, the generated code takes the root from it.
If the marked field is empty, the message names no stream and is refused. Where none is marked, it asks for a root of the
target's aggregate; a root of another does not build, or, in a language not checked before it runs, is refused when it is
given. The marked field holds either the root itself or, if it is text, a business key from which the root is computed.
Whether a message goes out as a command or a fact follows from its declaration. A root made from a business key is
computed alike everywhere, and for good: another result would start a second stream for the same thing. **A business key
must not be sensitive data**: a root made from an email address points to its owner in every event, for ever, and no shred
reaches it.

**The typed client** gives a caller one function for each command and fact. The caller names the root, and may state an
id and a sequence. A command's answer is accepted, with its events, or refused, with one of the refusals declared for
it. A caller may name the handlers it waits for, of any kind; it is given what each answered, or its error.

**Sensitive values.** In the generated code a marked field of type `T` is a `Sealed<T>` in Rust, and the like in Python:
either held, with the value and its subject, or erased, with its subject. So its type tells the author that it is
sensitive; taking the value out is one plain step. A field that was never set is absent, which is neither. Printing or
logging one shows neither value nor subject. One is made from two things, the value and the subject's id, and the id has
a type of its own, so the two cannot be mixed up. There is no way to make one from the value alone, so logic that names
no subject does not build in a language that is checked before it runs; in any other, the coordinator refuses the value.
The same holds for a caller that sends one in a command. The value leaves beside the message, with its subject, and its
field stays empty, so nothing has to be searched for.

**A marked field that is filled in directly is refused.** The description names the sensitive fields by number, as it
names the root field, for every message that the component takes, records, sends or has kept for it. The generator writes
them there from the marks. The coordinator looks at those fields alone, and refuses a message in which one is filled in,
before anything is stored, with an error that names the field. It holds in every language, for logic written without the
generator too, if it hands over the generated description. A component whose description names none is not covered, and
neither is a message inside a field that may hold any type: nothing tells the coordinator of the mark.

**Marks inside messages.** A marked field in a message within a message, single or repeated, is named by its path: the
number of each field on the way down, and its own. The coordinator looks into every element of a repeated one. A message
type that contains itself has no such path, so a mark in one is refused at generation. `[proposed]`

A marked list or map is one value of one subject. Data of several subjects goes into a repeated message with the mark
inside it, and each value there names its own. Who reads a message finds the value, or that it was erased, or, where
events are only shown, that it is there but closed; none of these looks like a field that was never set. A mark is never
added to a message type that was ever released, a command's or a fact's included: one release would take for clear what
another takes for marked, and old events hold the value in the clear. The marked field comes in a new type, and for an
event an upcaster names the subject `[proposed]`. Generation cannot see the past, so this is the author's duty; a full
marked field met in an old event is a bug, by its own name. A mark is refused on a root, on anything below a map's
value, inside another marked value, in a type that contains itself, and in a refusal.

**JSON forms** of messages can be generated by a library module that an application may call. angzarr itself does not use
it.

## When a declaration is wrong
The check looks at all the definitions of one generation, before anything is written. An error names the declaration and
the mistake, by the same stable name that a host uses when it meets that mistake at a start, so an author looks it up
once. What only the whole application shows, such as one name used by two separately built components, is the host's to
find.

A declaration that works, but is seldom meant, is generated with a warning: a command that can never be refused (is it a
fact?), a ring of handlers that feed each other, or an aggregate that takes and records nothing. A ring may be meant, as
in a game; so it is never an error.

## The client library
Small: only what is the same in every generated file, or what a caller of any aggregate needs.

- **It computes a root** from an aggregate and a business key.
- **It writes a cover, or an event, as text, and reads it back**, with one function that refuses any other spelling.
- **It reads a failed call**: what went wrong, by its stable name, whether sending the same message again may help, and
  whether it may have been recorded. A connection that fails and a time limit that runs out read the same way, whichever
  side noticed.
- **It holds the type `Sealed`**, and moves such values between a message and its coordinator.
- **It gives a command its id**, unless the caller has set one.
- **It encodes maps in one order**, so that the same fact, sent again, is the same bytes and is known by its hash.

**What the caller hands it.** A connection, set up as the caller likes, and a source of random numbers; the client makes
neither. A new project passes the language's own source, so nobody has to write that line. It reads no settings and never
sends again by itself; gRPC can do that, if the caller sets it up.

**The id.** Building a command and sending it are two steps, and the id is made in the first. So a command in hand can
be sent again, by the caller or by gRPC, and is never done twice, even when nobody knows whether the first attempt was
recorded. Nothing else is added that the caller left out: a sequence or a correlation that nobody chose would be taken
as chosen, and a sequence is judged; an id is only compared.

A command that is built anew, after a crash or by a second click, gets a new random id and is another command. Whoever
must recognise it as the same sets an id of their own, such as the number of the form that was sent. **A fact is
different:** the outside system may report the same thing again, so its id is never random. The caller may name the id
that the outside system gave it, and the text beside each generated function says: use it if there is one. Without it
the library leaves the id out, and the target's coordinator makes it. A fact that holds a sensitive value is refused
without one. So for each fact type with a marked field, at any depth, the id is a required argument; the generator sees
the mark, and nothing more is declared `[proposed]`.

Reading events back needs no library: that is a plain gRPC service. Business logic is functions from values to values, so
its tests need no helpers.

## Languages
The generator is one program, in Rust, with one reading of the declarations and one output for each language. Rust and
Python are offered first, as the proof that angzarr works across languages; C++, C#, Go, Java and TypeScript are among
those to follow. So no rule leans on what only one language can do: where the rules tell languages apart, they ask only
whether a program is checked before it runs.

**A further language needs three things**: an output of the generator, which is the functions, the wiring, the typed
client and a starter project in that language's own manner; the small client library; and a pass in the shared scenarios,
the same for every language, which cover the rules here and the calls that each kind of component must answer. Nothing
else changes, neither the declarations, nor the descriptions, nor angzarr itself.

Until then, business logic in such a language implements the plain gRPC service with the standard tools, and hands over
the description that the generator made. That is more work, and everything still holds.

**One repository** holds the specification, the runtime, the generator, the client libraries and the examples, laid out by
kind and then language: `src/spec`, `src/runtime/rust`, `src/generator/rust`, `src/client/python`, `src/example/python`.
Each language's directory is an ordinary project of that language, with its own tools, and reads the definitions and the
shared scenarios where they stand. So a change to the contract, the template that uses it, every library and the scenario
that proves them are one commit.

**One version for all.** A release gives everything the same number, so one number means one contract and one behaviour
in every language. The price: a mended fault in one library releases them all, most of them unchanged; a break in one is
a major version for all, and from the second major version on Go users must change every import, whichever language
broke. Go needs a tag of its own beside the common one. Rust, Python and Go libraries can be used from the tag alone,
and C++ by whoever also has the Protobuf compiler; Java, C# and TypeScript must be published to their package registries
before an application can use them. The generator itself is a Rust program that an author needs at every build. How it
reaches one without Rust is open (the host that angzarr supplies is shipped built for each platform, and the generator
could be too), and so is the name under which Python imports angzarr's own messages: their first folder is `io`, which
is Python's own.

## A new project
One command makes a project that builds: message definitions compiled, functions waiting to be filled in, and, in Rust,
a small host that starts. A project in another language has no Rust in it: it gets the program that serves its
components' gRPC services where it is told to, and the one file that sets up the host angzarr supplies `[proposed]`. The
file names each component and the command that launches it. That host is started like any program, with the components
as its children, and whoever uses the application is a client. The project names the version of the generator that wrote
it, for everything it takes from angzarr, the generator included.

Starter files are the author's at once. A second command writes them for one component that the author names, and
refuses if one is there already. The file for the supplied host is a starter file too, so that command shows the lines
to add to it `[proposed]`. A build never writes, changes or deletes one: it makes only generated files, which nobody
edits. A message added later shows up as a function that the build, or the start, says is missing.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| Declarations stand in the message definitions | A language's own annotations; a separate file | One place, read alike in every language. The cost: an option can name another type only as text, which generation must check. |
| The handler names its events | The event names its handlers | A new reaction must not edit the aggregate it reacts to. The cost: an event's definition does not show who follows it. |
| The aggregates followed are worked out | The author states them | They cannot disagree with the events. |
| Generated wiring for each component | A router library in each language | Nothing hand-written is left to drift between languages. The cost: more generated lines. |
| The generator refuses, and the coordinator checks too | Only one of them | The generator is early; the coordinator also holds for logic written without it. |
| Both sides declare that two events do not conflict | One side is enough | Whoever changes either event sees the promise. The cost: one more line. |
| A sensitive field keeps its own type and is marked | A wrapper message for every sensitive value | The type still says what the value is. The cost: a library that ignores the mark would send the value in the clear, so every library passes one shared test, and the coordinator checks. |
| Business logic gets the value in `Sealed` | The bare value; a reference | Its type says that it is sensitive. The cost: one step to take it out. |
| A sensitive value is made only together with its subject | The subject is named elsewhere, or worked out from the stream | One message may hold values of several subjects, and none can be forgotten. The cost: the application names one each time. |
| The coordinator refuses a marked field that is filled in, looking only at the fields that the description names | It trusts the generated code; it searches each message for marks | One forgotten value would be stored in the clear for good. The cost: a look at each marked field; a hand-written description that names none is not covered. |
| A mark inside another message is named by its path `[proposed]` | No marks inside other messages | Data of several subjects needs a repeated message with the mark inside. The cost: the coordinator walks down those paths. |
| A command gets a random id when it is built, unless the caller sets one | The caller must state one; none, with a warning when the outcome is unknown | Sending the same message again is then always safe, gRPC's own retry included. The cost: a command that is built anew needs an id of the caller's own. |
| A fact's id is optional, and required where its type has a marked field `[proposed]` | Required for every fact; optional for all, and refused only when sent | Most facts need nothing more, and the refusal is met while writing. The cost: it is asked for even when the marked field is left unset. |
| JSON forms as a module to call | Part of what is always generated; none at all | Applications build on it, and angzarr does not need it. The cost: a part kept for its users alone. |
| Rust and Python first, the other languages after | Every language at once; Rust alone | Two show that it works across languages, at the least cost. The cost: until then the others write their own wiring. |
| One repository for the specification, the runtime, the generator, every client library and the examples | One for each language, each with a version and a changelog of its own | A change to the contract would be a commit and a release in each, and "all pass the same scenarios" true only once the last had followed. The cost: such a change is built and tested with every language's tools, and the version is shared. |
| Laid out by kind, then language | `src/main/{language}` and `src/test/{language}`; language first | Go and Rust keep their inner tests beside the code. By kind, what must stay alike stands side by side. The cost: users of Go, Python and C++ name the folder, so moving it breaks them, and one language lies in several places. |
| A function for a shred that nobody wrote fails when it is first needed | A build error; passing over it in silence | An author may add it later, and a copy that was not erased is never overlooked. The cost: whoever forgets it learns so at the first shred. |
| An unwritten function for a delete or an end is passed over `[proposed]` | It fails, as for a shred | Most handlers have nothing to do then. The cost: one that should have acted says nothing. |
| A project without Rust gets a file for the supplied host `[proposed]` | A small Rust program; a list made by each build | Its author needs no Rust. The cost: a component missing from that file is not run, and nothing says so. |
| Generation never touches a starter file again | It adds missing functions to the author's file | The build already names what is missing. Editing an author's code is a program of its own. |
| A command, not the build, writes starter files | The build writes those that are missing | A file that its author deleted cannot be told from a new one. The cost: one command for each new component. |
| The version comes from what was built | The package's number | A forgotten number would keep wrong snapshots. The cost: versions say nothing of their order. |

## Relies on
- **Aggregates**, "From arrival to answer", AGG-DECIDE-002 and -003: what is declared is what is checked; a fact is
  never refused. "Repeats and conflicts", AGG-SEQ-001: the three things an outdated command can meet. "What is kept
  about each message", AGG-RECORD-001: the version in the description is the one written on events. AGG-STATE-002: any
  other version drops a snapshot. AGG-FAIL-001: the library passes on whether to send again. AGG-REPEAT-001: the same id
  is the same message; the id is only compared. A command without one, sent by a caller without the library, is still
  given one there. "Repeats and conflicts" says how a fact without one gets its id, and when it is refused.
- **Handlers**, "What each kind is asked, and answers", HANDLER-FOLLOW-001: how many aggregates a kind may follow, which
  is refused here. HANDLER-SEND-002, HANDLER-REFUSED-001, HANDLER-ACT-001: the calls each kind must answer.
- **Handlers**, "Wipes, ends and shreds", HANDLER-SHRED-001: every handler is given a shred, and what a letter does.
- **Aggregates**, "A cover as text": the text form, and which spellings are refused.
- **Handlers**, "Reading a projector", HANDLER-READ-001: a projector keeps a read model or publishes; whether it
  declares a state decides which.
- **Aggregates**, "State, snapshots and old events": an old event becomes exactly one current one, so an upcaster's
  function gives one.
- **Bus**, "How it works", BUS-ORDER-001: one event in each call, so a handler's function takes one, always.
  BUS-CALL-001: what a caller that waits is given. BUS-ORDER-002: a message is known by its place in the answer, so the
  order must hold.
- **Sealing**, "A value's life", SEAL-VALUE-001, SEAL-VALUE-002, SEAL-ERASED-001: what a subject is, what is done with
  the value, and who sees it closed. SEAL-SHRED-001: destroying the key reaches only marked values, so never a root.
  Here it is only kept apart, its marks are checked, and its field is named to the coordinator, whose refusal is
  SEAL-VALUE-001's.
- **Host**, "Business logic, wherever it is", HOST-DESC-001: asking for the description, and refusing an unfit one.
  HOST-START-001: one name used by two separate builds. HOST-CHILD-001: what the program around logic in another
  language must do. HOST-GIVEN-001: random numbers come from the host. HOST-CALL-001: what a call hands over, which each
  function here is given. HOST-UPCAST-001: upcasters. HOST-WIRE-001: how formats may change. "One process, or many",
  HOST-OBJECT-001 and HOST-PROGRAM-001: a message handed over as an object; the supplied host and its file.
- **Host**, "Reading events": the plain service that makes a query library needless.

