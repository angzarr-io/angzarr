---
parent: high-level-design
prefix: GEN
---
# Code generation

## Purpose
An author declares components in message definitions (`.proto` files) and writes business logic. This part makes everything
between the two: the functions the author fills in, the wiring to the component's gRPC service, the component's
description, a typed client for callers, and a new project to start from.

It does **not** decide what happens to a message when the component runs (Aggregates, Handlers, Bus), how a component
joins a running system (Host), or how sensitive data is encrypted (Sealing). Nothing it makes holds a rule of angzarr's: if
a generated line had to change because delivery, order or retry changed, that line would be in the wrong place. The words
stand in the [high-level design](../../high-level-design.md). The rules are in the feature files, as `@GEN-...`.

## More words
| Word | Meaning here |
|---|---|
| **Declaration** | What an author writes beside a message, as a standard Protobuf option, to say what it is to angzarr. |
| **Description** | What a running component answers when its coordinator asks what it is. |
| **Generated file**, **starter file** | Made again at every build, and edited by nobody; or written once for an author, who owns it from then on. |

## What an author declares
| About | Declared | Needed because |
|---|---|---|
| **A component** | its name, its kind, and the message that holds its state, if angzarr is to keep it (a snapshot, or a projector's or reactor's entry) | the name keeps its place in each stream |
| **An aggregate** | its commands and facts; which events each may record; which refusals a command may give; what an outdated command meets; which events do not conflict | its coordinator checks every answer against this |
| **An event** | the one aggregate or process manager that records it | the aggregate a handler follows is worked out from it |
| **A handler** | the events it follows, and the messages it sends, a wipe included; for a reactor, whether it is idempotent | its coordinator asks for these events, and refuses to send others |
| **A field** | that it names the message's stream; that it holds a sensitive value | generated code can then address, and seal, the message |

A handler lists the events it follows, as it lists what it sends. An event says nothing about who follows it, so a reaction
is added without touching the aggregate. Everything that can be worked out is worked out, and cannot be stated
as well: two statements of one thing can disagree.

A command, a fact and a refusal stand in the package of their aggregate: together they are its contract. Its state may
stand elsewhere, so that it can change without a new version of the commands.

A projector that declares a state answers that state, and one that declares none may instead answer messages to publish,
in the type that angzarr has for that. So nobody declares what a projector publishes, and it cannot do both. An ingester
is kept as a kind, and not designed yet.

An upcaster is not declared: which old types it takes is known only to its code, and it says so itself when asked. Its
author writes one function for each old type, which takes that type and gives exactly one other: there is no way to answer
none, or several.

## What is made from it
**The description** holds the whole declaration, and the version the component was built as. It is the same whatever the
language. The component answers with it unchanged, and its business logic is not involved.

**Functions to fill in.** One for each message a component takes, with that message's own type, and one for each further
question its kind is asked, such as what follows a refusal, or whether an outside effect already happened. What a function
may answer is a closed choice: the events or refusals declared for that command, the messages declared for that handler. A
fact's function has no way to refuse. In a language that is checked before it runs, a wrong or a missing answer does not
build. In one that is not, such as Python, a missing function stops the component from starting `[inferred]`, and a wrong
answer is caught by the coordinator, which checks every answer in any case, since logic may be written without the
generator.

**The wiring** is one generated adapter for each component, between its gRPC service and these functions. It reads the
message, picks the function by the message's type, folds the events it was given into the state, and writes the answer. It
is the same for a component in the application's own process. There is no router library beside it: the generator already
knows every type, so nothing need be looked up or registered while running. The functions need no gRPC library; only the
wiring of a component in another process uses one.

**Addressing.** Where an author marked the field that names a message's stream, the generated code takes the root from it.
If the marked field is empty, the message names no stream and is refused. Where none is marked, it asks for a root of the
target's aggregate; a root of another does not fit. Whether a message goes out as a command or a fact follows from its
declaration. A root made from a business key is computed alike everywhere, and for good: another result would start a
second stream for the same thing. **A business key must not be sensitive data**: a root made from an email address points
to its owner in every event, for ever, and no shred reaches it.

**The typed client** gives a caller one function for each command and fact. A command's answer is accepted, with its
events, or refused, with one of the refusals declared for it. A caller may name the handlers it waits for, of any kind; it
is given what each answered, or its error.

**Sensitive values.** A marked field keeps its own type, and in the generated code it is held together with its subject: the
application makes a sensitive value from two things, the value and the subject's id, and the id has a type of its own, so
the two cannot be mixed up. There is no way to make one from the value alone, so logic that names no subject does not build
in a language that is checked before it runs; in any other, the coordinator refuses the value. The same holds for a caller
that sends one in a command. Such a value cannot be mistaken for a plain one. It leaves beside the message, with its
subject, and its field stays empty, so what must be encrypted is never searched for and never left in the clear.

A marked list or map is one value of one subject. Data of several subjects goes into a repeated message with the mark
inside it, and each value there names its own. Who reads a message finds the value, or that it was erased, or, where
events are only shown, that it is there but closed; none of these looks like a field that was never set. A mark is refused
on a root, on anything below a map's value, inside another marked value, and in a refusal.

In a language that cannot tell a sensitive value from a plain one before it runs, whether to check that while it runs is
decided before its library handles sensitive data.

**JSON forms** of messages can be generated by a library module that an application may call. angzarr itself does not use
it.

## When a declaration is wrong
The check looks at all the definitions of one generation, before anything is written. An error names the declaration and
the mistake, by the same stable name that a host uses when it meets that mistake at a start, so an author looks it up once.
What only the whole application shows, such as one name used by two separately built components, is the host's to find.

A declaration that works, but is seldom meant, is generated with a warning: a command that can never be refused (is it a
fact?), a ring of handlers that feed each other, an aggregate that takes and records nothing, an event that its aggregate
records and never reads. A ring may be meant, as in a game; so it is never an error.

## The client library
Small: only what is the same in every generated file, or what a caller of any aggregate needs.

- **It computes a root** from an aggregate and a business key.
- **It reads a failed call**: what went wrong, by its stable name, and whether the same message may be sent again. A
  connection that fails and a time limit that runs out read the same way, whichever side noticed.
- **It holds the type of a sensitive value**, and moves such values between a message and its coordinator.

It has no connection of its own: a caller hands it one, set up as that caller likes. It reads no settings and never sends
again by itself; gRPC can do that, if the caller sets it up. It adds nothing to a message that the caller did not state.
After a call that was cut off it says that the message may have been recorded: under the same id, sending it again does no
harm. Reading events back needs no library: that is a plain gRPC service. Business logic is functions from values to
values, so its tests need no helpers.

## Languages
The generator is one program, in Rust, with one reading of the declarations and one output for each language. Rust and
Python are offered first, as the proof that angzarr works across languages; C++, C#, Go, Java and TypeScript are among
those to follow. So no rule leans on what only one language can do: where the rules tell languages apart, they ask only
whether a program is checked before it runs.

**A further language needs three things**: an output of the generator, which is the functions, the wiring, the typed client
and a starter project in that language's own manner; the small client library; and a pass in the shared scenarios, the same
for every language, which cover the rules here and the calls that each kind of component must answer. Nothing else changes,
neither the declarations, nor the descriptions, nor angzarr itself.

Until then, business logic in such a language implements the plain gRPC service with the standard tools, and hands over
the description that the generator made. That is more work, and everything still holds.

**One repository** holds the specification, the runtime, the generator, the client libraries and the examples, laid out by
kind and then language: `src/spec`, `src/runtime/rust`, `src/generator/rust`, `src/client/python`, `src/example/python`.
Each language's directory is an ordinary project of that language, with its own tools, and reads the definitions and the
shared scenarios where they stand. So a change to the contract, the template that uses it, every library and the scenario
that proves them are one commit.

**One version for all.** A release gives everything the same number, so one number means one contract and one behaviour in
every language. The price: a mended fault in one library releases them all, most of them unchanged; a break in one is a
major version for all. Go needs a tag of its own beside the common one. A new project names a released version, so what the
generator writes there moves on in the commit after a release. Rust, Python, Go and C++ can be used from the tag alone;
Java, C# and TypeScript must be published to their package registries before an application can use them.

## A new project
One command makes a project that builds: message definitions compiled, functions waiting to be filled in, and a small
program that starts; for logic in another language, one that serves its gRPC service where it is told to. The starter
files are the author's at once and are never written again. A command added later shows up as a function that the build
says is missing; a new component gets starter files of its own. Generated files are never edited, so making them again
loses nothing.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| Declarations stand in the message definitions | A language's own annotations; a separate file | One place, read alike in every language. The cost: an option can name another type only as text, which generation must check. |
| The handler names its events | The event names its handlers | A new reaction must not edit the aggregate it reacts to. The cost: an event's definition does not show who follows it. |
| The aggregates followed are worked out | The author states them | They cannot disagree with the events. |
| Generated wiring for each component | A router library in each language | Nothing hand-written is left to drift between languages. The cost: more generated lines. |
| The generator refuses, and the coordinator checks too | Only one of them | The generator is early; the coordinator also holds for logic written without it. |
| Both sides declare that two events do not conflict | One side is enough | Whoever changes either event sees the promise. The cost: one more line. |
| A sensitive field keeps its own type and is marked | A wrapper message for every sensitive value | The type still says what the value is. The cost: a library that ignores the mark sends the value in the clear, so every library passes one shared test. |
| A sensitive value is made only together with its subject | The subject is named elsewhere, or worked out from the stream | One message may hold values of several subjects, and none can be forgotten. The cost: the application names one each time. |
| JSON forms as a module to call | Part of what is always generated; none at all | Applications build on it, and angzarr does not need it. The cost: a part kept for its users alone. |
| Rust and Python first, the other languages after | Every language at once; Rust alone | Two show that it works across languages, at the least cost. The cost: until then the others write their own wiring. |
| One repository for the specification, the runtime, the generator, every client library and the examples | One for each language, each with a version and a changelog of its own | A change to the contract would be a commit and a release in each, and "all pass the same scenarios" true only once the last had followed. The cost: such a change is built and tested with every language's tools, and the version is shared. |
| Laid out by kind, then language | `src/main/{language}` and `src/test/{language}`; language first | Go and Rust keep their inner tests beside the code. By kind, what must stay alike stands side by side. |
| Generation never touches a starter file again | It adds missing functions to the author's file | The build already names what is missing. Editing an author's code is a program of its own. |

## Relies on
- **Aggregates**, "From arrival to answer", AGG-DECIDE-002 and -003: what is declared is what is checked; a fact is never
  refused. "Repeats and conflicts", AGG-SEQ-001: the three things an outdated command can meet. "What is kept about each
  message", AGG-RECORD-001: the version in the description is the one written on events. AGG-FAIL-001: the library
  passes on whether to send again.
- **Handlers**, "What each kind is asked, and answers", HANDLER-FOLLOW-001: how many aggregates a kind may follow, which is
  refused here. HANDLER-SEND-002, HANDLER-REFUSED-001, HANDLER-ACT-001: the calls each kind must answer.
- **Handlers**, "Reading a projector", HANDLER-READ-001: a projector keeps a read model or publishes; whether it
  declares a state decides which.
- **Aggregates**, "State, snapshots and old events": an old event becomes exactly one current one, so an upcaster's function
  gives one.
- **Bus**, "How it works", BUS-ORDER-001: one event in each call, so a handler's function takes one, always. BUS-CALL-001: what a
  caller that waits is given.
- **Sealing**, "A value's life", SEAL-VALUE-001, SEAL-VALUE-002, SEAL-ERASED-001: what a subject is, what is done with the
  value, and who sees it closed. SEAL-SHRED-001: destroying the key reaches only marked values, so never a root. Here it is only kept apart, and its marks are checked.
- **Host**, "Business logic, wherever it is", HOST-DESC-001: asking for the description, and refusing an unfit one.
  HOST-START-001: one name used by two separate builds. HOST-CHILD-001: what the program around logic in another language
  must do. HOST-CALL-001: what a call hands over. HOST-UPCAST-001: upcasters. HOST-WIRE-001: how formats may change.
- **Host**, "Reading events": the plain service that makes a query library needless.
