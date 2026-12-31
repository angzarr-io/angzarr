# Components on tasks of their own

How the parts of an embedded application run beside each other, and why. What an
event handler gets and what waits is in [The bus](../../intent/bus/bus-design.md);
the code is `angzarr_bus::component`, whose documentation says what each part does.

## The design

**Every component is reached through its service's trait.** The specification gives
each kind of component a gRPC service, and the build writes one Rust trait for each
(`CommandHandlerService`, `PolicyService`, `ProjectorService` and the others): the
specification's messages in, the message or a `CodedError` out. Logic in this
process implements the trait, and the generated gRPC client of a child process or of
another program is an implementation of the same trait. Whoever calls a component
cannot tell which it has. So a component moves out of the process by a change of
client.

- The traits know nothing of tonic, whose own demand `Send` futures: a browser's are
  not. `MaybeSend` is `Send` wherever there are threads and asks nothing on
  `wasm32`.
- A call that every implementation must answer has no default. A new call in the
  specification is then an error of the compiler in each component until it answers.
- One conversion between `CodedError` and a gRPC status is used by every client and
  server (angzarr-proto-status). One set of tests runs through the client in this
  process and through gRPC, and wants the same answers
  (`crates/angzarr-embedded-serve/src/dual_client.test.rs`).

**An event handler runs on tasks of its own.** `component::start` gives the host's
executor one dispatcher and a fixed number of instances, eight for each handler of an
application unless its host says another number for one
(`AppBuilder::component_streams_at_once`, or `streams_at_once` in angzarr.yaml), and
starts nothing after that. The dispatcher holds what waits, stream
by stream, and an instance does one whole step: load, business logic, write.

- **One stream, one thing at a time**, in order. Different streams run beside each
  other, up to the number of instances.
- **A notice is never refused.** That a stream has new events is one entry for the
  stream, however often it is told.
- **A component can limit the calls that wait** (`Limits::waiting`). One more is
  refused at once with `ANGZARR_REASON_COMPONENT_BUSY`, never blocked. An event
  handler has no such limit: a call that waits for it was let in by an aggregate,
  which has one.
- **A step never waits for a call that may come back to its own component.** Neither
  would end.

**A slow handler holds up nobody but itself.** It delays neither the caller of a
command nor another handler. What tasks do not isolate is a crash where panics abort:
the release profile builds so, and then the process ends.

**A caller that leaves** ends its call only until the write begins. From there the
step runs to its end and its answer is dropped. The write is atomic, so neither side
of it loses anything.

**A stop** answers the calls that were taken in, lets the steps in hand finish, begins
no other, and names what is left.

**angzarr starts no runtime.** The host gives the executor (`Spawn`) and the time
(`Time`). In a browser that is `wasm_bindgen_futures::spawn_local`; there is one
thread there, so a call that blocks holds up everything.

## What still runs on its caller's task

**An aggregate.** `Kernel::handle` and `Kernel::record` run on whatever task calls
them. Two calls to one stream so race for the write instead of standing in line
([Two writers](audit.md#two-writers)). A policy's output to an aggregate in the same
program is decided within the policy's own step, by the kernel, and written there.
angzarr limits instead how many calls from outside each aggregate has under way
(`AppBuilder::calls_at_once`, 256; one more is refused with the same key), and a call of business logic that has a limit is a
task of its own, so that it can be given up.

## How others isolate a key, and what they do when too much waits

| System | One key at a time | Too much waits | Source |
|---|---|---|---|
| Akka | one actor for each key takes one message at a time | a bounded mailbox can discard what does not fit, or block the sender; Akka advises against blocking | [mailboxes](https://doc.akka.io/libraries/akka-core/current/typed/mailboxes.html) |
| Orleans | a grain for each key runs one turn at a time. A circle of calls stands still until one times out | the gateway refuses with an error that may be tried again | [request scheduling](https://learn.microsoft.com/en-us/dotnet/orleans/grains/request-scheduling), [`GatewayTooBusyException`](https://learn.microsoft.com/en-us/dotnet/api/orleans.runtime.gatewaytoobusyexception) |
| Axon | a processor's events are split into segments by key, each handled in order | a processor pulls at its own pace, so nothing overflows | [streaming processors](https://docs.axoniq.io/axon-framework-reference/4.10/events/event-processors/streaming/) |

angzarr refuses a call as Akka's bounded mailbox and Orleans' gateway do, and hands
events as Axon does: a handler takes them as it gets to them. Its keys are not split
into segments beforehand; any free instance takes any stream that nobody has. The
circle that Orleans warns of cannot arise between components: a call to an aggregate
is answered at its own write, and waits for no policy.
