# Remote projectors: a writer that pushes

**Status:** implemented on `feat/remote-tail`; for the owner's review. It belongs in
angzarr-project's `docs/design/` beside `queries-and-subscriptions.md` and
`bus-interface.md`; it is kept here, and its proto in
`crates/angzarr-proto-transport-tail/proto/`, until the spec is bumped (the
submodule pointer moves only then). The tests that hold it are
`crates/angzarr-store-remote/tests/` and
`crates/angzarr-embedded/src/remote_projector.test.rs`.

## 1. What the spec says today, and what this adds

- `queries-and-subscriptions.md` §5, §6: `EventStreamService.Subscribe` follows
  ONE stream or ONE correlation, catch-up then live. `GetEventBook`,
  `GetCorrelatedEvents` and `ListStreams` are specified and unserved.
- `bus-interface.md` §9 and §16.7: the distributed coordinator reads remote
  over `EventQueryService` (`QueryClient: EventRead`), keeps its positions in
  its own store, and is woken by its transport (a broker). §16.7's "Not valid:
  a store transport over a remote store" STANDS: nothing here makes a store
  transport remote. This is §16.7's distributed-coordinator path with the
  writer's daemon as the broker.

What is new is the broker: a remote projector.

## 2. A remote projector

A REMOTE PROJECTOR is a projector registered with the writer's kernel whose
fold runs in another process (possibly another machine). It is the read-side
counterpart of `Registry::remote` (an aggregate in another coordinator).

- **Registered:** `Registry::remote_projector(sources, impl RemoteProjector)`
  (angzarr-embedded; the trait is `angzarr_bus::RemoteProjector`: `name()` and
  `publish(&EventBook)`, which never blocks and never fails the commit).
  Refused as `projector_handler` refuses: no source, a name taken, a remote
  source.
- **Handed books at the kernel's projector step**, `finish -> run_projectors ->
  project_all` (handle.rs): after `port.write` committed the events and the
  policy chain settled, each committed book of its sources, once, in commit
  order per stream. Events only, never a snapshot.
- **Delivered over gRPC with credit** (§5), and the subscriber **catches up from
  its own persisted positions** (§6).
- **Policies cannot be remote this way.** A policy (process manager) writes its
  commands and its outbox in the writer's transaction; a remote policy would be
  a different contract, not specified here. A remote projector is a projector:
  it answers nothing the writer waits for.

## 3. ListStreams, with a domain filter

`ListStreams` is served: every stream the identity owns, in the store's order
(domain, main first, edition, root). Its request gains an optional domain:
`ListStreamsRequest { optional string domain = 1 }`, wire-identical to
`google.protobuf.Empty` when unset, so it replaces `Empty` as
`EventQueryService.ListStreams`' request when this joins query.proto; until
then `RemoteProjectorService.ListStreams` carries it, and
`EventQueryService.ListStreams(Empty)` is served too (the owner accepted the
request type change, but this branch leaves the submodule's query.proto
untouched, so that RPC keeps `Empty`). Gate: `ReadOp::ListStreams`;
`Gate::owns` filters. A read half serves it by `Queries::streams(domain)` (a
defaulted, additive method; `ServedReads` answers under the `tail` feature).

## 4. The writer's half

`TailHub` (angzarr-coordinator-grpc, behind `tail`) is the `RemoteProjector` the
registry runs. `publish` fans the book out to every subscriber that
`Follow`ed a domain of it, in commit order per stream (the kernel's projector
step is serial per stream), and returns at once.

## 5. The push, and credit

`RemoteProjectorService.Follow` is bidirectional: the follower's `open`
(`FollowRequest {name, domains, credit, present}`) goes up first and once,
then heartbeats; `EventBook`s (events only) come down. A first item that is
not `open`, or a second `open`, ends the call `INVALID_ARGUMENT`. Gate:
`ReadOp::Follow`; `owns` filters the books pushed. The spec's
`docs/design/follow-credit.md` is the wire and the credit.

- **Per-subscriber credit** (§16.5): the places of the follower's channel, the
  books the hub may hold unsent for it (the request's `credit`, zero meaning
  64, capped by the hub's maximum). A book leaves the channel when the call's
  pump takes it, and the pump takes books for as long as the connection's
  HTTP/2 flow control lets the follower read: a follower that keeps up is
  never dropped, however many books one call carries. Nothing counts the
  books sent on one call. The writer NEVER blocks: a follower that stops
  reading closes its window, the pump stops, the channel fills and the next
  `publish` DROPS it; its call ends `RESOURCE_EXHAUSTED`
  `DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW` (args `credit`, `name`), and the
  catch-up below makes the rejoin lossless. A disconnected subscriber is
  forgotten. Neither costs the commit anything.
- **Order:** a stream's books arrive in commit order; nothing across streams.
- **Revalidation:** `still_valid` is asked as pushes are made; a revoked
  subscriber ends `UNAUTHENTICATED`.
- **Refusals:** a bad or missing bearer is `UNAUTHENTICATED`; a valid one
  without `Follow` (or `ListStreams`) is `PERMISSION_DENIED`.

## 6. The subscriber's half

`angzarr-store-remote`: `RemoteProjectorTransport`, angzarr-bus's push
`Transport` over `Follow` (the push is a pull-shaped feed served by the bus's
`Pumped`: credit instances, one delivery of a stream at a time, a held
delivery's redelivery after its own delay, never the settlement's), served until its
`Stop` fires and then drained: no delivery is asked for, each in progress settles, the
joined push is dropped), and `RemoteStore`, `EventRead` over
`GetEvents` and `ListStreams`. The feed says nothing when it has nothing: it waits
(a push, a settlement, a held delivery's delay), as a broker does. The bus on top (`Hub`, unchanged) is the
reader: its positions, dead letters and policy outputs are the subscriber's
own store; `Hub::reading(transport, &positions, dispatch, StoreRead::new(&remote))`.

- `run` joins the push, then ANNOUNCES what the subscriber has not handled,
  stream by stream and ONE SEQUENCE AT A TIME: for each listed stream of its
  scope (`ListStreams` and a head read) a lane from the subscriber's mark
  (`Opening::marks`, which the hub reads from the subscription's tracker,
  wherever it keeps them; 0 for a stream not listed) to the head, each a `Body::Reference` delivery the hub fills through
  `EventRead` (`GetEvents`), as the store transport's lanes do. A stop
  therefore takes nothing new once the delivery in its handler settles:
  the hub's gap fill is not interrupted by a stop, so the transport never
  asks it to fill more than one event. Pushed events at or below a stream's
  head are covered by its lane and dropped; those above wait until the lane
  reaches the head, then follow in commit order; the hub de-duplicates by
  stream sequence. Joining before listing means nothing committed between
  the two is missed.
- A dropped or ended stream is rejoined and its lanes extended to the new heads (a
  lane never goes back): what it missed is recovered, what it handled is not
  repeated. Resume from a persisted position
  is the hub's (`a_crash_hands_again_exactly_what_the_stored_position_does_not_cover`,
  `a_re_served_policy_delivers_nothing_twice`, run here over the remote).
- `RemoteStore` writes nothing, and implements no `ReadStore`, `Watch`,
  `Changes` or `CommitNotify`: nothing is held server-side between calls and
  nothing needs the store's local wake. `CatchUp` is not the remote reader.

## 7. Purges

A purge deletes a stream's events and keeps the stream, recording ONE tombstone
event at the next sequence; sequences never restart (owner ruling 2026-11-25;
the stores' rework is fix/purge-rewrite). A purge is therefore an ordinary
committed book: published at the projector step, pushed, read by `GetEvents`,
announced by head. Nothing is "gone" on this wire and no rewrite detection is
needed. The bus suite's purge checks are the other branch's to change; the
remote runs the changed checks, not a copy.

## 8. What is additive

- `tail.proto` (the spec's): `RemoteProjectorService {Follow, ListStreams}`.
- `angzarr_bus::RemoteProjector` (new trait), `Registry::remote_projector`
  (new method), `Queries::streams(domain)` (defaulted), `TailHub`, `Tails`,
  `WithTail`, `Server::add_remote_projector` (behind `tail`).
- New crates: `angzarr-proto-transport-tail` (C), `angzarr-store-remote` (B). No
  new third-party dependency. No port changes.
- A weakened-nothing audit: removed from the previous draft (a scope tail
  by the store's feed): the doorbell, the read-unit session and its limits, the
  held server read transactions, a remote `ReadStore`, `Changes` and `Watch`
  on the wire, `Tailed`, and CatchUp as the remote reader.

## 9. The contract

`crates/angzarr-store-remote/tests/`:
- `bus_contract.rs`: angzarr-bus's `bus_contract!`, unchanged, against a hub fed
  by the remote push and `EventRead` catch-up over loopback gRPC from a real
  SQLite writer, the subscriber's state in a store of its own. (`transport_contract!`
  is the pull transport's and is not run.)
- `tail.rs`: listing and the domain filter, the remote store's reads,
  ownership, push in commit order per stream, domain scoping, a slow
  subscriber dropped and caught up with no loss or duplicate, a disconnected
  one forgotten, the tombstone across the push, the transport's head
  announcement, `UNAUTHENTICATED` for a bad or missing bearer,
  `PERMISSION_DENIED` for a valid one without Follow, a revoked subscriber
  ended.
`crates/angzarr-embedded/src/remote_projector.test.rs`: the kernel hands a
remote projector the committed books in order, only its sources', and refuses
it as any projector is refused.
