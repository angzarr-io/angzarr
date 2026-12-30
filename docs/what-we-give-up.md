# What we give up

Every choice in the [high-level design](high-level-design.md) costs something. This page says what, in one place, so that whoever considers angzarr can tell early whether it fits. The reasons, and what we chose instead, are in the parts that are named. What *(planned)* means stands in the high-level design.

## Speed
**angzarr is not built to be the fastest.** Messages are Protocol Buffers, encoded and decoded by a fast library (`prost` in Rust). Even so, in most arrangements a good part of the time goes into encoding, decoding and the network, and not into business logic. That is the price of logic in any language, and of parts that can be moved without being rewritten.

| Arrangement | What one command pays, besides the logic |
|---|---|
| Rust logic inside the program | One write to the store. The event is encoded once, to be stored; between components it is handed over as it is. |
| Logic in a child process | Also a local gRPC call: the message, the state and the answer are each encoded and decoded. |
| Distributed | Also the network between the caller, the coordinator, its logic and the database; then a broker, and the same again for each handler. |

- **A call carries the state.** Business logic remembers nothing between calls, so each call brings the last snapshot and every event since, and the answer brings the state back. A large state, or a long run of events without a snapshot, is costly in every call. Logic that remembers nothing can be restarted or replaced at any moment.
- **Each accepted command waits for the disk**, or for the database to say that it is safe.
- **One stream does one thing at a time.** Many streams run side by side, but one busy stream is as fast as its commands one after another. A stream that everybody writes to is a design to avoid.
- **The first read after a release is slow**, since snapshots of another version are not used: each stream is read whole, once (Aggregates).
- **A sensitive value** *(planned)* costs a call to fetch it wherever it is not already at hand, and one to the key store (Sealing).

What helps: Rust logic in the program, small states, short streams, and few hops. Numbers belong here once they are measured; none are promised.

## Freshness
- **A read model runs behind.** Whoever needs to see their own change at once names the handler to wait for, and pays with a slower answer (Bus). For a handler in another program that is *(planned)*.
- **A handler that missed an event catches up late**: at the stream's next event, or when a person asks. What a stop or a crash cut off comes by itself, but only at the program's next start, or some 20 seconds later if another copy stands. A stream that has ended or was deleted has no next event, so a handler that was not in the program hears of it only when a person asks. In return no start, connection or resume reads through history (Bus).

## Certainty
- **An event that makes its handler end the whole program does so again at every start**, until a corrected release runs. In a process of its own, only that process ends (Bus).
- **An event may be given twice** after an interruption, and an outside effect repeated. Nobody can offer "exactly once" across systems that they do not control (Handlers).
- **There is no transaction across streams.** What must happen together belongs in one aggregate. Anything wider is a process that can stop half way, and needs steps that undo.
- **A failed event holds its stream** until it is handled, since order matters more here than progress. When permanent failures or crashes have stopped 128 streams, the whole handler goes down, the good streams included, until a person resumes it (Bus).
- **A permanent failure is not worked around.** angzarr stops there, alerts, and waits for a person. Nobody can have a handler skip the event: its stream waits for that handler until a corrected release copes with it. Where a release takes weeks, so does the wait.

## Simplicity
- **Thinking in events takes learning.** For an application that only keeps the latest value of things, an ordinary database is less work.
- **A past mistake stays in the record.** It is corrected by a later event, and old kinds of event have to be understood for ever, with the help of upcasters.
- **A question needs a read model.** Nobody can query the events for "all open orders"; a projector has to build that list first.
- **More is written down**: a type for each message, and for each command its events and its refusals; and an id for each command, and for each fact that is not known by its own fields.
- **More runs when distributed**: a coordinator beside each component, a broker and a database, each to be watched.

## Reach
- **A coordinator has to keep running**, so a platform that stops a process between calls does not fit (Platform).
- **Nothing stands behind the component library for sensitive values** *(planned)*. A faulty library, or logic written without ours, can store one in the open, and no coordinator notices (Sealing).
- **angzarr does not guard its own door.** Who may send, read, delete or shred is for the platform to check.
- **Copies of a handler are not told apart**. Several may share its work, and two may now and then do the same event; one of the two is thrown away (Bus). Of a reactor's copies only one acts, unless one was held up for longer than its time and then goes on (Handlers).
- **Whoever restores a backup** restores the handlers' positions with it, and has to see to what was deleted since: old copies are the platform's (Store). A command that was refused and compensated may then be sent once more (Handlers).
