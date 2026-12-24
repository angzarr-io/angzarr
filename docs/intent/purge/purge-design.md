---
parent: high-level-design
prefix: PURGE
---
# The purge

## Purpose
Erasing data is quick; reaching every copy of it is not. Handlers keep copies of their own, and one of them may be away, failing, or in a process that has just
crashed. This part sees an erasure through: it records that it was asked for, has the data's owners erase it, has every handler that may hold a copy told, and
says when all of them have confirmed.

It does **not** erase anything itself. The owner of a stream wipes it (Store), each aggregate finds and records what a shred reached (Sealing), each handler
erases its own copies (Handlers). Nor does it decide who may ask: the host does. An end erases nothing and is no purge.

What the owner has not decided is marked `[proposed]`. The words stand in the [high-level design](../../high-level-design.md).

## More words
| Word | Meaning here |
|---|---|
| **Purge** | One erasure: a wipe of one root, or a shred of one subject. |
| **Owner** | The coordinator of the aggregate, or of the process manager, whose stream it is. |
| **To confirm** | Said of a handler: it was given the wipe or the shred of a stream, and handled it. |
| **Purge register** | The list of every owner and handler that has ever started, less those that an operator retired. The purge aggregate keeps it. |

## How it works
```mermaid
flowchart LR
  who["Operator, or a handler"] -->|request| pa[Purge aggregate]
  pa -->|requested| store[(Its stream)]
  store --> pr[Purge reactor]
  reg[(Purge register)] -->|whom to ask| pr
  pr -->|"a shred only: destroy first"| key[(Key store)]
  pr -->|"wipe or shred this, and wait for these handlers"| owner[Each owner]
  owner -->|"the event, in its stream"| h[Each handler]
  h -->|confirmed, or its error| owner
  owner -->|both, for each stream| pr
  pr -->|"fact: all have confirmed"| pa
  pr -->|"after a few tries, somebody missing"| letter[(Letter)]
  letter -->|an operator replays it| pr
```

angzarr brings an aggregate and a reactor of its own, which run together. The host includes them if it will ever purge: embedded in its process; distributed as
one more component `[proposed]`. They are ordinary ones: the bus, waiting, letters and looks are those of any handler.

**Asking.** A request is a command to the purge aggregate. Each root or subject has one purge stream, whose root angzarr works out from what is to be erased
`[proposed]`. Accepted means recorded: from then on the purge needs nobody who asked. Nothing is erased yet. An operator asks for either kind. A handler may
send a wipe, declared like any message it sends. It has no message for a shred: a reactor makes the operator's call, and must not wait in it, since it would
wait for itself.

**What cannot be done is refused**, and nothing is recorded: a wipe where the owner's build cannot wipe, an aggregate that is not in the register, or a purge of
the purge aggregate's own streams `[proposed]`. A shred works in every build. A root that has no stream is no refusal, for a handler may still hold a copy; the
answer says that there was none.

**A handler's wipe in a build that cannot wipe** does not get that far: the handler's own coordinator holds it back and logs it, and the handler is not called
about it. Only if its own build can wipe, and the owner is in another process whose build cannot, is the wipe sent and then refused; the handler is told as of
any refusal `[proposed]`. If the owner's build changes after a wipe was accepted, the purge stays open until that owner can wipe again.

**Doing it.** For a shred, the reactor first has the key destroyed. Then it calls the owners at once: for a wipe the one, for a shred every one in the register.
Each erases as its own part says, and the call names all of the register's handlers that follow it. This is the ordinary call that waits: each handler is given
the event in its stream's order, once, and answers or fails beside the others. So an author learns only "order 42 was wiped", from the stream, as an event. When
everyone has confirmed, the reactor sends one fact, and the purge aggregate records the purge as complete.

**If anybody is missing**, the reactor's step has failed, as a transient. The bus tries it a few times, and then leaves a letter, which names who has not
confirmed and why, and alerts. Nothing tries it again by itself. The purge goes on when an operator replays that letter, or when somebody asks for the same
purge again, since that is the next event of its stream. If the host has old letters of transients put back on the bus, this one is among them `[proposed]`.

**Each try is the whole call again**, with the register read anew, and does no harm. A destroyed key stays destroyed. A stream that was wiped, or has its purge
event, is left as it is. A handler that has confirmed says "already handled"; one that had failed on an earlier event is given that first, or, after a wipe,
nothing older; so its own letter needs no replay. The last fact has the same id each time, and is recorded once.

| What happens before all have confirmed | What is left | What takes it up |
|---|---|---|
| An orderly stop; or a crash, if the host has the unfinished list kept at every write | The purge stream's name on the bus's unfinished list | The next start, by itself |
| Any crash, once there is a letter | The letter | An operator who replays it, or a new request |
| A crash before that, without that option | The request in its stream, and no letter | A start warns that something may have been left; an operator asks what is behind, and has it caught up; or somebody asks again |

The last row is the weak spot. Until somebody looks, copies stay, and for a shred that had not begun the data itself can still be read. A host that cannot
accept this turns the option on. Whoever must be sure waits for "complete".

## Whom it asks
The purge register is state of the purge aggregate, made of its events like any other state. It is one stream, beside those of the purges. Who registers, and
what takes a handler off the list, is `[proposed]`:

| Command | Who sends it | Event |
|---|---|---|
| **Register** | The coordinator of each owner and handler, at each start: its name, what it owns or follows, whether it can wipe | *Registered*, the first time; *Registration changed*, if it says something new; *Registered again*, after it was retired; none, if all is known |
| **Retire** | An operator | *Retired* |

**Nothing leaves by itself** `[proposed]`. A handler of any kind counts, running or not, since a database outlives its program. An operator retires it once its
copies are gone: one taken out of the application, or a projector replaced under a new name. The purge reactor reads the register anew at each try, so an open
purge completes without it when it is next tried. If it starts again, it counts again, but hears nothing of the purges completed meanwhile. The register's
history shows who was on it at any past purge.

**Two weak spots.** In one process a handler is registered before it is given any event. Between processes the command is sent until it is taken, and events do
not wait for that: a brand-new handler is not asked by a purge that completes just then, though its stream still brings it the event. And a handler that was
taken out before the application first ran with the register was never on it, so no purge asks for its copies.

**For one stream only**, an operator can have a handler skip the event, as any other; that counts as confirmed, and the operator is told so before `[proposed]`.

## What the asker learns
Whoever wants certainty waits for the purge reactor, by the ordinary call that waits. The answer is **complete**, with each owner and handler that confirmed and
on how many streams; or **not yet**, with each one that has not, the streams and the cause. The wait ends at its time limit and stops nothing. Later the same is
seen in the letter. Asking again is recorded as another request in the same purge stream, and the first is finished before it. It finds what is done, does what
is missing, and destroys again a key that an older copy of the key store brought back.

A purge stream stays for ever, in every build. It holds only what was erased, by its root or the subject's id, who confirmed, and when: so neither id may say
anything by itself.

## Meanwhile, and at the edges
- **A stream that is written to while its purge runs.** Until the owner wipes it, it takes events, and they go too; afterwards it refuses them. For a shred
  nothing new can be encrypted once the key is gone, so an event that lands after the streams were found holds only erased values.
- **Several stores.** Each owner writes once in its own store, and no write spans two. A handler whose records are elsewhere clears them when told; until then a
  lookup may show, and an outbox may send, what was made from wiped content. The purge is not complete before that.
- **What others recorded** because of the erased events stays, unless a policy or process manager carries the news on by an ordinary message.
- **A handler that never confirms** keeps the purge open, with one letter, until an operator has it skip or retires it, and replays the letter.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| A purge is an aggregate's stream, carried out by a reactor | A note for each handler in the owner's store; the admin application asking everyone; the asker asking again | The notes do not reach other stores, the application keeps nothing, and an asker may be gone. The cost: a wipe is no longer one step, and one component more between processes. |
| Wipes and shreds share it | One for each | Whom to ask, going on and answering are the same. |
| Handlers are told through their streams, by the owner | The reactor calls each handler | Order, "already handled" and one form for authors come with it. The cost: the owner is asked again at each try. |
| Record the request, then destroy the key `[proposed]` | Destroy the key first | A crash between them would leave a dead key, and no trace that anyone must still be told. The cost: until the reactor has run, the data can still be read. |
| Treat an unfinished purge as any failure: a few tries, then a letter | Try without end; a timer over a list of open purges | It needs nothing of its own. The cost: a purge waits for an operator, even if the missing handler is back a minute later. Who has confirmed so far is in the letter, not in the stream. |
| Leave it to the host whether a crash can cut off a purge before its letter | Save a note for the reactor with each request | The bus has that option for every event, so a purge needs none of its own. The cost: without it, such a purge lies until somebody looks. |
| A register that lasts, kept by the purge aggregate | Ask those that run now; a list in the host's settings | One that is away would be forgotten, and the purge would look complete; a list kept by hand goes stale. The cost: whoever takes a handler away must retire it, or purges stay open. |
| The register says whom to ask | Notes for each subject of where its values went, sent to the purge aggregate by a policy whenever such a value is recorded or handled | Notes cannot serve wipes, which name no subject, and cost a message for each event and each handler. The cost: a shred also asks those that never held a value of the subject. |
| Everyone in the register is asked, and the asker names nobody | The asker names handlers | A forgotten one would keep its copy unnoticed. The cost: one slow handler keeps the answer at "not yet". |
| A handler's wipe is held back and logged by its own coordinator, in a build that cannot wipe | Send it, and have the purge aggregate refuse it | Its author need not deal with a refusal that only the build causes. The cost: a second check, and only the log tells of it. |
| Any other wipe that cannot be done is refused when asked for | Accept it, and try until it can be done | Whoever asked learns it at once. |

## Relies on
| Part | Where | What this part does with it |
|---|---|---|
| Store | Wiping, STORE-WIPE-001, -003 | The wipe itself |
| Sealing | Shredding a subject; The index, SEAL-SHRED-001, -002 | Destroying the key; finding the streams; the event in each |
| Handlers | Wipes, ends and shreds, HANDLER-WIPE-001, -SHRED-001 | What a handler is given, a process manager in each flow it concerns |
| Bus | How it works, BUS-CALL-001, -002, BUS-STUCK-002, -003; an orderly stop and a start, BUS-RUN-001, -002, -004 | Naming handlers, "already handled", the few tries and the letter, the unfinished list and its option, the warning after a crash |
| Aggregates | Repeats and conflicts, AGG-REPEAT-001; Failures | A repeated request or fact is known by its id; refusals |
| Management | Looking; Acting, MANAGE-REPLAY-001, -SEE-003, -SKIP-001 | Passes on a request and a retirement; shows and replays the letter; shows a purge that a crash cut off as behind |
| Code generation | What an author declares | A wipe is a message that a handler declares |
