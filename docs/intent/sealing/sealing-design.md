---
parent: high-level-design
prefix: SEAL
---
# Sealing

## Purpose
Events are never changed, yet some of what they hold must be erasable: a person's data first of all, but also a
contract's terms or a deal's price. So a sensitive value is taken out of its message and stored encrypted ([forgettable payloads](../../prior-art.md#forgettable-payloads)), under the key
of its subject, and the message carries a reference to it (a [claim check](../../prior-art.md#claim-check)). Destroying the key erases all of the subject's values at
once ([crypto-shredding](../../prior-art.md#crypto-shredding)), and no event is touched.

**The feature is planned here and built later. Nothing of it is built now:** no field is marked, encrypted or shredded, and
what other pages say of sensitive values and shreds holds once it is. Until then data in an event stays readable, and
only deleting its stream removes it.

This part does **not** keep keys or decide who may shred (the platform does), erase the copies that a handler made (its
author does), or delete streams (Store). The words stand in the [high-level design](../../high-level-design.md); the
rules are in the feature files, as `@SEAL-...`. What `[proposed]`, `[open]` and `[inferred]` mean stands there too.

## More words
| Word | Meaning here |
|---|---|
| **Sensitive value** | What a field holds that its message definition marks as sensitive. |
| **Subject** | What a value is encrypted for and shredded with: a person, a company, a contract, a deal. The application names it by an id that says nothing by itself. |
| **Reference** | What a message carries in place of a value: its subject's id and a random name. If a value was already erased when the message was made, its reference has no name, since nothing was stored. |
| **Shredded**, **erased** | A subject is shredded: its key is destroyed. Its values then read as erased, which differs from "never set". |
| **Shred event** | angzarr's own event in a stream that held a value of a shredded subject. It carries the subject's id, and no reason `[proposed]`. |
| **Key store** | Where the keys are. The platform supplies it. |

## Marking

```mermaid
flowchart LR
  logic[Business logic] <-->|"value and subject, or erased"| co[Coordinator]
  co <-->|"the subject's key"| keys[(Key store)]
  co -->|"message with a reference; the value, encrypted"| store[(Its store)]
  store -->|message| bus((Bus))
  bus --> other[Another coordinator]
  other -->|"Get: the encrypted value"| co
  other <--> keys
  other <-->|"value and subject, or erased"| handler[Its business logic]
```

**The author marks a field**, and the logic names a subject with each value. A marked list is one value. A whole event
cannot be marked, so that it stays routable, nor a marked value put inside another: an event that is sensitive
throughout has one marked field that holds everything. A mark is never added to a message type that was ever released, a
command's included. The marked field comes in a new type `[proposed]`, so no release takes for clear what another takes
for marked.

**The application chooses the subject.** Everything of one subject becomes unreadable together and for good. A subject's
id must differ from every other's of any kind, or shredding contract 7 would erase customer 7. A value that concerns two
has one of them as its subject, or the deal between them.

**Nothing is left in the clear.** Between logic and coordinator a value travels beside its message, and its field stays
empty, whatever the message's format. The component library sees to that. It refuses a message in which a marked field is filled in, before the
author's code is called or an answer is sent, with an error that names the field and not what it holds. An answer like that is the logic's error. A state
like that is not handed over for a snapshot, which is logged, and its events stand `[inferred]`. A value without a subject is refused by the coordinator, which sees what
travels beside a message, and never looks into the message.

> **Warning.** Only the component library keeps a sensitive value out of its message. A faulty library, or logic written without ours, can
> store one in the open, and nothing stops it or tells you. A shred does not reach such a value: only deleting its stream does.

## What the logic is given
**The real value, always in a type of its own**, `Sealed`: the value with its subject, or erased, with its subject too.
An upcaster is given the same. The type tells the author that the value is sensitive; taking it out is one plain step.

```rust
match &event.email {
    Sealed::Held { value, subject } => greet(value, subject),
    Sealed::Erased { subject } => forget(subject),
}
let new = Sealed::of(Subject::new("s-91"), email);              // there is no way without a subject
let contact = AddContact { email: event.email.clone(), .. };    // passing one on, erased or not
```

Printing or logging a `Sealed` shows neither value nor subject. Reading an erased value is ordinary: the logic decides
what to do, and one that is passed on stays erased wherever it arrives.

**Whoever is no business logic is shown values closed**: the reader of events, an operator, and a caller, whatever he is
answered with `[proposed]`. The field is empty, and an enum beside the message
says `CLOSED` or `ERASED`. Whoever wants a value asks a projector that
keeps it. What a projector publishes is `[open]` (Handlers, *Publishing*).

## Where a value is
**One rule:** whatever the logic puts into a marked field of an answer is that event's or message's own value. The
coordinator that got the answer encrypts it and stores it. Nothing is compared or shared.
| Saved | Its values lie | They go |
|---|---|---|
| An event | In its stream's store, in the same write | By a shred, in every build; or with the stream, in a delete build |
| A snapshot | Beside it | When it is replaced |
| A message sent directly | In the sender's store, saved before sending, under the handler and the event it answers | When the handler's position moves past that event, or the event's stream is deleted |

*Example.* Customer 7's email is stored with its event, in Customer's store. A policy is given the event and answers
with a command to order 42 that holds the email. The policy's coordinator stores that value and sends a reference; Order
fetches it from there, and Order's own event gets a value of its own. So order 42 can be decided while Customer is down,
and keeps its email if customer 7 is deleted.

A client's command is not saved, so its values are only in memory. A target looks for a message's id before it fetches
anything, so a repeat needs no value. A slow copy of a message that was refused can find its value gone: that is only
logged, since nobody waits for it.

**The index.** Each store keeps, for each component and subject, where values of that subject are, written together with
the value, an erased one included. So a shred never searches the store. An export takes values and index along, and
never a key.

## The claim check
**A value is fetched by one gRPC call, Get**: many random names in; for each the bytes, or that the name is unknown.
Each store's coordinator serves it to other coordinators, for the values that it stored, and no other process goes
around it; in one process it is a plain call. The service does not know what it carries: no type, subject, stream or
key. It is served whenever the store can be read, also while the logic is down.

**Values lie in a table of the event store.** Files, Redis, S3 or GCS can stand behind the same call later.

**Whoever calls asks the key store first.** Only the key store knows what is erased, so the service never says it
`[proposed]`:
| Key store | Service | Outcome |
|---|---|---|
| Key destroyed, or the reference has no name | Not asked | Erased |
| Key lives | Bytes | The value; a permanent failure, if they fail the encryption's own check |
| Key lives | Unknown | The key store is asked again, since a shred may have come between. If the key still lives, the value is lost. For an event that is a permanent failure, unless its stream was deleted; it never passes for erased |
| One of the two is away | The call fails | None yet |

**A value that is lost or damaged** stops its stream for every handler that needs it, and no release mends that. If a backup
does not bring it back, the way out is to shred its subject: the value then reads as erased, and the stream goes on. The
cost is every other value of that subject.

**While one of them is away**, or if the platform supplied no key store, an event that holds a sensitive value waits, with
what follows it in its stream, an alert and no dead letter, and goes on by itself. So does an event whose answer holds one
while there is no key store. A caller is told to try again. A target that cannot fetch the values of a command or fact
tells its sender the same, and after a few tries the event that led to the message goes on the DLQ there.

## Keys
There is one key for each subject. The platform writes the key store, or takes one, and keeps it apart from the event store
and its backups, since a copy of both would undo an erasure. It must promise:
- one subject has one key, even if two processes first use it at the same moment;
- a destroyed key is unusable in every process as soon as the key store says so; opening a value therefore asks it each
  time;
- it remembers which subjects were shredded, or damage would pass for an erasure;
- a subject can be shredded that never had a key, and it says so then; asking about a subject makes no key.

## The shred
**Asking.** angzarr brings one small aggregate, *Shreds*, with **one stream for the whole application** `[proposed]`,
which cannot be deleted. Where it runs is Platform's to say. A shred is asked for by a management call: by an operator, a
program or a reactor. No handler can send it in an answer.

**The event first, then the key** ([intent and reconciliation](../../prior-art.md#write-ahead-intent)). *Shreds'* coordinator records *ShredRequested*, with the subject's id, has the key
destroyed at once, and then answers. **"Done" means that the key is destroyed**: nobody can read the values again. The
call waits for no stream or handler. If the key store is away, the answer is "recorded, not yet done": the values can
still be read, and angzarr goes on by itself when it is back. After a crash it goes on at the next start, since the
shred has a row in the outbox like any event, and the coordinators that follow *Shreds* are among those who have to hear `[proposed]`; or when the shred is asked for again. The answer also says if the subject never had a key, since the id may then be mistyped `[proposed]`; asking *IsDeleted* before the shred shows
the same.

**Telling the streams.** Every component's coordinator follows *Shreds* as a handler follows a stream, with a position,
a few tries and a dead letter. The logic is not asked, for nothing is left to refuse. For its own component the coordinator
1. has the key destroyed, if it still lives `[proposed]`. So no
   value is deleted while its key lives. While the key store is away the coordinator
   waits, without a dead letter, and goes on by itself (Bus);
2. records the shred event in each stream whose events held a value of the subject, ended ones included. The event's id is made from the request, so a try after a crash adds none twice. The same write deletes
   the values, and drops a snapshot that held one, since its state may have worked something out from it;
3. deletes what its messages have of the subject.

**Telling the handlers.** Each handler of such a stream is given the shred event in its order, and erases its own
copies. If the events that it follows hold marked fields and its author wrote nothing for a shred, it fails, with a
dead letter (Code generation). Where they hold none, unwritten code does nothing and the position moves on `[proposed]`.

**How to see how far it is.** Look first at the coordinator's position in *Shreds*: once it is past the request, all
streams of that component have been told. Only then does a handler's position in those streams say that it has handled
the shred. A coordinator of another program that missed the event with no broker between hears of it at the next shred, or when an operator has it brought
up to date (Bus). Until then its streams are not told, and the bytes stay,
unreadable.

**Afterwards** nothing new can be encrypted for that subject; the application gives a new id to whatever comes back.
If a command's events need a new value for that subject, the command gets angzarr's own error, which is final and says
why; a handler that sent the command is told as of a refusal. If a handler's own answer holds a new value
for that subject, that is the handler's error, in a fact too (below). A command that was on its
way is given to the logic with the value erased. So is an old event that its upcaster turns into one with a sensitive
value.

**A late fact**, such as a payment reported after the shred, is rejected by angzarr, not by the business logic. The
coordinator that cannot encrypt its value rejects it, or the target, if the key went while the fact was on its way. The
sender is told that sending it again does not help. A client still holds its fact, and may send it with the value erased.
A handler's fact is a permanent failure of the event that led to it, which goes on the DLQ (Bus). When that event is given
again, the values of that subject read as erased. A handler that passes one on sends the fact with the value erased, and
it is recorded; one that makes a new value for that subject fails until it is corrected `[proposed]`.

**What is left.** No encrypted bytes stay but in backups and copies, and in space not yet overwritten. If an older key
store is put back, a value whose bytes are still there can be read again; one whose bytes are gone counts as lost, and
its stream waits. Asking for the shreds again mends both; *Shreds* lists them.

## Two looks
**IsShredded**, for subjects: is the key destroyed? The key store answers yes or no. **IsDeleted**, for subjects or
streams: is no value or event of it, readable or not, in this component's store? Something that was never there is a
yes too, so before a shred a yes from every component means that nothing is kept for that id: check it. Many items go
in one call. Asking changes nothing and shows no content. If a store is away the call fails; it never guesses.

angzarr keeps no list of who has done its part; an application that wants one keeps it itself, for instance in a projector
that follows *Shreds*.

## What a shred cannot reach
The author must keep these free of sensitive data, or erase them when given the shred event:
- unmarked fields, a root, and an application's own error texts, which end up in dead letters and logs;
- an event from before its field had a mark. It reads as erased if an upcaster makes it sensitive, but the text stays in
  the store, and its stream is not told. Only deleting the stream removes it;
- what a projector published or keeps in its own storage, and what a reactor sent outside. The value can no longer be
  read when the shred event comes, so a handler must find its copy by the stream, or by an id that says nothing by
  itself. A reactor that found a value outside is told only if it had reported it to its stream;
- backups, exports and copies that the platform made;
- a stream that gets its first value of the subject just after its coordinator looked. It reads as erased, but is not
  told until the shred is asked for again, and its bytes stay until then.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| The component library checks that a marked field is empty | The coordinator checks it again, from the description | A coordinator never looks into a business message, so marked fields work in every format. The cost is in the warning under *Marking*. |
| A reference in the message, the value apart | Encrypted in the event, as [Axon](../../prior-art.md#axon) does; or travelling beside it | No value lies in a broker or on a link between coordinators, and a shred can delete it. The cost: a call for each value from elsewhere. A handler waits while the coordinator that stored the value is away, even if it never looks at it; behind a broker its other streams may then be held back too. |
| Each event and message has values of its own | One stored value that all refer to; finding by comparison what was passed on | Each stream stands by itself, and angzarr does not interpret an answer. The cost: more encrypted copies, and a write before a message is sent directly. |
| Encrypt for one subject, chosen by the application | Always for a person; a key for each stream; several subjects, any of which erases the value | Not only personal data must be erasable, and each value has one answer to "is it erased?". The cost: a value that concerns two goes with only one of them. |
| An erased value is a value | A replacement text, or an empty field, as in [Axon](../../prior-art.md#axon); a failure | An empty field passes for "never set", and a replacement text for a real one; a failure would stop every stream that holds the value. |
| A shred deletes the values too, in every build | Destroy the key alone; delete them only in a delete build | An erasure does not rest on the key alone: neither an old key store nor a broken cipher brings a value back from the store. No event is removed, so no special build is needed. |
| The event first, then the key at once | The key first; the key last, once every handler has erased its copies | With the key first, a crash between the two would leave streams untold, and nothing would say so. With the key last, a slow handler would keep the data readable. The cost: it stays readable for the moment between the two, while the key store is away, or after a crash in between until the shred is taken up again. |
| Every coordinator follows one stream of shreds | A register of components, and a reactor that calls them all | It needs nothing of its own to go on after a failure. The cost: angzarr cannot say whether all have done it. |
| The shred event stands in every stream concerned | In one place, each handler working out what it concerns | It arrives in order, like any event. The cost: a write for each stream. |
| A shred only by the management call | A message that a handler declares, as for a delete | One handler's mistake could erase many subjects for good. |
| Reject a late fact; a handler's event that led to it goes on the DLQ `[proposed]` | Record it at once with the value erased; keep the fact itself as a dead letter | It fails like any other message, and the sender decides what is sent instead. The cost: the handler's stream waits until the event is handled, and a client's fact is recorded only if the client sends it again. |

## Relies on
- **Aggregates**: a message's id (AGG-REPEAT-001); an ended stream takes the shred event (AGG-OVER-001); rejected
  facts (AGG-DECIDE-002, AGG-FAIL-001); dropped snapshots (AGG-STATE-001, -002).
- **Bus**: positions, tries, the DLQ and waiting (BUS-ORDER-003, BUS-STUCK-001, -002).
- **Handlers**: the shred event (HANDLER-SHRED-001).
- **Store**: values and index are saved, moved and overwritten (STORE-KEEP-002, STORE-MOVE-001, STORE-DELETE-002).
- **Management**: the call that shreds, *Backfill* (MANAGE-BACKFILL-001).
- **Code generation**: the mark, and `Sealed` (GEN-SEALED-001).
- **Platform and transports**: the key store, connections and TLS, who may shred, look or fetch, where *Shreds* runs
  (PLATFORM-CALL-001, PLATFORM-READ-001).
