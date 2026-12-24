---
parent: high-level-design
prefix: SEAL
---
# Sealing

## Purpose
Events are never changed, yet some of what they hold must be erasable: a person's data first of all, but also a contract's terms or a deal's price. So a
sensitive value is taken out of its message and stored encrypted, under the key of its subject; the message carries a reference to it. Destroying the key erases
all of the subject's values at once, and no event is touched. This part covers marking, encrypting, storing, fetching and shredding such values.

It does **not** keep keys (the host does), erase copies that a handler made in the clear (its author does), delete streams (Store), or decide who may shred (the
host). Nor does it hide a value from some business logic only: a key opens it for all or for none. The words stand in the [high-level
design](../../high-level-design.md). The rules are in the feature files, as `@SEAL-...`.

## More words
| Word | Meaning here |
|---|---|
| **Sensitive value** | A field that its message definition marks as sensitive. |
| **Subject** | What a value is encrypted for and shredded with: a person, a company, a contract, a deal. The application names it by an opaque id, one that says nothing by itself. |
| **Reference** | What a message carries in place of a value: its subject's id and a random name. One without a name stands for a value that was erased already when it was put there. |
| **Shredded**, **erased** | A subject is shredded: its key is destroyed. Its values then read as erased, which differs from "never set". |
| **Shred event** | angzarr's own event in a stream that held a value of a shredded subject. It carries the subject's id, and no reason. |
| **Key store** | Where the keys are. The host supplies it. |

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

**The author marks a field**, and the logic names a subject with each value. A marked list is one value; data of several subjects goes into a repeated message
with the mark inside. A whole event cannot be marked, nor a marked value put inside another: an event that is sensitive throughout has one marked field that
holds everything. A mark is never added to a message type that was ever released, a command's included: the marked field comes in a new type `[proposed]`. So no
release takes for clear what another takes for marked.

**Choosing a subject** is the application's. Everything of one subject becomes unreadable together and for good, so it should be something that is over when it
is shredded: the contract, not the company, when a contract ends. Its id must differ from every other subject's of any kind, or shredding contract 7 would erase
customer 7. A value has one subject. If it concerns two, the application picks one, or makes the deal between them a subject of its own.

**Nothing is left in the clear.** Between logic and coordinator a value travels beside its message, and its field stays empty. The component's description names
its marked fields, those inside another message by the path to them. The coordinator looks only at whether these are empty, never at what an answer means. A
message in which one is filled in, or a value without a subject, is refused before anything is stored, with an error that names the field and never what it
holds. A client is told; otherwise it is the logic's bug, and its letter names the event and the field, not the answer. A snapshot like that is not saved, which
is logged, and its events stand. A component whose description names no such field is not covered.

**A fact from outside** that holds a sensitive value must have an id from its sender, or it is refused; Aggregates says why.

## What the logic is given
**The real value, always in a type of its own**, `Sealed`: the value with its subject, or erased, with its subject too; never a reference, encrypted bytes, or
the bare value. An upcaster is given the same. The type tells the author that the value is sensitive. It guards nothing from him: taking the value out is one
plain step.

```rust
match &event.email {
    Sealed::Held { value, subject } => greet(value, subject),
    Sealed::Erased { subject } => forget(subject),
}
let new = Sealed::of(Subject::new("s-91"), email);              // there is no way without a subject
let contact = AddContact { email: event.email.clone(), .. };    // passing one on, erased or not
```

```python
match event.email:
    case Sealed.Held(value=email, subject=who): greet(email, who)
    case Sealed.Erased(subject=who): forget(who)                # a type of its own; never None, "" or a text
new = Sealed.of(Subject("s-91"), email)
contact = AddContact(email=event.email)
```

"Never set" is an `Option` or `None` around it; an empty text that was set is a value. Printing or logging a `Sealed` shows neither value nor subject. Reading
an erased value is ordinary: the logic decides, and may pass it on, and it stays erased wherever it arrives.

**Whoever is no business logic**, such as the caller of a query, one who is answered with events or messages, or an operator, is shown them closed: the field is
empty, and an enum beside the message says `CLOSED` or `ERASED` for each value. A read model that angzarr keeps is read opened, by a lookup or as the answer of
a projector that a caller waited for `[proposed]`. What a projector publishes to the outside leaves opened.

## Where a value is
**One rule:** whatever the logic puts into a marked field of an answer is that event's or message's own value. The coordinator that got the answer encrypts it
and stores it, in one write with what holds it, and it goes with that. Where the logic had it from is its own business: nothing is compared or shared. An erased
value that is passed on is a reference without a name. A client's command is not saved; its values are in memory until it is answered.
| Saved | Its values lie | They go |
|---|---|---|
| An event | In its stream's store | With the stream, or by a shred; both only in a delete build |
| A snapshot; a kept entry | Beside it; for an entry kept only in memory, there, encrypted | When it is replaced, in any build |
| A message in an outbox or a letter | With it | With it, once its handler has taken the answer, a refusal included; in any build |
| A message sent directly | In the sender's store, saved before sending, under the handler and the event it answers | In the write that moves the handler's place past that event, by an answer or a skip; and when the event's stream is deleted; in any build |

*Example.* Customer 7's email is stored with its event, in Customer's store. A policy is given the event, opened, and answers with a command to order 42 that
holds the email. Its coordinator stores that command's value and sends a reference. Order fetches the value from the policy's coordinator, and its own event has
its own value. So order 42 is decided while Customer is down, and keeps its email if customer 7 is deleted. An author who wants no second copy has the order
name the customer, instead of holding the email.

**A message refers only to values of its own**, so none is lost while its sender still has it. A target looks for a message's id before it fetches anything. A
slow copy of a refused message can find its value gone: nothing is recorded, and that is logged without an alert, for nobody waits for it.

**The index.** Each store keeps, for each component and subject, where values of that subject are, written in the same write as the value, an erased one
included. A shred reads that part of it, and never searches the store. An event's entry stays when a shred deletes the bytes, and goes with its stream. An
export takes values and index along, and never a key.

**Searching.** Encrypted values cannot be searched. A projector may build a searchable model from the opened values, and must take a subject out of it when
given the shred event.

## The claim check
**The service** is one gRPC call, **Get**: many random names in; for each a oneof out, the bytes or an `Absence`: `UNKNOWN`, or `UNSPECIFIED`, which is refused.
It does not know what it carries: no type, subject, stream or key, nor that the bytes are encrypted. Each store's coordinator serves it, and no other process
goes around it; in one process it is a plain call. It is served whenever the store can be read, also while the logic is down or the coordinator is not "ready".
An event's values are asked of its aggregate's coordinator, a message's of its sender's.

**Values lie in a table of the event store**, in the event's own write. Files, Redis, S3 or GCS can stand behind the same call later: no reference names a
backend. They need a safe order of writing and clearing first.

**The claim check code**, one for every kind of coordinator, gives the value, or an enum that says why not.
| Key store | Service | The code gives |
|---|---|---|
| Destroyed, or the reference has no name | Not asked | `ERASED` |
| Lives | Bytes | The value. If the encryption's check fails, which covers the name, it is a bug |
| Lives | `UNKNOWN` | The key store is asked once more, since a shred may have come between: `ERASED`, or else `UNKNOWN`: lost. For an event that is a bug, unless its stream was deleted; it is never shown to logic, nor taken for erased |
| One of them is away | The call fails | No answer |

**While one of them is away**, or if the host supplied no key store, an event that holds a sensitive value waits with what follows it in its stream, with an
alert and no letter, and goes on by itself. So does one whose answer holds such a value while the key store is away. A caller is told to try again. A target
that cannot fetch a command's or fact's values says "try again" too, and the message leaves a letter with its sender after a few tries.

**What this asks of the host.** Each target reaches everyone who sends it sensitive values. The host decides who may call Get; whoever may also has the key
store, so he can open every value whose name he has, 128 random bits. And it supplies TLS on each link that crosses a network and carries real values: from a
client to a coordinator, from a coordinator to its business process, and from a projector's coordinator to whoever looks something up.

## Keys
One key for each subject, in the host's key store, kept apart from the event store and its backups: a copy of both would undo an erasure. The host writes the
key store, or takes one, and it must promise:
- one subject has one key, even if two processes first use it at the same moment;
- a destroyed key is unusable in every process as soon as it says so, so opening a value asks it each time;
- it remembers which subjects were shredded, or damage would pass for an erasure;
- a subject can be shredded that never had a key, and asking about a subject makes none.

Only *Shreds'* coordinator needs the right to destroy a key. A copy of the data for another deployment must not be given a key store that can destroy the real
keys.

## The shred
**Asking.** angzarr brings one small aggregate, *Shreds*, with **one stream for the whole application** `[proposed]`, which cannot be deleted. An App adds it by
itself if a component marks a field; distributed it is one more component. The host keeps it for as long as a store holds sealed values `[proposed]`. A shred is
asked for by the management call: by an operator, a program or a reactor. No handler can send it in an answer.

**The key first, then the event.** *Shreds'* coordinator has the key destroyed, and then records *ShredRequested*, with the subject's id. **Accepted means: the
key is destroyed**, and nobody can read the values again. It does not mean that any stream or handler has been told, and the call waits for no handler. If the
key store is away, nothing is recorded, and the answer is "try again".

**Telling the streams.** Every coordinator follows *Shreds*, whether its component marks a field or not, with a place, a few tries and a letter. The logic is
not asked, for nothing is left to refuse. For its own component alone it
1. records the shred event in each stream whose events held a value of the subject: it finds them in its index, ended ones and a process manager's flows
   included. The event's id is made from the request, so a try after a crash adds none twice. The same write drops a snapshot that held such a value, since its
   state may have worked something out from it, and **in a delete build** deletes the values;
2. in a delete build, deletes what its entries, messages and letters have of the subject.

**Telling the handlers.** Each handler of such a stream is given the shred event in its order, and erases its own copies; a policy or process manager may carry
it further. If the events it follows hold marked fields and its author wrote nothing for a shred, that fails as "unimplemented", a bug: the first shred leaves a
letter and an alert, and the handler's place stays there until the author has written it. Where no such field is followed, it is passed over `[proposed]`.

**How to see how far it is.** First, the coordinator's place in the stream of shreds: past the request, all streams of its component have been told. Only then
does a handler's place in those streams say that it has handled the shred; before that it can look up to date without having been told. Both are Management's
look *What is behind*.

**A coordinator that was away** hears of the shred from its broker, if that still has the event, or from its list of unfinished work; otherwise at the next
shred, or when an operator has it caught up. Until then its streams are not told, and in a delete build its bytes stay; nobody can read them.

**Afterwards** nothing new can be encrypted for that subject. A command whose recording needs it is refused; a handler whose answer needs it, but for a fact,
has a bug. What comes back is given a new id by the application. A command on its way is given to the logic with the value erased; so is any message whose
sender knew it as erased, and an old event that its upcaster turns into one with a sensitive value.

**A late fact** that needs it, such as a payment reported after the shred, is rejected by angzarr, not by the business logic: by the coordinator that cannot
encrypt the value, or by the target, if the key went while the fact was on its way. The sender is told, and told that sending it again does not help. It is kept
as a letter without the value, a client's too, with an alert; the same fact again is the same letter. If a handler sent it, the letter is with that handler, and
the event counts as handled `[inferred]`. An operator who replays it has it recorded with the value erased, and so is what the aggregate's own logic then adds
for that subject `[inferred]`; one who deletes it lets it go.
| After a shred | In any other build | In a delete build |
|---|---|---|
| Encrypted bytes | Stay, unreadable, in the store of each stream that recorded them | Deleted |
| An older key store is put back | The values can be read again | They are lost, not erased: an alert, and those streams wait |

Both the last row, and bytes that shreds left before a delete build came, are mended by asking for the shreds again; the stream of shreds lists them. In any
other build the encrypted bytes stay for good, and whether that is enough by law is the application's to judge; in a delete build the same holds only for
backups and for space not yet overwritten.

## Two looks
**IsShredded**, for subjects: is the key destroyed? Yes or no, from the key store. **IsDeleted**, for subjects or streams: yes, if nothing of it is here; no, if
something is. Asked of a coordinator, it answers for its own component, from the index and the streams; that something was never here is a yes too. "Here" means
in the store's tables: overwriting the space is Store's matter. Many items go in one call; in one process the App answers for each component by name. Asking
changes nothing and shows no content. If a store is away the call fails; it never guesses. The host decides who may ask.

**Keeping a list** of those who must take part is an ordinary reactor's work, declared idempotent, that only follows *Shreds*:

```rust
async fn shred_requested(&self, event: ShredRequested, at: Sequence) -> Result<(), Failure> {
    let mut missing = Vec::new();
    for name in &self.components {                              // the application's own list
        if self.looks.place(name, SHREDS).await? < at { missing.push(name) }
    }
    if missing.is_empty() { Ok(()) } else { Err(Failure::transient(Missing(missing))) }
}
```

It hears of the request when they do, so with a broker or many streams its first tries often come too early and leave a letter; replaying that asks again. It
learns of coordinators, not of a handler's own copies.

## What a shred cannot reach
The author must keep these free of sensitive data, or erase them when given the shred event:
- unmarked fields, a root, and an application's own error texts, which end up in letters and logs;
- what a type without the mark holds, such as an event from before its field had one. It reads as erased if an upcaster makes it sensitive, but the text is
  still in the store, and its stream is not told. Only deleting the stream removes it;
- what a projector published or keeps in its own storage, and what a reactor sent outside. The value can no longer be read when the shred event comes, so a
  handler must find its copy by the stream, or by an id that says nothing by itself. A reactor that found a value outside reports it to its stream first, or is
  not told;
- backups, exports and copies that the host made;
- a stream that gets its first value of the subject just after its coordinator looked. It reads as erased, but is not told, and in a delete build its bytes
  stay, until the shred is asked for again.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| A reference in the message, the value apart | Encrypted in the event, as Axon does; or travelling along beside it | No value lies in a broker, nor on a link between coordinators, and a shred can delete it. The cost: a fetch for each value from elsewhere, and three effects. A handler waits while the coordinator that stored the value is away, even if it never looks at it. Behind a broker, which brings only so many unanswered events, its other streams may then be held back too. And whoever adds a handler that sends a sensitive value to Order must connect Order to it, or each such command ends in a letter. |
| Each event and message has values of its own | One stored value that all refer to; a comparison that finds what was passed on | Each stream stands by itself, no reference points at what may go, and angzarr does not interpret the logic's answer. The cost: more encrypted copies, and a write before a message is sent without an outbox. |
| Encrypt for a subject that the application chooses | For a person always; one key for each stream, or each event | Not only personal data must be erasable. A subject is in many streams, and one stream may hold several. The cost: the application must keep ids apart, and choose well. |
| One subject for each value | Several, any of which erases it | One value then has one key and one answer to "is it erased?". The cost: a value that concerns two is erased with only one of them. |
| Mark single fields, one level deep | Mark whole events, or values inside values | An event stays routable, and one shred never hides another subject's value. What is given up can be written with one marked field, or two side by side. |
| Logic gets the real value, in a type of its own | A bare value; a permission, callback or record of each reading | Its author knows that it is sensitive. The cost: one step to take it out. |
| An erased value is a value | A replacement text, or null, as in Axon; a failure | A blank passes for "never set"; a failure would stop every stream that holds the value. |
| The claim check service never says "erased"; the code that calls it does `[proposed]` | A mark in the service for each deleted value | Only the key store knows it, and the service stays ignorant of what it carries. The cost: with an older key store put back, a deleted value reads as lost. |
| The coordinator checks the marked fields that the component's description names | Trust the generated code; search every message for marks | Code that ignores the mark would leave the value in the clear for ever. The cost: a look at each marked field, and a component whose description names none is not covered. |
| Values are deleted by whoever holds them, when their stream or subject goes | An expiry time; leaving it to the host, as Temporal and NServiceBus do by default | An expiry would destroy records that must be kept. The cost: an index, written with each value. |
| The key first, then the event | The event first, and the key as its consequence; the key last, once every handler has erased its copies | No recorded request has a living key, and no slow handler keeps the data readable. The cost: a request while the key store is away is not remembered; and if there is a crash between the two and nobody asks again, no stream is told and nothing says so. |
| *Shreds* has one stream, and every coordinator follows it | A register of components, and a reactor that calls them all; one stream for each subject | Nothing of its own to go on after a failure, and the next shred brings what was missed. The cost: angzarr cannot say whether all have done it. |
| Record the shred event in every stream concerned | Record it in one place, and let each handler work out what it concerns | It arrives in order, like any event. The cost: a write for each stream. |
| A shred only by the management call | A message that a handler declares, as for a delete | One handler's bug could erase many subjects for good. |
| Encrypt nothing new for a shredded subject | Give it a new key | A late message would bring it back. The cost: what comes back needs a new id. |
| Reject a late fact, and keep it as a letter without the value | Record it at once with the value erased; have its stream wait | It concerns something that was meant to be gone, so an operator decides whether it is kept. The cost: until then the record lacks something that happened, and a replayed fact stands after later ones. |
| Drop the snapshot | Keep it, as is done for handlers | It can be made again; what a reactor remembers cannot. |
| No lookup by an encrypted value | A searchable fingerprint beside it | A fingerprint of an email identifies its owner, and would outlive the key. |
| Large values that are not sensitive stay in their event | The same mechanism without a key | Nobody uses it yet, and it needs nothing new in the service. The cost: until then a large value makes its event large. |

## Relies on
| Part | Heading, rule | What this part does with it |
|---|---|---|
| Aggregates | Repeats and conflicts, AGG-REPEAT-001 | A shred event that is tried again is recorded once; a fact with a sensitive value needs an outside id |
| Aggregates | Ended streams, AGG-OVER-001 | An ended stream takes the shred event, though no other message |
| Aggregates | From arrival to answer, AGG-DECIDE-002; Failures, AGG-FAIL-001 | The business logic refuses no fact; here angzarr rejects one, and keeps it, a client's too |
| Aggregates | State, snapshots and old events, AGG-STATE-001, -002 | An erased value counts as read; a dropped snapshot changes no decision |
| Bus | How it works, BUS-ORDER-003, BUS-STUCK-001, -002 | A rejected fact is an answered one; an event waits while the key store or an owner of values is away; places, tries, letters, and catching up |
| Handlers | HANDLER-SHRED-001, HANDLER-READ-002 | Each handler is given the shred event, a process manager in each flow it concerns; a lookup opens values |
| Store | One write; moving to another; deleting, STORE-KEEP-002, STORE-MOVE-001 | Values and index are saved, exported and deleted with what holds them; what is deleted is overwritten |
| Management | Looking; Acting, MANAGE-SEE-003, MANAGE-REPLAY-001 | Passes on the call that shreds; shows who is behind; shows, replays and deletes the letter of a late fact |
| Code generation | What an author declares, GEN-SEALED-001 | The mark on a field, and its place in the component's description; the type `Sealed`; what an unwritten shred does |
| Host and transports | What the host hands in; What a call says, HOST-CALL-001; Reading events, HOST-READ-001 | Key store, connections and TLS; who may shred, look and call Get; a reader of events sees values closed |
