---
parent: high-level-design
prefix: SEAL
---
# Sealing

## Purpose
Events are never changed, yet some of what they hold must be erasable: a person's data first of all, but also a contract's terms or a deal's price. So a
sensitive value is stored only encrypted, under the key of its subject. Destroying that key erases all of the subject's values everywhere at once, and no event
is touched. This part covers encrypting and opening such values, what a destroyed key means to whoever reads them, and how a subject is shredded.

It does **not** keep keys (the host does), erase copies that a handler made in the clear (its author does), remove whole streams (Management wipes), overwrite
freed disk space (Store), or decide who may shred (the host). Nor does it hide a value from some readers only: a key opens it for all business logic or for
none. The words stand in the [high-level design](../../high-level-design.md). The rules are in the feature files, as `@SEAL-...`.

## More words
| Word | Meaning here |
|---|---|
| **Sensitive value** | A field that its message definition marks as sensitive. |
| **Subject** | What a value is encrypted for and shredded with: a person, a company, a contract, a deal. The application names it by an opaque id, one that says nothing by itself. |
| **Key store** | Where the keys are. The host supplies it. |
| **To shred** | To destroy one subject's key, and record it in every stream that held a value of that subject. |
| **Erased** | What a value reads as after its subject was shredded. It differs from "never set". |
| **Purge event** | The sensitive-data purge event: angzarr's own event, which names a subject whose values in this stream were shredded. |

## A value's life
```mermaid
flowchart LR
  logic[Business logic] -->|"value, and its subject"| co[Coordinator]
  co <-->|"its subject's key"| keys[(Key store)]
  co -->|encrypted| store[(Event store)]
  store -->|encrypted| bus((Bus))
  bus --> other[Another coordinator]
  other <--> keys
  other -->|"value, or erased"| handler[Its business logic]
```

**Marking.** The author marks the field, and the business logic names a subject with each value. A marked list is one value of one subject; data of several
subjects goes into a repeated message, with the mark inside it. A value without a subject is the logic's bug, and nothing is recorded: it could never be erased.
A field marked only later protects only later events; what is already stored in the clear can only be wiped. A whole event cannot be marked, nor a marked value
put inside another; both could be added later. An event that is sensitive throughout has one marked field that holds everything, and two values of different
subjects stand side by side.

**Choosing a subject** is the application's; angzarr treats all alike. Everything of one subject becomes unreadable together and for good, so the subject should
be something that is over when it is shredded: the contract, not the company, when a contract ends. Its id must differ from every other subject's of any kind,
or shredding contract 7 would erase customer 7. A value has one subject. If it concerns two, such as a price agreed between a buyer and a seller, the
application picks one or makes the deal a subject of its own; shredding any other leaves the value readable. A whole stream can be a subject too, under an id
that the application gives it. A shred then erases its sensitive values, in its forks too, and its events stay; a wipe removes the events.

**Encrypting and opening** is the coordinator's work, for every component. Business logic never holds a key. A value is encrypted before it is stored or put on
the bus, in an event, a snapshot, an entry, a letter or a waiting message alike. It is opened for business logic, for an upcaster, and for a reader of a read
model that angzarr keeps, at each read. Whoever is shown events, or answered with events or with messages that a handler decided to send, sees that a value is
there, not what it is. Between the business logic and its coordinator values travel in the clear, so the host secures that link.

**Reading an erased value** is ordinary. The logic is told "erased", decides, and may pass it on; it stays erased wherever it arrives. An erased value never
stops a stream. Every other value that cannot be opened does, as any failure: a key store that is away, or that the host did not supply, is a transient; a key
that was lost without a shred, or a damaged value, is a bug. So the key store must remember which keys it destroyed, or damage would pass for an erasure.

## Shredding a subject
**One request, one command for each stream.** Whoever asks names the subject. The key goes first, so whatever happens next, nothing can be read again. Then each
aggregate finds its own streams in the index and has each record the purge event, which carries the subject's id. The business logic is not asked, for nothing
is left to refuse. An ended stream records it too, and so does a process manager's flow that recorded such a value. The event gives no reason; its correlation
leads back to the request. In one process the request goes to every aggregate; between processes the admin application asks every aggregate registered with it
and lists each one's answer. The later ones find the key already gone. Business logic has no message of its own for this: a reactor that must shred makes the
same call as an operator.

**What the call waits for.** The caller may name handlers of any kind, as in any waiting call. A name that nobody knows is refused before anything is done. For
each stream, the answer holds what each named handler that follows it answered to the purge event, or its error. A handler that is behind is first given what it
missed, in which the values already read as erased. One that is stuck, suspended or slow holds up no other, and not the caller beyond the time it gives. An
aggregate that could not be reached is named too. An answer shows that a handler handled the event, not that angzarr looked into its storage. Handlers not named
are given the event as usual, and the answer does not speak for them; Management shows who has not had it.

**Asked again, a shred goes on.** Nothing works on it in the background, and nothing remembers it but the destroyed key and the purge events. The command to
each stream has the same id every time `[inferred]`, so nothing is recorded twice. A named handler that had not handled it does so now; one that had is "already
handled", which is what the caller hoped for.

**Afterwards** nothing new can be encrypted for that subject. A command that needs it is refused. A handler whose answer needs it, but for a fact it sends, has a
bug, and its stream waits. An old event that its upcaster turns into one with a sensitive value reads as erased. What comes back is given a new id by the application.

**A late fact** that needs it, such as a payment reported after the shred, is rejected by angzarr, not by the business logic, by the coordinator that finds the
key gone. Its sender is told, and told that sending it again does not help. That coordinator keeps the fact as a letter without the subject's values, and alerts.
A client's fact is kept too, though a client's failed messages otherwise are not: this one did happen, and its sender cannot mend it. The same fact sent again
is the same letter. If a handler sent it, the letter is with that handler; the rejection is final, so the event counts as handled and nothing waits
`[inferred]`. An operator who replays the letter has the fact recorded with the values erased; one who deletes it lets it go.

## The index
Each event store keeps, for each subject's key, where values encrypted with it are, written in the same write as the value. A shred reads that subject's part of
it and never searches the store. An event's entry in it goes only when its stream is wiped, a fork wiped alone taking only its own, not when a shred deletes the
value, so asking again finds the same streams. An export takes values and index along, and never a key.

| Place | Names a stream that records the purge event? |
|---|---|
| An event, in any stream, a flow's own included | Yes |
| A fork that reads such an event from its parent | Yes, the fork records its own `[inferred]`: its handlers made copies too |
| A snapshot | No: its stream is already named by its events |
| What is kept for a projector or a reactor | No: its stream is named by its events, unless a reactor found the value outside (see What a shred cannot reach) |
| A letter, or a message waiting in an outbox | No: it reads as erased, and its target then records an erased value |

**What becomes of each.** Events stay as they are. A snapshot that held such a value goes in the write that records the purge event, because the state may have
worked something out from the value; it is made again from the events. What angzarr keeps for a handler stays, with the values erased. In a purge build the
values that nobody can open go too: each coordinator deletes those in its own store when it records the purge event or hands it to its handler `[inferred]`.

**Room for large values.** Sensitive values are stored beside their event, not inside it, in the event store itself. Two things may come later without changing
this, and neither is built. Values could lie elsewhere, such as in files: each is then located by a URI whose scheme names the backend, as
`io.angzarr.transport.distributed.v1.PayloadReference` already does for a payload that travels apart from its message. And a value could be kept apart only
because it is large, unencrypted: that is a second mark on the same mechanism.

**Searching.** Encrypted values cannot be searched, before a shred or after. A projector may build a searchable read model from the opened values, and must take
a subject out of it when given the purge event. The opaque id, event types, times, sequences and every unmarked field stay, and stay searchable.

## Keys
One key for each subject, in the host's key store, kept apart from the event store and its backups: a copy of both would undo an erasure. A destroyed key is
unusable in every process as soon as the key store says so, so none may go on using a copy. The cost is that opening values asks the key store. If a key store
is restored from an older copy, its shreds since then are asked for again before the application starts.

## What a shred cannot reach
The author must keep these free of sensitive data, or erase them when given the purge event:
- unmarked fields, a root, and an application's own error texts, which end up in letters and logs;
- a projector's own storage, and what a projector published or a reactor sent outside. The value can no longer be read when the purge event comes, so
  a handler must be able to find its copy by the stream, or by an id that says nothing by itself;
- copies of a value that a reactor found outside and that no event of the stream it follows holds. angzarr's own copy, in the entry, reads as erased, but no
  purge event tells the reactor, and in a purge build the unreadable bytes stay until the entry is replaced or its stream wiped. A reactor that keeps copies
  outside first reports the value to that stream, in a message that is recorded there as an event; the purge event then comes to it like any other.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| Key first, then the event | The event first, and the key once every handler has erased its copies | One slow handler would keep the data readable. The cost: a handler cannot use the old value to find its copy. |
| Encrypt for a subject that the application chooses | For a person always; or one key for each stream, or each event | Not only personal data must be erasable. A subject is in many streams, and one stream may hold several. The cost: the application must keep ids apart, and choose well. |
| One subject for each value | Several, any of which erases it | One value then has one key and one answer to "is it erased?". The cost: a value that concerns two is erased with only one of them. |
| Between processes, the admin application asks every registered aggregate and lists each answer | The operator asks each one | A forgotten one would go unnoticed. The cost: one that never registered is not covered. |
| Record the purge event in every stream concerned | Record it in one place, and let each handler work out what it concerns | It then arrives in order, like any event. The cost: a write for each stream. |
| Only events name the streams that record the purge event | What is kept for a reactor names its stream too | It may lie in another process's store than the stream, which would then have to be told. The cost: a reactor reports what it found, or erases its outside copies unasked. |
| Finish by asking again | Finish in the background | No sweep and no unfinished work to store. The cost: a caller that gives up leaves copies, and only it knows. |
| An erased value is a value | A blank, or a failure | A blank passes for "never set"; a failure would stop every stream that holds the value. |
| Encrypt nothing new for a shredded subject | Give it a new key | A late message would bring it back. The cost: what comes back needs a new id. |
| Reject a late fact, and keep it as a letter without the subject's values | Record it at once with the values erased; have its stream wait | It concerns something that was meant to be gone, so an operator decides whether it is kept. The cost: until then the record lacks something that happened, and a replayed fact stands after later ones. |
| The purge event carries the subject's opaque id | It says only that something was shredded; or it lists the erased values | A stream may tell of several subjects, and a handler must know whose copies to erase. The cost: the id stays for ever, so it must say nothing by itself. |
| Sensitive values stay closed in the events and messages that an answer carries, and are read in a read model | Open them to the sender | Copies would end up where a shred cannot reach. The cost: a sender that needs the value names a projector. |
| A reactor asks for a shred by the ordinary call | A message that a handler declares, as for a wipe | One handler's bug could erase many subjects for good, and it would be one thing more to build. |
| Mark single fields, one level deep | Mark whole events, or values inside values | An event stays routable, and one shred never hides another subject's value. What is given up can be written with one marked field, or two side by side. |
| Keep the values in the event store, beside the events | In files, or a store of their own | They are saved in the event's own write. The cost: a large value makes the store large. |
| Locate a value kept elsewhere, once that is possible, by a URI, as `PayloadReference` does | An interface of its own for such values | One way of locating serves both. The cost: a value that moves needs a new URI. |
| Leave room for large unencrypted values, as a second mark | Include the mark now; include it together with files | Nobody uses it yet, and it needs no other mechanism. The cost: until then a large value stays in its event. |
| Drop the snapshot | Keep it, as is done for handlers | It can be made again; what a reactor remembers cannot. |
| No lookup by an encrypted value | A searchable fingerprint beside it | A fingerprint of an email identifies its owner, and would outlive the key. |

## Relies on
| Part | Heading, rule | What this part does with it |
|---|---|---|
| Aggregates | Repeats and conflicts, AGG-REPEAT-001 | Asking again records nothing twice |
| Aggregates | Forks, ended and wiped streams, AGG-OVER-001 | An ended stream takes the purge event, though no other message |
| Aggregates | From arrival to answer, AGG-DECIDE-002 | The business logic refuses no fact; here it is angzarr that rejects one |
| Aggregates | Failures, AGG-FAIL-001 | A late fact is the one failed message of a client that is kept |
| Aggregates | State, snapshots and old events, AGG-STATE-001, -002 | An erased value counts as read; a dropped snapshot changes no decision |
| Bus | A caller who waits, BUS-CALL-001, -002 | Each named handler's answer or error; "already handled" is a success |
| Bus | How it works, BUS-ORDER-003 | A rejected fact is an answered one, as for a stream that is over, so nothing waits |
| Bus | Stuck, BUS-STUCK-002 | A key store that is away is a transient |
| Handlers | Wipes, ends and shreds; The entry, HANDLER-SHRED-001, -READ-002 | Gives the purge event to each handler and flow; a lookup opens values |
| Store | One write; Moving to another; Wiping, STORE-KEEP-002, -MOVE-001, -WIPE-001, -002 | Values and index are saved, exported and wiped with their stream; what a shred deletes is overwritten too |
| Management | How a call arrives; Acting; Looking, MANAGE-ADMIN-001, -BACKFILL-001 | Asks every registered aggregate; shows who has not had the event, and gives it to them; replays and deletes the letter |
| Code generation | What an author declares | The mark on a field; "erased" as a value of its own |
| Host and transports | What a call says, HOST-CALL-001; reading events | Values reach business logic opened, over a link the host secures, and a reader of events unopened |
