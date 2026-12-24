---
parent: high-level-design
prefix: SEAL
---
# Sealing

## Purpose
Events are never changed, yet a person's data must be erasable. So a personal value is stored only encrypted, under a key that belongs to one person. Destroying
that key erases the value everywhere at once, and no event is touched. This part covers encrypting and opening such values, what a destroyed key means to
whoever reads them, and how a person is shredded.

It does **not** keep keys (the host does), erase copies that a handler made in the clear (its author does), remove whole streams (Management wipes), overwrite
freed disk space (Store), or decide who may shred (the host). The words stand in the [high-level design](../../high-level-design.md). The rules are in the
feature files, as `@SEAL-...`.

## More words
| Word | Meaning here |
|---|---|
| **Personal value** | A field that its message definition marks as personal. |
| **Person** | Whoever a personal value is about. The application names them by an id of its own that says nothing by itself: never a name or an email. |
| **Key store** | Where the keys are. The host supplies it. |
| **To shred** | To destroy one person's key, and record it in every stream that held their values. |
| **Erased** | What a value reads as after its person was shredded. It differs from "never set". |
| **Purge event** | The sensitive-data purge event: angzarr's own event, which says that values in this stream were shredded. |

## A value's life
```mermaid
flowchart LR
  logic[Business logic] -->|"value, and whose it is"| co[Coordinator]
  co <-->|"that person's key"| keys[(Key store)]
  co -->|encrypted| store[(Event store)]
  store -->|encrypted| bus((Bus))
  bus --> other[Another coordinator]
  other <--> keys
  other -->|"value, or erased"| handler[Its business logic]
```

**Marking.** The author marks the field, and the business logic says with each value whose it is. A marked list is one value about one person; data of several
people goes into a repeated message, with the mark inside it. A value without a person is the logic's bug, and nothing is recorded: it could never be erased. A
field marked only later protects only later events; what is already stored in the clear can only be wiped.

**Encrypting and opening** is the coordinator's work, for every component. Business logic never holds a key. A value is encrypted before it is stored or put on
the bus, in an event, a snapshot, an entry, a letter or a waiting message alike. It is opened for business logic, for an upcaster, and for a reader of a read
model that angzarr keeps, at each read. Whoever is shown events, or answered with events or with messages that a handler decided to send, sees that a value is
there, not what it is. Between the business logic and its coordinator values travel in the clear, so the host secures that link.

**Reading an erased value** is ordinary. The logic is told "erased", decides, and may pass it on; it stays erased wherever it arrives. An erased value never
stops a stream. Every other value that cannot be opened does, as any failure: a key store that is away, or that the host did not supply, is a transient; a key
that was lost without a shred, or a damaged value, is a bug. So the key store must remember which keys it destroyed, or damage would pass for an erasure.

## Shredding a person
**One request, one command for each stream.** Whoever asks names the person. The key goes first, so whatever happens next, nothing can be read again. Then the
aggregate finds its streams in the index and has each record the purge event, which names the person by the application's id. The business logic is not asked,
for nothing is left to refuse. An ended stream records it too, and so does a process manager's flow that recorded such a value. An aggregate shreds in its own
streams; the request is passed to every aggregate known, in one process by the application and between processes by the admin application, and the answer names
those asked. The later ones find the key already gone.

**What the call waits for.** The caller may name handlers of any kind, as in any waiting call. A name that nobody knows is refused before anything is done. For
each stream, the answer holds what each named handler that follows it answered to the purge event, or its error. A handler that is behind is first given what it
missed, in which the values already read as erased. One that is stuck, suspended or slow holds up no other, and not the caller beyond the time it gives. An
aggregate that could not be reached is named too. An answer shows that a handler handled the event, not that angzarr looked into its storage. Handlers not named
are given the event as usual, and the answer does not speak for them; Management shows who has not had it.

**Asked again, a shred goes on.** Nothing works on it in the background, and nothing remembers it but the destroyed key and the purge events. The command to
each stream has the same id every time `[inferred]`, so nothing is recorded twice. A named handler that had not handled it does so now; one that had is "already
handled", which is what the caller hoped for.

**Afterwards** nothing new can be encrypted for that person. A command that needs it is refused. A handler whose answer needs it, but for a fact it sends, has a
bug, and its stream waits. An old event that its upcaster turns into one with a personal value reads as erased. A person who returns is given a new id by the
application.

**A late fact** that needs it, such as a payment reported after the shred, is rejected by angzarr, not by the business logic, by the coordinator that finds the
key gone. Its sender is told, and told that sending it again does not help. That coordinator keeps the fact as a letter without the person's values, and alerts.
A client's fact is kept too, though a client's failed messages otherwise are not: this one did happen, and its sender cannot mend it. The same fact sent again
is the same letter. If a handler sent it, the letter is with that handler; the rejection is final, so the event counts as handled and nothing waits
`[inferred]`. An operator who replays the letter has the fact recorded with the values erased; one who deletes it lets it go.

## The index
Each event store keeps, for each person's key, where values encrypted with it are, written in the same write as the value. A shred reads that person's part of
it and never searches the store. An event's entry in it goes only when its stream is wiped, not when a shred deletes the value, so asking again finds the same
streams. An export takes values and index along, and never a key.

| Place | Names a stream that records the purge event? |
|---|---|
| An event, in any stream, a flow's own included | Yes |
| A fork that reads such an event from its parent | Yes, the fork records its own `[inferred]`: its handlers made copies too |
| A snapshot, or what is kept for a projector or a reactor | No: its stream is already named by its events |
| A letter, or a message waiting in an outbox | No: it reads as erased, and its target then records an erased value |

**What becomes of each.** Events stay as they are. A snapshot that held such a value goes in the write that records the purge event, because the state may have
worked something out from the value; it is made again from the events. What angzarr keeps for a handler stays, with the values erased. In a purge build the
values that nobody can open go too: each coordinator deletes those in its own store when it records the purge event or hands it to its handler `[inferred]`.
Personal values are therefore stored beside their event, not inside it.

**Searching.** Encrypted values cannot be searched, before a shred or after. A projector may build a searchable read model from the opened values, and must take
a person out of it when given the purge event. Event types, times, sequences and every unmarked field stay as they were, and stay searchable.

## Keys
One key for each person, in the host's key store, kept apart from the event store and its backups: a copy of both would undo an erasure. A destroyed key is
unusable in every process as soon as the key store says so, so none may go on using a copy. The cost is that opening values asks the key store. If a key store
is restored from an older copy, its shreds since then are asked for again before the application starts.

## What a shred cannot reach
The author must keep these free of personal data, or erase them when given the purge event:
- unmarked fields, a root, and an application's own error texts, which end up in letters and logs;
- a projector's own storage, and what a projector published or a reactor sent outside. The value can no longer be read when the purge event comes, so
  a handler must be able to find its copy by the stream, or by an id that says nothing by itself.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| Key first, then the event | The event first, and the key once every handler has erased its copies | One slow handler would keep the data readable. The cost: a handler cannot use the old value to find its copy. |
| A key for each person | One for each stream, or one for each event | A person is in many streams, and one stream may hold several people. |
| Record the purge event in every stream concerned | Record it in one place, and let each handler work out what it concerns | It then arrives in order, like any event. The cost: a write for each stream. |
| Finish by asking again | Finish in the background | No sweep and no unfinished work to store. The cost: a caller that gives up leaves copies, and only it knows. |
| An erased value is a value | A blank, or a failure | A blank passes for "never set"; a failure would stop every stream the person was in. |
| Encrypt nothing new for a shredded person | Give them a new key | A late message would bring them back. The cost: a person who returns needs a new id. |
| Reject a late fact, and keep it as a letter without the person's values | Record it at once with the values erased; have its stream wait | Something came about a person who asked to be forgotten, so an operator decides whether it is kept. The cost: until then the record lacks something that happened, and a replayed fact stands after later ones. |
| Name the person in the purge event | Say only that something was shredded | A stream may tell of several people. The cost: the id stays for ever, so it must say nothing by itself. |
| Drop the snapshot | Keep it, as is done for handlers | It can be made again; what a reactor remembers cannot. |
| No lookup by an encrypted value | A searchable fingerprint beside it | A fingerprint of an email identifies its owner, and would outlive the key. |

## Relies on
| Part | Heading, rule | What this part does with it |
|---|---|---|
| Aggregates | Repeats and conflicts, AGG-REPEAT-001 | Asking again records nothing twice |
| Aggregates | Forks, ended streams and wiped roots, AGG-OVER-001 | An ended stream takes the purge event, though no other message |
| Aggregates | From arrival to answer, AGG-DECIDE-002 | The business logic refuses no fact; here it is angzarr that rejects one |
| Aggregates | Failures, AGG-FAIL-001 | A late fact is the one failed message of a client that is kept |
| Aggregates | State, snapshots and old events, AGG-STATE-001, -002 | An erased value counts as read; a dropped snapshot changes no decision |
| Bus | A caller who waits, BUS-CALL-001, -002 | Each named handler's answer or error; "already handled" is a success |
| Bus | How it works, BUS-ORDER-003 | A rejected fact is an answered one, as for a stream that is over, so nothing waits |
| Bus | Stuck, BUS-STUCK-002 | A key store that is away is a transient |
| Handlers | Wipes, ends and shreds; The entry, HANDLER-SHRED-001, -READ-002 | Gives the purge event to each handler and flow; a lookup opens values |
| Store | One write; Moving to another; Wiping, STORE-KEEP-002, -MOVE-001, -WIPE-001, -002 | Values and index are saved, exported and wiped with their stream; what a shred deletes is overwritten too |
| Management | Acting; Looking, MANAGE-BACKFILL-001 | Passes the request to every aggregate; shows who has not had the event, and gives it to them; replays and deletes the letter |
| Code generation | What an author declares | The mark on a field; "erased" as a value of its own |
| Host and transports | What a call says, HOST-CALL-001; reading events | Values reach business logic opened, over a link the host secures, and a reader of events unopened |
