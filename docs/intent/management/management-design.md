---
parent: high-level-design
prefix: MANAGE
---
# Management

## Purpose
Management is what an operator sees of a running application and does to it. This part owns the asking and the answer: what can be
looked at, what can be asked for, and what the operator is told.

It does **not** own what an act does to a stream or a handler (Bus, Aggregates, Handlers, Store, Sealing), who may ask (whoever
runs the application), or the grouping of alerts (monitoring). angzarr never acts for the operator: it does not replay, skip,
resume or wipe by itself. `[proposed]` marks what the owner has not decided.

What a process tells its supervisor is Host and transports'. The words stand in the [high-level design](../../high-level-design.md), and
in the designs of the bus (place, mark, letter, suspended) and of the handlers (entry, alias).

## More words
| Word | Meaning here |
|---|---|
| **Operator** | Whoever runs the system. |
| **Subject** | What a sensitive value is encrypted for, and shredded by: a person, a company, a contract. |
| **Look** | A question that changes nothing. |
| **Act** | A call by which an operator changes something. |
| **Waiting** | Said of a stream or a message that a handler is stuck on. It has a cause, and is either tried again or needs an operator. |
| **Behind** | Said of a handler on a stream that holds events it has not finished, whatever the reason. |
| **Alert** | An error in the host's log that carries, as fields, the handler, the stream, the event and the code of the cause. It quotes no other content, which could be sensitive. `[inferred]` |

## Looking
| Look | Answers |
|---|---|
| **What waits** | For each handler: how many streams and messages wait and how many letters there are, a few of them, and the whole list by pages. A letter is listed even if nothing waits behind it, and an aggregate's letters too. Each says since which event, the cause, the target it waits for if there is one, whether it needs an operator, its letter if it has one, and what a skip would leave unsent. Beside them: what is suspended, and whether the handler is disconnected. |
| **A letter** | What failed, whole but for the sensitive values of a shredded subject; for which handler or aggregate; and why, as it was at the first failure. Its sensitive values are shown as present, but closed. |
| **What is behind** | For one handler or all, on one stream or on all: which has events still to handle, and how many the stream holds past its place. A wipe, an end or a shred that it was not given counts. |
| **What a wipe would take** | For one root, or one fork: the forks made from it, the handlers stuck or behind on it, the unsent messages, and the letters, those that hold a message for another stream included. Each handler's component answers for its own records, and one that could not be asked is named. |
| **The editions** | Each edition, the name that forks share, with the streams forked in it and the point where each fork began. |
| **A stream's events** | The ordinary query, the same that any reader uses. Host and transports has it. |

*What waits* can also be watched: the present state first, then each change. It is read from the handlers' own records and stays
cheap however long the history. *What is behind* compares every stream of an aggregate with the handler's places, so it runs
only when asked, and never for a probe. The two differ: an event that was never tried has no cause and no alert, and only the
second look finds it.

## Acting
| Act | What the operator names | What the operator is told | The effect belongs to |
|---|---|---|---|
| **Replay** | a letter, or a handler or aggregate for all of its letters | handled; or failed again, and why | the bus |
| **Skip** | the handler and the event, or the letter | before it, that it is final and which messages will never be sent; then skipped; or that the handler is no longer stuck there | the bus |
| **Backfill** | a handler, and one stream or all | how each stream ended, as it ends | the bus |
| **Suspend, resume** | a handler, and one stream or all of one aggregate | that nothing covered still runs; that it goes on | the bus |
| **Move an alias** | the alias and the projector | which projector it stands for now | Handlers |
| **Fork** | a stream, and the point where it begins | the event recorded | Aggregates |
| **End** | a stream or a whole edition; handlers to wait for, if any | the event recorded; what each named handler answered | Aggregates |
| **Wipe** | a root, or one fork of it; handlers to wait for, if any | that it is wiped, with the forks made from it; what each named handler answered | Store |
| **Shred** | a subject; handlers to wait for, if any | each aggregate that was asked, and the streams that recorded it; what each named handler answered | Sealing |

**Replay.** What failed is tried again as the letter holds it, by the one handler or aggregate whose letter it is. A message goes out again under the
same id. The call waits for the outcome. All of a handler's letters are tried in order for each stream, and one that fails does not stop
the others. Handled, the letter is gone and what waited goes on. Failed, there is an alert, and the
letter stays as it was. Place and letter are saved in one write, so a crash leaves the letter either waiting or gone. What
cannot be decoded can only be skipped, or wait for a release that can read it. Whoever wants something else sent, sends a new command.
A fact that needs a value of a shredded subject is rejected by angzarr, and its sender is told. Its letter is with the handler that sent it, or with the aggregate if a client did, and holds the fact without that
value; replayed, it is recorded with the value erased.
**Skip.** It names the event, because the handler may have moved on since the operator looked, and must not skip the next one. A
skip by deleting its letter is the same act; a letter that stops nothing is only deleted. The event stays in its stream. **It is final**: no replay or backfill gives that handler the event again.
Whether it takes the whole event or one message is the bus's ("A skip"). So whatever shows a stuck event or its letter says that a skip is final,
and names the messages that would then never be sent.
**Backfill.** Each stream is given in order from the handler's place, as an arriving event would bring it. One that gets stuck
stops there, one that is suspended or already waits for an operator is left as it is, and the others go on. An operator who ends the
call keeps what was done.
**Suspend.** The answer comes when nothing that is covered still runs. A stream can be covered twice, by itself and with its
aggregate; a resume ends only the suspension it names. Meanwhile a skip is possible, and a replay is not.
**Wipe, end, shred.** The operator may name handlers of any kind. A name that is no handler is refused before anything is done. Then the
act is done; it waits for none of them, and stands whatever they answer. What the call returns of each, and for how long it waits, is as
in every call that waits. Asked again, the act is not repeated, but a named handler that had not heard is given the event now. A look
names every handler that has not heard, named or not, and a backfill gives it the event. A wipe takes the letters of messages to other
streams as it takes the unsent ones; the look before it shows both. Asking "are you sure" is the operator's tool's.
**Asked again.** An act that is already done is not done twice. An operator who names something unknown, or asks for something that
does not apply, is told so, and nothing changes. Each act leaves one log line, whether it was done or not. `[inferred]`

## How a call arrives
**Embedded**, the host makes the calls in its own process. An operator reaches them through whatever the host offers.
**Distributed**, one small **admin application** stands before all components. A call names its component; the admin application
passes it on unchanged and passes back the component's own answer. It keeps no store and runs no component. Each component makes
itself known to it at its start, and again every few seconds: one that has not done so for the time the host sets is shown as gone, and is
asked nothing. An admin application that restarts has those that run back within one round, and no longer knows the others. A shred names
a subject, not a component: it goes to every aggregate that has registered, and the answer names each, also one that was not reached.
Asked again, it finishes. What a component can be asked is learned from the component, by standard gRPC
reflection, never from a list kept by hand.
angzarr does not check who asks. Whoever runs the application puts that check in front, and must: these calls can erase data.
Business logic that wants a subject shredded makes the same call, from a reactor; angzarr has no message for it.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| A letter goes when it is handled, and the log says so | Keep it with a history of its replays | One state fewer everywhere: a letter is there, or it is not. The cost: the history stands only in the host's log. |
| One call can replay all letters of a handler or aggregate | One letter for each call | One bug can leave thousands. Each can fail again and stay. |
| Every letter is in the list | Only those that something waits behind | For the others a single alert would be all there is. |
| A replay is a call that waits `[proposed]` | Note it and answer later | The operator learns the outcome at once, and nothing is left half done after a crash. |
| A replay is always in order, and a skip is final | Let an operator replay an event out of order, with a warning; or a simpler form of that | A stuck stream lets nothing past, so only a skipped event could be replayed late. The cost: what a reactor or policy skipped cannot be done again through angzarr. |
| "Behind" is asked, never shown by itself | A standing count | Counting compares the whole store, at the moment it can least bear it. |
| One list of what waits | Letters in one, stuck streams in another | It is one question. The cause says whose fault it is. |
| After a wipe, the named handlers answer, and a look shows who is behind `[proposed]` | Follow what each event caused, through every store | It uses what is already kept. The cost: it does not list what others recorded because of the wiped events, and the answer says so. |
| One fork can be wiped alone, with those made from it | Only a whole root | A finished "what if" can be cleared away while the real history stays. The cost: a call must say which of the two it means. |
| A shred goes to every registered aggregate | The operator asks each one | One that is forgotten would keep the data unnoticed. The cost: one that never registered is not covered. |
| A fact about a shredded subject waits as a letter, without the values | Record it at once with the values erased | An operator sees that such a fact came, and decides. The cost: until then what happened is not in the stream. |
| A wipe takes the letters that hold messages for other streams | Keep them, so that they can still be sent | Copies of what was wiped would stay behind. The cost: such a message is never sent; the look beforehand shows it. |
| A component that has gone stays in the list `[proposed]` | Forget it | What waits in it would vanish from sight just when it matters. |

## Relies on
| Part | Where | What this part does with it |
|---|---|---|
| Bus | "How it works", "The outbox", `BUS-STUCK-001` to `-004` | Shows its marks and letters; asks it to replay, skip, suspend and resume, and answers with the outcome |
| Bus | "A skip" | Tells the operator beforehand what a skip would take |
| Bus | "A caller who waits", `BUS-CALL-001`, `-002` | Names handlers in a wipe, an end or a shred, and passes on what they answer |
| Bus | "Transports", `BUS-FEED-001`, `BUS-RUN-001`, `BUS-RUN-003` | Asks it to backfill; shows a lost connection |
| Aggregates | "Forks, ended and wiped streams", `AGG-FORK-001`, `AGG-OVER-001` | Passes on an operator's fork and end; lists editions and their forks |
| Handlers | "A new name, and the alias", `HANDLER-NAME-001` | Passes on the move; "behind" says whether the new projector is ready |
| Handlers | "Wipes, ends and shreds", `HANDLER-WIPE-001`, `HANDLER-SHRED-001` | Counts a handler not yet given the event as behind |
| Store | "Wiping", `STORE-WIPE-001`, `-003` | Asks for the wipe, and passes on "not enabled" |
| Sealing | "Shredding a subject", `SEAL-SHRED-003`, `-004` | Passes on the call, and the streams it names |
| Sealing | `SEAL-VALUE-002` | Shows a letter's sensitive values closed |
| Sealing | `SEAL-SHRED-005` | Shows and replays the letter of a rejected fact |
| Host and transports | "Reading events", `HOST-READ-001`, `-002` | Lets an operator read a stream's events; compares each stream's last sequence with a handler's place |
