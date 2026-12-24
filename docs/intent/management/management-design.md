---
parent: high-level-design
prefix: MANAGE
---
# Management

## Purpose
Management is what an operator sees of a running application and does to it. This part owns the asking and the answer: what can be
looked at, what can be asked for, and what the operator is told.

It does **not** own what an act does to a stream or a handler (Bus, Aggregates, Handlers, the purge), who may ask (whoever
runs the application), or the grouping of alerts (monitoring). angzarr never acts for the operator: it does not replay, skip,
resume or wipe by itself. `[proposed]` marks what the owner has not decided.

What a process tells its supervisor is Host and transports'. The words stand in the [high-level design](../../high-level-design.md), and
in the designs of the bus (place, mark, letter, suspended), of the handlers (entry,
alias), of sealing (subject) and of the purge (purge, register).

## More words
| Word | Meaning here |
|---|---|
| **Operator** | Whoever runs the system. |
| **Look** | A question that changes nothing. |
| **Act** | A call by which an operator changes something. |
| **Waiting** | Said of a stream or a message that a handler is stuck on. It has a cause, and is either tried again or needs an operator. |
| **Behind** | Said of a handler on a stream that holds events it has not finished, whatever the reason. |
| **Processed** | The flag of a letter whose event lies at or before its handler's place in that stream. The handler will not be given the event again. |
| **Alert** | An error in the host's log that carries, as fields, the handler, the stream, the event and the code of the cause. It quotes no other content, which could be sensitive. `[inferred]` |

## Looking
| Look | Answers |
|---|---|
| **What waits** | For each handler: how many streams and messages wait and how many letters there are, a few of them, and the whole list by pages. A letter is listed even if nothing waits behind it, and an aggregate's letters too. Each says since which event, the cause, the target it waits for if there is one, whether it needs an operator, its letter if it has one, and what a skip would leave unsent. Beside them: what is suspended, and whether the handler is disconnected. |
| **A letter** | What failed, whole but for the sensitive values of a shredded subject; for which handler or aggregate; and why, as it was at the first failure. Its sensitive values are shown as present, but closed. And whether it is processed. |
| **What is behind** | For one handler or all, on one stream or on all: which has events still to handle, and how many the stream holds past its place. |
| **What a wipe would take** | For one root: the handlers stuck or behind on it, the unsent messages, and the letters, those that hold a message for another stream included. Each handler's component answers for its own records, and one that could not be asked is named. |
| **A stream's events** | The ordinary query, the same that any reader uses. Host and transports has it. |

*What waits* can also be watched: the present state first, then each change. It is read from the handlers' own records and stays
cheap however long the history. *What is behind* compares every stream of an aggregate with the handler's places, so it runs
only when asked, and never for a probe. The two differ: an event that was never tried has no cause and no alert, and only the
second look finds it.

## Acting
| Act | What the operator names | What the operator is told | The effect belongs to |
|---|---|---|---|
| **Replay** | a letter, or a handler or aggregate for all of its letters | handled; or failed again, and why | the bus |
| **Delete letters** | those selected; one call selects all that are processed | how many were deleted | this part |
| **Skip** | the handler and the event | before it, that it is final and which messages will never be sent; then skipped; or that the handler is no longer stuck there | the bus |
| **Backfill** | a handler, and one stream or all | how each stream ended, as it ends | the bus |
| **Suspend, resume** | a handler, and one stream or all of one aggregate | that nothing covered still runs; that it goes on | the bus |
| **Move an alias** | the alias and the projector | which projector it stands for now | Handlers |
| **End** | a stream; handlers to wait for, if any | the event recorded; what each named handler answered | Aggregates |
| **Purge** | a root to wipe, or a subject to shred | complete; or not yet, with who is missing and why | the purge |
| **Retire** | a handler or an aggregate that is gone for good | that purges no longer wait for it | the purge |

**Replay.** What failed is tried again as the letter holds it, by the one handler or aggregate whose letter it is. A message goes out again under the
same id. The call waits for the outcome. All of a handler's letters are tried in order for each stream, and one that fails does not stop
the others. Handled, the
handler's place passes the event, so the letter is processed. Failed, there is an alert, and the letter stays as it was. Replaying a processed
letter runs nothing, and the operator is told so. What
cannot be decoded can only be skipped, or wait for a release that can read it. Whoever wants something else sent, sends a new command.
A fact that needs a value of a shredded subject is rejected by angzarr, and its sender is told. Its letter is with the handler that sent it, or with the aggregate if a client did, and holds the fact without that
value; replayed, it is recorded with the value erased.
**Processed letters.** Each look compares a letter's event with the handler's place, so the flag is never saved and never stale. However the place
got there, by a replay, by ordinary delivery or by a skip, the letter is of no more use to the handler. angzarr deletes none by itself. A wipe
takes the stream's letters, so none is left to flag. The letter of a **command, a fact or a refusal** that failed apart from its event has no place to be
compared with: it is never flagged, and the operator deletes it by hand once a replay has told him the outcome `[proposed]`. Replaying it twice does
no harm, as the message keeps its id. Deleting a letter deletes only the letter: it skips nothing, and an event that is still to be handled leaves a new one if it
fails again `[proposed]`.
**Skip.** It names the event, because the handler may have moved on since the operator looked, and must not skip the next one. The event stays in its stream. **It is final**: no replay or backfill gives that handler the event again.
Whether it takes the whole event or one message is the bus's ("A skip"). So whatever shows a stuck event or its letter says that a skip is final,
and names the messages that would then never be sent. Skipping a wipe or a shred counts as confirming it, and the operator is told that too `[proposed]`.
**Backfill.** Each stream is given in order from the handler's place, as an arriving event would bring it. One that gets stuck
stops there, one that is suspended or already waits for an operator is left as it is, and the others go on. An operator who ends the
call keeps what was done.
**Suspend.** The answer comes when nothing that is covered still runs. A stream can be covered twice, by itself and with its
aggregate; a resume ends only the suspension it names. Meanwhile a skip is possible, and a replay is not.
**End.** The call may name handlers to wait for, like any call that waits. The end stands whatever they answer. A handler that was away is
behind on that stream like on any other, and a backfill gives it the event.
**Purge.** Whom it asks, and how it goes on until all have confirmed, is the purge's. One that is not complete is among *what waits*, with who is
missing. Asking "are you sure" is the operator's tool's.
**Asked again.** An act that is already done is not done twice. An operator who names something unknown, or asks for something that
does not apply, is told so, and nothing changes. Each act leaves one log line, whether it was done or not. `[inferred]`

## How a call arrives
**Embedded**, the host makes the calls in its own process. An operator reaches them through whatever the host offers.
**Distributed**, one small **admin application** stands before all components. A call names its component; the admin application
passes it on unchanged and passes back the component's own answer. It keeps no store and runs no component. Each component makes
itself known to it at its start, and again every few seconds: one that has not done so for the time the host sets is shown as gone, and is
asked nothing. An admin application that restarts has those that run back within one round, and no longer knows the others. What a component can be asked is learned from the component, by standard gRPC
reflection, never from a list kept by hand.
angzarr does not check who asks. Whoever runs the application puts that check in front, and must: these calls can erase data.

## Decisions
| Decision | Refused | Why |
|---|---|---|
| A letter stays until an operator deletes it, or a wipe does; processed ones are flagged | Delete it when it is handled; keep it with a history of its replays | An operator sees what failed, also after it was put right, and clears it in two steps. The cost: the list grows until someone does, and what was replayed when stands only in the host's log. |
| The flag is the handler's place, compared at each look | Save an outcome with each letter | Nothing more is kept. The cost: it does not tell a handled event from a skipped one, and letters of messages have no flag. |
| One call can replay all letters of a handler or aggregate | One letter for each call | One bug can leave thousands. Each can fail again and stay. |
| Every letter is in the list | Only those that something waits behind | For the others a single alert would be all there is. |
| A replay is a call that waits `[proposed]` | Note it and answer later | The operator learns the outcome at once, and nothing is left half done after a crash. |
| A replay is always in order, and a skip is final | Let an operator replay an event out of order, with a warning; or a simpler form of that | A stuck stream lets nothing past, so only a skipped event could be replayed late. The cost: what a reactor or policy skipped cannot be done again through angzarr. |
| "Behind" is asked, never shown by itself | A standing count | Counting compares the whole store, at the moment it can least bear it. |
| One list of what waits | Letters in one, stuck streams in another | It is one question. The cause says whose fault it is. |
| Before a wipe, a look shows what it would take `[proposed]` | Afterwards, follow what each event caused, through every store | It uses what is already kept. The cost: it does not list what others recorded because of the wiped events, and says so. |
| A component that has gone stays in the list `[proposed]` | Forget it | What waits in it would vanish from sight just when it matters. |

## Relies on
| Part | Where | What this part does with it |
|---|---|---|
| Bus | "How it works", "The outbox", `BUS-STUCK-001` to `-004` | Shows its marks and letters; asks it to replay, skip, suspend and resume, and answers with the outcome |
| Bus | "A skip" | Tells the operator beforehand what a skip would take |
| Bus | "A caller who waits", `BUS-CALL-001`, `-002` | Names handlers in an end, and passes on what they answer |
| Bus | "Transports", `BUS-FEED-001`, `BUS-RUN-001`, `BUS-RUN-003` | Asks it to backfill; shows a lost connection |
| Aggregates | the paragraphs on ending a stream, `AGG-OVER-001` | Passes on an operator's end |
| Handlers | "A new name, and the alias", `HANDLER-NAME-001` | Passes on the move; "behind" says whether the new projector is ready |
| Store | "Wiping", `STORE-WIPE-001` | Shows beforehand what a wipe would take, letters included |
| The purge | "Asking", "Whom it asks", "What the asker learns", `PURGE-ASK-001`, `-WHO-001`, `-ANSWER-001` | Passes on a request and a retirement, and the answers; shows an open purge among what waits |
| Sealing | `SEAL-VALUE-002` | Shows a letter's sensitive values closed |
| Sealing | `SEAL-SHRED-005` | Shows and replays the letter of a rejected fact |
| Host and transports | "Reading events", `HOST-READ-001`, `-002` | Lets an operator read a stream's events; compares each stream's last sequence with a handler's place |
