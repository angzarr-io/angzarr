---
parent: high-level-design
prefix: MANAGE
---
# Management

## Purpose
Management is what an operator sees of a running application and does to it. This part owns the asking and the answer: what can be
looked at, what can be asked for, and what the operator is told.

It does **not** own what an act does to a stream or a handler (Bus, Aggregates, Handlers, Sealing), who may ask (whoever
runs the application), or the grouping of alerts (monitoring). angzarr never acts for the operator: it does not replay, skip,
resume, delete or shred by itself. (Letters that the host lets go back on the bus by age are the bus's.) `[proposed]` marks what the owner has not decided.

What a process tells its supervisor is Host and transports'. The words stand in the [high-level design](../../high-level-design.md), and
in the designs of the bus (position, behind, letter, suspended), of the handlers (alias) and of sealing (subject,
shredded).

## More words
| Word | Meaning here |
|---|---|
| **Operator** | Whoever runs the system. |
| **Look** | A question that changes nothing. |
| **Act** | A call by which an operator changes something. |
| **Processed** | The flag of a letter that is dealt with: its handler's position has reached the event, or its message was taken. |
| **Alert** | An error in the host's log that carries, as fields, the handler, the stream, the event and the code of the cause. It quotes no other content, which could be sensitive. `[inferred]` |

## Looking
| Look | Answers |
|---|---|
| **Letters** | Every letter, by handler, or by the aggregate that rejected a client's fact: which event or message; the target, if there is one; how often it failed, and why the first and the latest time; whether it is processed; and what a skip would leave unsent. A message is shown whole, but its sensitive values are closed, and those of a shredded subject are shown as erased. The list comes in pages, and can be asked for one handler, or for those not processed. |
| **How a handler stands** | How many of its letters are not processed; what is suspended; whether it is disconnected. |
| **What is behind** | For one handler or all, on one stream or on all: which has events still to handle, and how many the stream holds past its position, with or without a letter. |
| **What a delete would take** | For one stream: the handlers behind on it, the unsent messages, and the letters, those that hold a message for another stream included. Each handler's component answers for its own records, and one that could not be asked is named. |
| **Is it shredded, is it deleted** | For subjects or streams, yes or no. Sealing has both. |
| **A stream's events** | The ordinary query, the same that any reader uses. Host and transports has it. |

The first two are read from the handlers' own records and stay cheap however long the history; how a handler stands can also be watched: the
present state first, then each change. *What is behind* compares every stream of an aggregate with the handler's positions, so it runs only when
asked, and never for a probe. Only it finds a stream that is behind without a letter, such as after a crash, of which a start warns.
Every component's coordinator follows the stream of shreds. There it is looked at, replayed, backfilled and made to skip like a handler.

## Acting
| Act | What the operator names | What the operator is told | The effect belongs to |
|---|---|---|---|
| **Replay** | a letter, or a handler or aggregate for all of its letters | handled; or failed again, and why | the bus |
| **Delete letters** | those selected; one call selects all that are processed | how many were deleted | this part |
| **Skip** | the handler, and the event that it has to handle next on a stream, or a message in its outbox | before it, that it is final and which messages will never be sent; then skipped; or that the handler has passed it already | the bus |
| **Backfill** | a handler, and one stream or all | how each stream ended, as it ends | the bus |
| **Suspend, resume** | a handler, and one stream or all of one aggregate | that nothing covered still runs; that it goes on | the bus |
| **Move an alias** | the alias and the projector | which projector it stands for now | Handlers |
| **End** | a stream; handlers to wait for, if any | the event recorded; what each named handler answered | Aggregates |
| **Delete a stream** | a stream; the sequence expected and handlers to wait for, if any | what the aggregate's coordinator answers | Aggregates |
| **Shred** | a subject | that its key is destroyed; or to try again | Sealing |

**Replay.** The letter's event goes back on the bus, and takes the ordinary way ("One mechanism"): the handler is given what it missed on that stream, in order, that
event first. A letter about a message has the message sent again, under the same id, as the letter holds it. An operator who waits is told the outcome. If the letter is
processed already, nothing runs, and he is told so. The letters of one handler are independent: one that fails again does not stop the others.
**Processed letters.** For a letter about an event, each look compares the event with the handler's position, whichever way that got there: a
replay, the stream's next event, or a skip. The letter of a message is flagged when its target took it. angzarr deletes no letter by itself; the deletion
of a stream takes its letters. Deleting a letter deletes only the letter: it skips nothing, and an event that is still to be handled leaves a new one if
it fails again `[proposed]`.
**Skip.** It is no way to clear a list, but to get past an event that can never be handled. **It is final**: no replay or backfill gives that handler
the event again. So the letter, and *what is behind*, say so before the operator acts, with the messages that would never be sent. What it takes is
the bus's. It names the event, since the handler may have passed it since the operator looked. Skipping a delete or a shred leaves the handler's own copy where it is, and the
operator is told that too `[proposed]`. If a component's coordinator skips a shred, its streams are not told and, in a delete build, the bytes stay, until the
subject is shredded again `[proposed]`.
**Backfill.** The same as a replay, for one stream or for each that is found behind. One that fails leaves its letter, and the others go on; one that is
suspended is left as it is. An operator who ends the call keeps what was done.
**Suspend.** The answer comes when nothing that is covered still runs. A stream can be covered twice, by itself and with its
aggregate; a resume ends only the suspension it names. Meanwhile a skip is possible, and a replay is not.
**End, delete, shred.** None can be undone; asking "are you sure" is the operator's tool's. An end or a delete stands whatever the named
handlers answer. The answer to a shred says nothing of streams and handlers: *What is behind* does.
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
| A letter stays until an operator deletes it, or its stream is deleted; processed ones are flagged | Delete it when it is handled; keep it with a history of its replays | An operator sees what failed, also after it was put right, and clears it in two acts. The cost: the list grows until someone does, and what was replayed when stands only in the host's log. |
| The flag of an event's letter is the handler's position, compared at each look | Save an outcome with each letter | It is true whichever way the handler got there. The cost: it does not tell a handled event from a skipped one. |
| One call can replay all letters of a handler or aggregate | One letter for each call | One bug can leave thousands. Each can fail again and stay. |
| A replay is a call that waits `[proposed]` | Note it and answer later | The operator learns the outcome at once, and nothing is left half done after a crash. |
| A replay is always in order, and a skip is final | Let an operator replay an event out of order, with a warning; or a simpler form of that | A handler passes no failed event, so only a skipped one could be replayed late. The cost: what a reactor or policy skipped cannot be done again through angzarr. |
| "Behind" is asked, never shown by itself | A standing count | Counting compares the whole store, at the moment it can least bear it. |
| Two looks: letters, and what is behind | One list of everything that is not handled | A letter is there without looking; what has none is found only by comparing the store. |
| Before a delete, a look shows what it would take `[proposed]` | Afterwards, follow what each event caused, through every store | It uses what is already kept. The cost: it does not list what others recorded because of the deleted events, and says so. |
| A component that has gone stays in the list `[proposed]` | Forget it | Its letters would vanish from sight just when it matters. |

## Relies on
| Part | Where | What this part does with it |
|---|---|---|
| Bus | "A failure", "A letter is dealt with", "Letters about a message", `BUS-STUCK-001` to `-004` | Shows its letters and flags; suspends and resumes |
| Bus | "One mechanism", "Messages sent directly", "The outbox" | Replays, backfills and skips; tells beforehand what a skip takes |
| Bus | "A caller who waits", `BUS-CALL-001`, `-002` | Names handlers in an end, and passes on what they answer |
| Bus | "Transports", `BUS-RUN-003`; "A start", `BUS-RUN-004` | Shows a lost connection; answers which streams a crash left behind |
| Aggregates | "Ended and deleted streams", `AGG-OVER-001`, `AGG-DELETE-001` | Passes on an operator's end or delete, and the answers |
| Handlers | "A new name, and the alias", `HANDLER-NAME-001` | Passes on the move; "behind" says whether the new projector is ready |
| Store | "Deleting a stream", `STORE-DELETE-001` | Shows beforehand what a delete would take, letters included |
| Sealing | `SEAL-VALUE-002` | Shows a letter's sensitive values closed |
| Sealing | "The shred", `SEAL-SHRED-001`, `-005`, `-006`; "Two looks", `SEAL-LOOK-001` | Passes on a shred and the two looks; shows and replays the letter of a rejected fact |
| Host and transports | "Reading events", `HOST-READ-001`, `-002` | Lets an operator read a stream's events; compares each stream's last sequence with a handler's position |
