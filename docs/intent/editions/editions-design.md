---
parent: high-level-design
prefix: EDITION
---
# Editions

## Purpose
An edition asks "what if?" of a running application (a [parallel model](../../prior-art.md#parallel-model)). Someone changes something, or invents it, and the application's
own business logic works out all that follows, without touching the real history. An airline tries another aircraft on
a flight and sees which crews, gates and passengers that would affect.

An edition is for changed or invented **data** through the **same** logic. Other logic is tried in another deployment.

**The feature is planned here and built later, for the embedded and the distributed form.** What is built now is only
what would be costly to add afterwards; it stands under *Built now*. The words stand in the [high-level
design](../../high-level-design.md). The rules will be in the feature files, as `@EDITION-...`. What `[proposed]`,
`[open]` and `[inferred]` mean stands there too.

## More words
| Word | Meaning here |
|---|---|
| **Edition** | A named what-if beside the real history, in the same event store. It holds only what it changed. |
| **Divergence point** | The last event of a stream that an edition shares with the real history. |
| **EditionCreated** | The event that begins an edition and says where its streams diverge. |
| **Stand-in** | A handler that angzarr calls for one edition in place of the real one, such as a mock of a reactor. |

## How it works
**Beginning.** Whoever starts an edition gives a time, a list of streams with their sequences, both, or neither, which
means now. angzarr works out one divergence point for each stream, without reading any events, and keeps them as pairs
of stream and sequence. EditionCreated carries them; a long list is kept apart, and the event refers to it.

**Seeing.** In an edition, a stream is the real events up to its divergence point, then the edition's own. All other
data is seen as it was at the divergence, not as it is now. What the real history records later changes nothing in the
edition, and nothing in the edition is seen outside it.

**Spreading.** A command that names an edition is decided there. What follows from it, over policies
and further aggregates, carries the edition's name and stays in it. A stream takes part as soon as something is
recorded for it there; its first event is then an EditionCreated that points to the one with the list. No author
writes anything for this.

**Time.** An edition has a time of its own. It starts at the time of divergence and runs on, and the business logic is
given that time with every message. Logic that reads the computer's clock itself is not helped.

**The outside.** A real reactor is never called for an edition. If a stand-in was named for it at the start, angzarr
calls that, by the same contract. If none was, nobody is called, and angzarr shows which reactor was not given which
events. The application can then send the answer into the edition itself, as the reactor would have. What an answer
means in the business is the application's to say.

**Read models.** What angzarr keeps for a projector, it keeps for each edition. A projector with its own storage gets
a stand-in with another storage, filled when somebody asks for it `[proposed]`.

**The end.** An edition can be deleted for good, in every build, since a trial is not a record of what happened.
angzarr offers no "accept": the application sends the commands it wants to the real history, where they are decided
anew.

**Deletes and shreds** of the real history hold in every edition too `[proposed]`.

## Built now
The name of an edition has its place in every address, and until the
feature exists it is always empty.

| What | Where |
|---|---|
| The name is part of the key of all that is kept for a stream | Store |
| The name stays on every message, and in a broker's subject | Bus; Platform and transports |
| A message, read, subscription or import that names an edition is refused as "unknown edition", and nothing is recorded | wherever an address comes in |
| The generated code of every handler refuses it as well | Code generation |
| Whoever names no edition gets the real history, and nothing else | everywhere |

Refusing matters most. A program that did not know the name would take a trial for the real thing, and a reactor would
act on it.

## Decisions
| Decision | Refused | Why, and the cost |
|---|---|---|
| In the same event store | A store for each edition | Only what changed is kept, and all else can be read up to its point. The cost: every part has to know the edition's name. |
| One divergence point for each stream | One moment across all streams | No store has an order across streams. The cost: work that was under way at the start may be missing from the edition. |
| A stand-in is chosen by angzarr | The reactor's author looks at the edition's name | The first author who forgets would act on the outside for a trial. |
| An edition is deleted in every build | Only in a delete build | It never was the record. The cost: any build can delete events, though only by an edition's name. |
| No "accept" | angzarr sends the chosen commands | Invented data is commands too, so a person must choose. The cost: each application writes that small piece. |
| Seams now, the feature later | All now; nothing now | A name added later would change every key and message. The cost: one empty piece in each of them until then. |

## Open
These wait until the feature is taken up `[open]`: whether failures in an edition raise alerts; whether real work goes
before an edition's; whether a list of points that does not fit together is only warned of.

## Relies on
- **Aggregates**: *A cover as text*, for `order/<uuid>@trial`.
- **Bus**: *How it works*; an edition's streams follow the same rules.
- **Handlers**: *What each kind is asked, and answers*, for the contract that a stand-in serves.
- **Store**: *What is kept*; *Deleting a stream*.
- **Sealing**: *The shred*.
