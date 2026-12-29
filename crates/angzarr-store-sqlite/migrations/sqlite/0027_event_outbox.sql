-- Who has yet to have which event (angzarr-ports' EventStore, "The outbox"): `hearer`
-- has not had the stream's event at `sequence` yet. An entry comes in the event's own
-- transaction, and goes in the one in which its hearer has the event or the event is
-- deleted. The key is by hearer first, which is how it is read. An upgrade makes none:
-- what waited before it is found by a backfill. `recorded_at` is the event's own, NULL
-- where it has none: how long the oldest entry waits is asked of this table alone.
--
-- An entry is of an event that is there: whoever deletes an event takes its entries first.
-- They do not go by themselves, so that a later migration that makes `events` anew is
-- refused and does not empty this table unseen. The index is what a deleted event's
-- entries are looked for by.
CREATE TABLE outbox (
    hearer TEXT NOT NULL,
    domain TEXT NOT NULL,
    edition TEXT NOT NULL,
    root BLOB NOT NULL,
    sequence INTEGER NOT NULL,
    recorded_at INTEGER,
    PRIMARY KEY (hearer, domain, edition, root, sequence),
    FOREIGN KEY (domain, edition, root, sequence)
        REFERENCES events (domain, edition, root, sequence)
) WITHOUT ROWID;
CREATE INDEX outbox_by_event ON outbox (domain, edition, root, sequence);
