-- Who has yet to have which event (angzarr-ports' EventStore, "The outbox"): `hearer`
-- has not had the stream's event at `sequence` yet. An entry comes in the event's own
-- transaction, and goes in the one in which its hearer has the event or the event is
-- deleted. The key is by hearer first, which is how it is read, and keeps the entries
-- of two hearers apart: neither's write waits for the other's. An upgrade makes none:
-- what waited before it is found by a backfill. `recorded_at` is the event's own, NULL
-- where it has none: how long the oldest entry waits is asked of this table alone.
CREATE TABLE outbox (
    hearer TEXT COLLATE "C" NOT NULL,
    domain TEXT COLLATE "C" NOT NULL,
    edition TEXT COLLATE "C" NOT NULL,
    root BYTEA NOT NULL,
    sequence BIGINT NOT NULL,
    recorded_at BIGINT,
    PRIMARY KEY (hearer, domain, edition, root, sequence)
);
