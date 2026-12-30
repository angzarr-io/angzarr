-- The ingesters' buffer (angzarr-ports' Buffer). A line is what facts are sent in the order
-- of: a feed, or one target stream of a source that keeps its own place. It is keyed as a
-- stream is, `domain` being its ingester's name, and has no row in `events`.
--
-- `feeds`: every line that ever got a fact or a place. `next` is the number of its next
-- fact, and never goes back; `place` is where its feed stands, in the feed's own form, and
-- NULL where nothing was taken in with one.
CREATE TABLE feeds (
    domain TEXT NOT NULL,
    edition TEXT NOT NULL,
    root BLOB NOT NULL,
    next INTEGER NOT NULL CHECK (next >= 0),
    place BLOB,
    PRIMARY KEY (domain, edition, root)
) WITHOUT ROWID;

-- The facts that wait to be sent, each in the page that holds it. A row comes with its
-- line's `next` and place, in one transaction, and goes in the one that says it is sent, or
-- in which it becomes a dead letter. `recorded_at` is when it was taken in, in nanoseconds
-- since the epoch: how long the oldest waits is asked of this table alone.
CREATE TABLE buffered_facts (
    domain TEXT NOT NULL,
    edition TEXT NOT NULL,
    root BLOB NOT NULL,
    sequence INTEGER NOT NULL,
    recorded_at INTEGER,
    page BLOB NOT NULL,
    wire INTEGER NOT NULL,
    PRIMARY KEY (domain, edition, root, sequence)
);

-- What an ingester knows of the facts that came in: a fact's type, by full name, and its id,
-- and nothing of its content. Written with the fact, and there after it is sent. `seen_at`
-- is when it was taken in, in nanoseconds since the epoch by the host's clock: the oldest go,
-- by the index.
CREATE TABLE seen_facts (
    domain TEXT NOT NULL,
    type TEXT NOT NULL,
    fact_id BLOB NOT NULL,
    seen_at INTEGER NOT NULL,
    PRIMARY KEY (domain, type, fact_id)
) WITHOUT ROWID;
CREATE INDEX seen_facts_by_age ON seen_facts (domain, seen_at);

CREATE TRIGGER buffered_facts_wire_newest AFTER INSERT ON buffered_facts
BEGIN
    UPDATE wire_stamp SET newest = max(newest, NEW.wire);
END;
