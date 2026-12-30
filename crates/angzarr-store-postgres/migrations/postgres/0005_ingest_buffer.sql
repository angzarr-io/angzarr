-- The ingesters' buffer (angzarr-ports' Buffer). A line is what facts are sent in the order
-- of: a feed, or one target stream of a source that keeps its own place. It is keyed as a
-- stream is, `domain` being its ingester's name, and has no row in `events`.
--
-- `feeds`: every line that ever got a fact or a place. `next` is the number of its next
-- fact, and never goes back; `place` is where its feed stands, in the feed's own form, and
-- NULL where nothing was taken in with one. Of two copies that hand in at one place, the
-- later waits for the row here, and finds the place moved.
CREATE TABLE feeds (
    domain TEXT COLLATE "C" NOT NULL,
    edition TEXT COLLATE "C" NOT NULL,
    root BYTEA NOT NULL,
    next BIGINT NOT NULL CHECK (next >= 0),
    place BYTEA,
    PRIMARY KEY (domain, edition, root)
);

-- The facts that wait to be sent, each in the page that holds it. A row comes with its
-- line's `next` and place, in one transaction, and goes in the one that says it is sent, or
-- in which it becomes a dead letter. `recorded_at` is when it was taken in, in nanoseconds
-- since the epoch: how long the oldest waits is asked of this table alone.
CREATE TABLE buffered_facts (
    domain TEXT COLLATE "C" NOT NULL,
    edition TEXT COLLATE "C" NOT NULL,
    root BYTEA NOT NULL,
    sequence BIGINT NOT NULL,
    recorded_at BIGINT,
    page BYTEA NOT NULL,
    wire BIGINT NOT NULL,
    payload_format TEXT NOT NULL CHECK (payload_format = 'protobuf'),
    PRIMARY KEY (domain, edition, root, sequence)
);

-- What an ingester knows of the facts that came in: a fact's type, by full name, and its id,
-- and nothing of its content. Written with the fact, and there after it is sent. `seen_at`
-- is when it was taken in, in nanoseconds since the epoch by the host's clock: the oldest go,
-- by the index. Of two calls that hand in one fact, the later waits for the row here, and
-- finds it known.
CREATE TABLE seen_facts (
    domain TEXT COLLATE "C" NOT NULL,
    type TEXT COLLATE "C" NOT NULL,
    fact_id BYTEA NOT NULL,
    seen_at BIGINT NOT NULL,
    PRIMARY KEY (domain, type, fact_id)
);
CREATE INDEX seen_facts_by_age ON seen_facts (domain, seen_at);

CREATE TRIGGER buffered_facts_wire_newest AFTER INSERT ON buffered_facts
    FOR EACH ROW EXECUTE FUNCTION wire_newest();
