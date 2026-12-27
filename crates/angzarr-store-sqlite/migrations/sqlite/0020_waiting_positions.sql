-- What a handler waits on, beside its position on the stream (angzarr-ports'
-- Position and Waiting), so that a start finds every stream whose handler is
-- not moving, whatever fed it and whatever the cause. NULL: it waits on
-- nothing it is known to; '': work is owed there and nothing of its own is
-- wrong; anything else: the stable code of the failure that stopped it, and
-- never a message or an argument, which could quote an event: a purge keeps
-- the positions. A row whose `next` is 0 and `waiting` is not NULL is a
-- handler stopped at the stream's first event.
ALTER TABLE positions ADD COLUMN waiting TEXT;

-- The aggregate whose failure `waiting` is, where the handler waits for that
-- target; NULL for a failure of its own and for one nobody named, and only
-- ever beside a failure.
ALTER TABLE positions ADD COLUMN target TEXT
CHECK (target IS NULL OR (target <> '' AND ifnull(waiting, '') <> ''));

-- What a start reads: one handler's streams that wait, in stream order,
-- whatever the number of streams it has handled.
CREATE INDEX positions_waiting ON positions (handler, domain, edition, root)
WHERE waiting IS NOT NULL;

-- Each stream parked already, marked once however many letters park it; one
-- whose handler has no position there is waited on at 0. (`WHERE true` keeps
-- the upsert's ON from being read as a join's.)
INSERT INTO positions (handler, domain, edition, root, next, waiting)
SELECT DISTINCT component, domain, edition, root, 0, 'dead-lettered'
FROM park_marks
WHERE true
ON CONFLICT (domain, edition, root, handler) DO UPDATE SET waiting = excluded.waiting;

-- A build before 0016 recorded no park: it held a stream by its handler's
-- letter about the very event the handler's position is at, 0 where it has
-- none. Each such stream is left unfinished, so that the first start tries
-- it once more, and a failure parks it then. A letter the handler moved past
-- holds nothing, and a stream marked above keeps its mark.
INSERT INTO positions (handler, domain, edition, root, next, waiting)
SELECT l.component, l.domain, l.edition, l.root, 0, ''
FROM dead_letters AS l
LEFT JOIN positions AS p ON p.domain = l.domain AND p.edition = l.edition
    AND p.root = l.root AND p.handler = l.component
WHERE l.at_kind = 0 AND l.at = unhex(printf('%016x', ifnull(p.next, 0)))
    AND p.waiting IS NULL
ON CONFLICT (domain, edition, root, handler) DO UPDATE SET waiting = excluded.waiting;

-- The last letter parking a stream leaves (its replay landed, or it was
-- removed, drained or purged) and the stream is not handled on yet: it is
-- left unfinished in that same transaction, so a crash before it is
-- handled on loses nothing. A stream parked with no position beside it is
-- given one at 0.
CREATE TRIGGER a_released_stream_still_waits AFTER DELETE ON park_marks
WHEN NOT EXISTS (
    SELECT 1 FROM park_marks
    WHERE component = OLD.component AND domain = OLD.domain
        AND edition = OLD.edition AND root = OLD.root
)
BEGIN
    INSERT INTO positions (handler, domain, edition, root, next, waiting)
    VALUES (OLD.component, OLD.domain, OLD.edition, OLD.root, 0, '')
    ON CONFLICT (domain, edition, root, handler) DO UPDATE SET waiting = '', target = NULL;
END;

-- A suspension holds one stream, in its edition alone, or a whole aggregate
-- (decision 14.180; angzarr-ports' Suspension), so a runtime_state row names
-- the edition: `edition` ('' for main) and `root` (sixteen bytes) are the
-- suspended stream's, and '' and x'' are the whole aggregate's, in every
-- edition. Ordered by kind, then aggregate, then the whole aggregate before
-- each stream, main before each edition, then every handler before each
-- component. SQLite changes a primary key only by making the table again.
CREATE TABLE runtime_state_by_edition (
    kind TEXT NOT NULL,
    domain TEXT NOT NULL,
    edition TEXT NOT NULL,
    root BLOB NOT NULL,
    component TEXT NOT NULL,
    PRIMARY KEY (kind, domain, edition, root, component)
) WITHOUT ROWID;

-- A row of 0013 names a root in main and in every edition: it becomes main's
-- and one per edition this store knows the root in, by its events or by a
-- position (a handler's of another store's stream), so that nothing an
-- operator suspended is handed on by the upgrade. A whole aggregate's row,
-- whose root x'' is no stream's, stays the one row it is.
-- The editions' streams are listed first, once, so that the cost is not an
-- aggregate read for each suspension while the upgrade holds the write lock.
INSERT INTO runtime_state_by_edition (kind, domain, edition, root, component)
SELECT kind, domain, '', root, component FROM runtime_state
UNION ALL
SELECT s.kind, s.domain, e.edition, s.root, s.component
FROM (
    SELECT domain, edition, root FROM events WHERE edition <> ''
    UNION
    SELECT domain, edition, root FROM positions WHERE edition <> ''
) AS e
JOIN runtime_state AS s ON s.domain = e.domain AND s.root = e.root;

DROP TABLE runtime_state;

ALTER TABLE runtime_state_by_edition RENAME TO runtime_state;
