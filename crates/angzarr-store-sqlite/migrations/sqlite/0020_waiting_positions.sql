-- What a handler waits on, beside its position on the stream (angzarr-ports'
-- Position and Waiting), so that a start finds every stream whose handler is
-- not moving, whatever fed it and whatever the cause. NULL: it waits on
-- nothing it is known to; '': work is owed there and nothing of its own is
-- wrong; anything else: the stable code of the failure that stopped it, and
-- never a message or an argument, which could quote an event: a purge keeps
-- the positions. A row whose `next` is 0 and `waiting` is not NULL is a
-- handler stopped at the stream's first event.
ALTER TABLE positions ADD COLUMN waiting TEXT;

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
    ON CONFLICT (domain, edition, root, handler) DO UPDATE SET waiting = '';
END;
