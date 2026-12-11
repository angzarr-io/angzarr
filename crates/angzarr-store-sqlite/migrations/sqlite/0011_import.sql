-- An import (angzarr-ports' `Import`) lands an exported store's rows into
-- an empty store, at once: the offline crossing of a proto generation
-- (decision 14.130, ruling A17). It lands a stream as purges left it: one
-- that starts at its tombstone, or an ended edition stream holding its
-- fork, a hole, its end and its tombstone; 0010's trigger takes neither
-- (a stream's first row at 0 or at its fork, each later row one past the
-- last). The import checks every stream's shape in Rust before it inserts
-- any row (angzarr_ports::import::plan) and, inside its own transaction,
-- marks the load with a row of `bulk_load`, which the trigger below lets
-- through. The import deletes the row before it commits, so no other
-- write, and no reader, ever sees it: outside an import the trigger
-- refuses exactly what 0010's did.
CREATE TABLE bulk_load (
    id INTEGER PRIMARY KEY CHECK (id = 1)
);

DROP TRIGGER events_run_on;

CREATE TRIGGER events_run_on BEFORE INSERT ON events
WHEN NOT EXISTS (SELECT 1 FROM bulk_load) AND NOT (
    SELECT CASE
        WHEN own.last IS NOT NULL THEN NEW.sequence = own.last + 1
        WHEN NEW.edition = '' THEN NEW.sequence = 0
        ELSE NEW.sequence BETWEEN 0 AND (
            SELECT COALESCE(MAX(sequence) + 1, 0) FROM events
            WHERE domain = NEW.domain AND edition = COALESCE(NEW.parent, '')
            AND root = NEW.root)
        END
    FROM (SELECT MAX(sequence) AS last FROM events
          WHERE domain = NEW.domain AND edition = NEW.edition AND root = NEW.root) AS own
)
BEGIN
    SELECT RAISE(ABORT, 'sequence-not-contiguous');
END;
