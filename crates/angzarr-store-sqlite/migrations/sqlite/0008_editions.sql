-- The edition administration (angzarr-ports' `Editions`): an edition exists
-- while a fork of it remains, so no table names one; two lookups need an
-- index, and a read through an edition's ancestors a column.
--
-- Listing the editions, and asking whether one exists (a read unit refuses a
-- stream of an edition that does not, a step's position on a removed stream
-- of one is refused), look across every domain for the rows of an edition
-- name, which the key (domain, edition, root, sequence) cannot find. The index
-- holds the edition streams' rows alone (main's are the table's far greater
-- part), by edition, then stream, then sequence, so the first row of a
-- stream in an edition, its fork, is the least of its group.
CREATE INDEX events_of_editions ON events (edition, domain, root, sequence)
    WHERE edition <> '';

-- A fork's parent (decision 14.142): the edition its `EditionCreated` names
-- (`EditionCreated.parent`), NULL for main and on every row that is no
-- fork. Copied out of the page, as `command_id` is, so a read of an
-- edition stream walks back through its ancestors in SQL: its parent's
-- rows below its fork, that parent's parent's below the parent's fork, and
-- so on to main.
ALTER TABLE events ADD COLUMN parent TEXT;
