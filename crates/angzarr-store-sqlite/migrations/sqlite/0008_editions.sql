-- The edition administration (angzarr-ports' `Editions`): an edition exists
-- while a fork of it remains, so no table names one; two lookups need an
-- index.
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
