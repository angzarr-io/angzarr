-- Every stream's sequences run on by one, kept by the database itself:
-- whatever inserts an event row (the store, another process, a tool on the
-- file), it lands only where the stream continues, or the statement is
-- refused (RAISE(ABORT), SQLITE_CONSTRAINT_TRIGGER) and nothing of it
-- lands. A writer still checks the sequence it expected and answers a
-- conflict itself; this makes ordering the database's guarantee, not a
-- writer's discipline.
--
-- A stream is (domain, edition, root); main's edition is ''. Its next row
-- is one past its own last row (a stream is dense from 0, or from its
-- latest tombstone: a purge deletes below the tombstone it has appended at
-- the head, so a hole below the last row is history removed, never a place
-- to write). A stream with no row of its own begins:
--   main, at 0;
--   an edition stream, at its fork (decision 14.86): its first own row
--   lands at its parent's next own sequence for the same domain and root,
--   or below it, the parent the row names (`parent`, main when NULL;
--   decision 14.142). That the first row is a fork page, and that a parent
--   edition holds the stream, are the store's checks; the database holds
--   only the bound.
-- Rows of one statement are checked one by one, each against those before
-- it, so a write's run of pages is checked whole.
CREATE TRIGGER events_run_on BEFORE INSERT ON events
WHEN NOT (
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
