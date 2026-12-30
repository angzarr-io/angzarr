-- A dead letter that holds nothing up (angzarr-ports' Letter): its handler has gone on
-- past the event, and there may be several on one stream. `behind` is that event's
-- sequence, and -1 of one that holds its handler at the event, as every one kept before
-- does: of those there is still one of a handler and a stream at most, and it still goes
-- in the write that moves the position. One that is behind stays until it is thrown out
-- or its stream is purged. The table is made anew, for its key has one column more.
--
-- Why a try failed is a list of reasons: an encoded DiagnosticList ('reasons') in place of
-- the one encoded Diagnostic ('reason'), which becomes the list's one item: its field's tag
-- (x'0A') and its length go before its bytes, the length as a varint of four bytes whatever
-- it is, seven bits in each and the lowest first.
DROP TRIGGER a_first_event_handled_takes_its_letter;
DROP TRIGGER a_moved_position_takes_its_letter;

CREATE TABLE dead_letters_anew (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    handler TEXT NOT NULL,
    handler_kind INTEGER NOT NULL,
    domain TEXT NOT NULL,
    edition TEXT NOT NULL,
    root BLOB NOT NULL,
    event BLOB NOT NULL,
    failures INTEGER NOT NULL CHECK (failures > 0),
    first_at BLOB NOT NULL,
    first_why_kind TEXT NOT NULL,
    first_why BLOB NOT NULL,
    latest_at BLOB NOT NULL,
    latest_why_kind TEXT NOT NULL,
    latest_why BLOB NOT NULL,
    counts INTEGER NOT NULL CHECK (counts IN (0, 1)),
    passing_at INTEGER,
    behind INTEGER NOT NULL CHECK (behind >= -1),
    UNIQUE (domain, edition, root, handler, behind)
);
INSERT INTO dead_letters_anew (
    id, handler, handler_kind, domain, edition, root, event, failures, first_at,
    first_why_kind, first_why, latest_at, latest_why_kind, latest_why, counts, passing_at,
    behind
)
SELECT
    id, handler, handler_kind, domain, edition, root, event, failures, first_at,
    CASE first_why_kind WHEN 'reason' THEN 'reasons' ELSE first_why_kind END,
    CASE first_why_kind WHEN 'reason' THEN CAST(unhex(printf('0A%02X%02X%02X%02X',
        length(first_why) & 127 | 128, length(first_why) >> 7 & 127 | 128,
        length(first_why) >> 14 & 127 | 128, length(first_why) >> 21 & 127)) || first_why AS BLOB) ELSE first_why END,
    latest_at,
    CASE latest_why_kind WHEN 'reason' THEN 'reasons' ELSE latest_why_kind END,
    CASE latest_why_kind WHEN 'reason' THEN CAST(unhex(printf('0A%02X%02X%02X%02X',
        length(latest_why) & 127 | 128, length(latest_why) >> 7 & 127 | 128,
        length(latest_why) >> 14 & 127 | 128, length(latest_why) >> 21 & 127)) || latest_why AS BLOB) ELSE latest_why END,
    counts, passing_at, -1
FROM dead_letters;

-- An id is never given twice, a dead letter's that is gone included.
DELETE FROM sqlite_sequence WHERE name = 'dead_letters_anew';
INSERT INTO sqlite_sequence (name, seq)
SELECT 'dead_letters_anew', seq FROM sqlite_sequence WHERE name = 'dead_letters';

DROP TABLE dead_letters;
ALTER TABLE dead_letters_anew RENAME TO dead_letters;

CREATE INDEX dead_letters_by_handler ON dead_letters (handler, id);
CREATE INDEX dead_letters_that_count ON dead_letters (handler) WHERE counts = 1;
CREATE INDEX dead_letters_that_can_pass ON dead_letters (passing_at, id)
WHERE passing_at IS NOT NULL;

CREATE TRIGGER a_first_event_handled_takes_its_letter AFTER INSERT ON positions
WHEN NEW.next <> 0
BEGIN
    DELETE FROM dead_letters
    WHERE domain = NEW.domain AND edition = NEW.edition AND root = NEW.root
        AND handler = NEW.handler AND behind = -1;
END;

CREATE TRIGGER a_moved_position_takes_its_letter AFTER UPDATE ON positions
WHEN NEW.next <> OLD.next
BEGIN
    DELETE FROM dead_letters
    WHERE domain = NEW.domain AND edition = NEW.edition AND root = NEW.root
        AND handler = NEW.handler AND behind = -1;
END;
