-- A handler that fails on an event stays at it, so its position alone says what
-- it has not handled, and its dead letter there is that event (angzarr-ports'
-- Letter): one of a handler and a stream at most, gone in the write that moves
-- the position. What a position waited on beside itself, and the letters that
-- parked a stream or a feed, go. The letters kept before are of other things (a
-- command, a fact, an event moved past), and each event still unhandled is
-- where its handler's position is: none is carried over.
DROP TRIGGER a_released_stream_still_waits;
DROP TABLE park_marks;
DROP TABLE feed_park_marks;
DROP TABLE dead_letter_replays;
DROP TABLE dead_letters;

-- A row at 0 said only that its handler waited. `target` goes first: its CHECK
-- names `waiting`.
DROP INDEX positions_waiting;
DELETE FROM positions WHERE next = 0;
ALTER TABLE positions DROP COLUMN target;
ALTER TABLE positions DROP COLUMN waiting;

-- `id` is never given twice. `event` is the encoded EventPage; `failures` counts
-- every try that failed. Of the first try and the latest: when it failed, an
-- encoded google.protobuf.Timestamp, and why, by kind: an encoded Diagnostic
-- ('reason') or google.protobuf.Any ('transport').
CREATE TABLE dead_letters (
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
    UNIQUE (domain, edition, root, handler)
);

CREATE INDEX dead_letters_by_handler ON dead_letters (handler, id);

-- A letter goes in the write that moves its handler's position, forward or back,
-- whichever statement moves it; one that writes the position it found moves
-- nothing.
CREATE TRIGGER a_first_event_handled_takes_its_letter AFTER INSERT ON positions
WHEN NEW.next <> 0
BEGIN
    DELETE FROM dead_letters
    WHERE domain = NEW.domain AND edition = NEW.edition AND root = NEW.root
        AND handler = NEW.handler;
END;

CREATE TRIGGER a_moved_position_takes_its_letter AFTER UPDATE ON positions
WHEN NEW.next <> OLD.next
BEGIN
    DELETE FROM dead_letters
    WHERE domain = NEW.domain AND edition = NEW.edition AND root = NEW.root
        AND handler = NEW.handler;
END;
