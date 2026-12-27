-- The park mark (decision 14.168; angzarr-ports' Park and ParkMark): the
-- letters that park a receiver's stream, kept beside its position. A row
-- per letter in a mark: `letter` the dead letter's id, `component` the
-- receiver whose mark it is (the letter's own component), and `domain`,
-- `edition` (`''` for main) and `root` the stream it parks. A stream is
-- parked while a row names it. A letter leaves its mark when a replay of
-- it lands, and goes with its letter however that is removed.
CREATE TABLE park_marks (
    letter INTEGER PRIMARY KEY NOT NULL,
    component TEXT NOT NULL,
    domain TEXT NOT NULL,
    edition TEXT NOT NULL,
    root BLOB NOT NULL
);

CREATE INDEX park_marks_by_stream ON park_marks (component, domain, edition, root);

CREATE TRIGGER park_marks_go_with_their_letter
AFTER DELETE ON dead_letters
BEGIN
    DELETE FROM park_marks WHERE letter = OLD.id;
END;

-- What a replay warns of, its preview and its hold (decision 14.168;
-- angzarr-ports' Replay): `warnings` the ReplayWarnings' names, each
-- followed by a space (`''` for none), `preview` a projector's encoded
-- google.protobuf.Any (NULL for none), `held_by` the id of the letter
-- holding a PENDING replay (NULL when nothing holds it).
ALTER TABLE dead_letter_replays ADD COLUMN warnings TEXT NOT NULL DEFAULT '';
ALTER TABLE dead_letter_replays ADD COLUMN preview BLOB;
ALTER TABLE dead_letter_replays ADD COLUMN held_by INTEGER;
