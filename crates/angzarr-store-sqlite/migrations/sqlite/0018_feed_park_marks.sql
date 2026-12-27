-- The feed park marks (decision 14.173; angzarr-ports' FeedPark and
-- FeedParkMark): the letters that park an ingester's feed. A row per
-- letter in a mark: `letter` the dead letter's id, `component` the
-- ingester whose mark it is (the letter's own component), `feed` the feed
-- it parks, `held` where the ingester holds the feed (NULL: it has read
-- none of it) and `past` the position past the record the letter is about
-- (NULL: the feed gave none), each the feed's own bytes, kept and read
-- back exactly. A feed is parked while a row names it. A letter leaves its
-- mark when a replay of it lands, and goes with its letter however that
-- is removed.
CREATE TABLE feed_park_marks (
    letter INTEGER PRIMARY KEY NOT NULL,
    component TEXT NOT NULL,
    feed TEXT NOT NULL,
    held BLOB,
    past BLOB
);

CREATE INDEX feed_park_marks_by_feed ON feed_park_marks (component, feed);

CREATE TRIGGER feed_park_marks_go_with_their_letter
AFTER DELETE ON dead_letters
BEGIN
    DELETE FROM feed_park_marks WHERE letter = OLD.id;
END;
