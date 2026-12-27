-- Each follower's place in the change feed (angzarr-ports' FeedCursors):
-- the bus's restart cursor, one row per subscription, `key` its name (the
-- owner's amendment of decision 14.166). A serve's start reads what
-- changed since `cursor`, and the row is replaced by a later cursor once
-- nothing up to it is owed. `cursor` is the feed's own bytes (this
-- database's `feed.identity` and a `changes.seq`), kept and read back
-- exactly. Operational state beside the positions, never an event; an
-- export carries none, since a cursor names this database's feed alone.
CREATE TABLE feed_cursors (
    key TEXT PRIMARY KEY NOT NULL,
    cursor BLOB NOT NULL
) WITHOUT ROWID;
