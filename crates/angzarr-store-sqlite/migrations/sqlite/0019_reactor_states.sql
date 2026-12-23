-- Each reactor's state on each stream it reacts to (spec 14.181;
-- angzarr-ports' Write::reactor_state). A row per reactor and stream:
-- `domain`, `edition` and `root` the stream, keyed as `positions` rows are,
-- `state` an encoded Snapshot, as a `snapshots` row's is, `version` how many
-- times the row was written, 1 at its first, and `wire` the package that
-- wrote it. It is written in the step's own transaction, over the one before
-- and only while that is at the version its writer read. A row removed takes
-- its count with it: the next one starts at 1.
--
-- A table of its own, not rows of `snapshots`: a snapshot is the stream's
-- own and can be made again from its events, so all of them may be dropped;
-- a reactor's state is a record, and goes only with its stream's history or
-- its reactor's position. The key begins with the stream, so what a purge
-- deletes is one range of it.
CREATE TABLE reactor_states (
    domain TEXT NOT NULL,
    edition TEXT NOT NULL,
    root BLOB NOT NULL,
    reactor TEXT NOT NULL,
    state BLOB NOT NULL,
    version INTEGER NOT NULL,
    wire INTEGER NOT NULL,
    PRIMARY KEY (domain, edition, root, reactor)
) WITHOUT ROWID;

-- A write raises the stamp's newest version in its own transaction, as the
-- other stamped tables' do (migration 0009).
CREATE TRIGGER reactor_states_wire_newest_insert AFTER INSERT ON reactor_states
BEGIN
    UPDATE wire_stamp SET newest = max(newest, NEW.wire);
END;

CREATE TRIGGER reactor_states_wire_newest_update AFTER UPDATE OF wire ON reactor_states
BEGIN
    UPDATE wire_stamp SET newest = max(newest, NEW.wire);
END;
