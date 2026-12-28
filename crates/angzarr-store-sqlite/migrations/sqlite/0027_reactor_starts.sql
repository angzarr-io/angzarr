-- A reactor's start beside its position (angzarr-ports' Start): how many copies of
-- it have begun at an event of the stream, the last of them the one that is there,
-- and until when that one holds, in nanoseconds since the Unix epoch. NULL while
-- there is none, as from every write that moves the position.
ALTER TABLE positions ADD COLUMN starts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE positions ADD COLUMN start_until INTEGER;
