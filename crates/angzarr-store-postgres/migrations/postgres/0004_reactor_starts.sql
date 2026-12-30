-- A reactor's start beside its position (angzarr-ports' Start): how many copies of
-- it have begun at an event of the stream, the last of them the one that is there,
-- and until when that one holds, in nanoseconds since the epoch by the server's
-- clock. NULL while there is none, as from every write that moves the position.
ALTER TABLE positions
    ADD COLUMN starts BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN start_until BIGINT;
