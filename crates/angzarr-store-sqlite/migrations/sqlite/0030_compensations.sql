-- Whether a compensation may be out for the event that a handler stands at, beside its
-- position (angzarr-ports' PositionStore::note_compensation): 1 from before the
-- compensation of a refused command is sent, 0 from every write that moves the position.
ALTER TABLE positions ADD COLUMN compensates INTEGER NOT NULL DEFAULT 0
    CHECK (compensates IN (0, 1));
