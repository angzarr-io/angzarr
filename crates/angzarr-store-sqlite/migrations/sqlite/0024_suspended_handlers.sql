-- Whether a letter's stream counts towards suspending its whole handler
-- (angzarr-ports' Letter and FailedEvent): a failure of it was for good or a
-- crash, on an event other than the stream's delete, whatever its later ones
-- were, and the handler has not been resumed since. No letter kept before says
-- whether one was, so none counts.
ALTER TABLE dead_letters
ADD COLUMN counts INTEGER NOT NULL DEFAULT 0 CHECK (counts IN (0, 1));

-- What every failure that counts asks: how many of its handler's do.
CREATE INDEX dead_letters_that_count ON dead_letters (handler) WHERE counts = 1;

-- Since when a suspension is in place, an encoded google.protobuf.Timestamp;
-- the epoch, x'', for one put in place before it was kept. A suspension of a
-- whole handler, on every stream of every aggregate, is the row whose `domain`
-- and `edition` are '' and whose `root` is x''.
ALTER TABLE runtime_state ADD COLUMN since BLOB NOT NULL DEFAULT x'';
