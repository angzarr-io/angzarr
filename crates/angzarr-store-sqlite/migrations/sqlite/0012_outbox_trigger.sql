-- An outbox entry's trigger: the event its writer's step ran on and moved
-- past in the write that kept the entry, an io.angzarr.v1.EventRef as
-- written. A letter about an entry whose message does not decode is placed
-- there (decision 14.160), since the message's own ids are then unreadable.
--
-- An entry pending from before this has no trigger on record: it reads as
-- the empty EventRef, which names no stream.
ALTER TABLE outbox ADD COLUMN trigger BLOB NOT NULL DEFAULT x'';
