-- When a dead letter's latest failure was, if it can pass by itself
-- (angzarr-ports' Letter and FailedEvent): in nanoseconds since the Unix epoch,
-- to be found by; NULL of a permanent one. No letter kept before says which it
-- is, so each counts as permanent.
ALTER TABLE dead_letters ADD COLUMN passing_at INTEGER;

-- The one that failed the longest ago, and the next.
CREATE INDEX dead_letters_that_can_pass ON dead_letters (passing_at, id)
WHERE passing_at IS NOT NULL;
