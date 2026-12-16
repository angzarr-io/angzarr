-- A dead letter's id and its replays (decisions 14.162 and 14.165;
-- angzarr-ports' LetterId and Replay): what the DLQ admin addresses a
-- letter by, and the record of each replay kept beside the letter, which
-- itself never changes.
--
-- `dead_letters` is made again with `id`, an AUTOINCREMENT row number, so
-- an id is never given twice, a deleted letter's included; its failure's
-- identity, the key 0006 keyed it by, stays unique, so a letter raised
-- again under a key already kept is that letter, under its id
-- (keep-first). Every letter kept before this is copied in key order and
-- numbered from 1 in that order. A letter about no stream (an undecodable
-- outbox entry with no trigger on record) is kept at the empty aggregate,
-- edition and the nil root, at its entry's id.
CREATE TABLE dead_letters_by_id (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    domain TEXT NOT NULL,
    edition TEXT NOT NULL,
    root BLOB NOT NULL,
    at_kind INTEGER NOT NULL,
    at BLOB NOT NULL,
    component TEXT NOT NULL,
    letter BLOB NOT NULL,
    UNIQUE (domain, edition, root, at_kind, at, component)
);

INSERT INTO dead_letters_by_id (domain, edition, root, at_kind, at, component, letter)
SELECT domain, edition, root, at_kind, at, component, letter
FROM dead_letters
ORDER BY domain, edition, root, at_kind, at, component;

DROP TABLE dead_letters;

ALTER TABLE dead_letters_by_id RENAME TO dead_letters;

-- Each replay of a letter, `n` its place among the letter's replays,
-- oldest first. `replayed_at` and `outcome_at` are encoded
-- google.protobuf.Timestamps (`outcome_at` NULL while PENDING), `outcome`
-- the ReplayOutcome's name, and `why` the replay's failure: `why_kind`
-- 'reason' (an encoded io.angzarr.v1.Diagnostic), 'refusal' or 'transport'
-- (an encoded google.protobuf.Any), both NULL for none. A letter's replays
-- go with it, however it is removed.
CREATE TABLE dead_letter_replays (
    letter INTEGER NOT NULL,
    n INTEGER NOT NULL,
    replayed_at BLOB NOT NULL,
    outcome TEXT NOT NULL,
    outcome_at BLOB,
    why_kind TEXT,
    why BLOB,
    PRIMARY KEY (letter, n)
) WITHOUT ROWID;

CREATE TRIGGER dead_letter_replays_go_with_their_letter
AFTER DELETE ON dead_letters
BEGIN
    DELETE FROM dead_letter_replays WHERE letter = OLD.id;
END;
