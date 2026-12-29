-- A dead letter that holds nothing up (angzarr-ports' Letter): its handler has gone on
-- past the event, and there may be several on one stream. `behind` is that event's
-- sequence, and -1 of one that holds its handler at the event, as every one kept before
-- does: of those there is still one of a handler and a stream at most, and it still goes
-- in the write that moves the position. One that is behind stays until it is thrown out
-- or its stream is purged.
ALTER TABLE dead_letters
    ADD COLUMN behind BIGINT NOT NULL DEFAULT -1 CHECK (behind >= -1);
ALTER TABLE dead_letters ALTER COLUMN behind DROP DEFAULT;
ALTER TABLE dead_letters
    DROP CONSTRAINT dead_letters_domain_edition_root_handler_key,
    ADD CONSTRAINT dead_letters_of_an_event UNIQUE (domain, edition, root, handler, behind);

CREATE OR REPLACE FUNCTION takes_its_dead_letter() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM dead_letters
    WHERE domain = NEW.domain AND edition = NEW.edition AND root = NEW.root
        AND handler = NEW.handler AND behind = -1;
    RETURN NULL;
END
$$;

-- Why a try failed is a list of reasons: an encoded DiagnosticList ('reasons') in place of
-- the one encoded Diagnostic ('reason'), which becomes the list's one item: its field's tag
-- (\x0A) and its length go before its bytes, the length as a varint of four bytes whatever
-- it is, seven bits in each and the lowest first.
UPDATE dead_letters
SET first_why_kind = 'reasons',
    first_why = set_byte(set_byte(set_byte(set_byte('\x0A00000000'::bytea,
        1, length(first_why) & 127 | 128), 2, length(first_why) >> 7 & 127 | 128),
        3, length(first_why) >> 14 & 127 | 128), 4, length(first_why) >> 21 & 127) || first_why
WHERE first_why_kind = 'reason';
UPDATE dead_letters
SET latest_why_kind = 'reasons',
    latest_why = set_byte(set_byte(set_byte(set_byte('\x0A00000000'::bytea,
        1, length(latest_why) & 127 | 128), 2, length(latest_why) >> 7 & 127 | 128),
        3, length(latest_why) >> 14 & 127 | 128), 4, length(latest_why) >> 21 & 127) || latest_why
WHERE latest_why_kind = 'reason';
