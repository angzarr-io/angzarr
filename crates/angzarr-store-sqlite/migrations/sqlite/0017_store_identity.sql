-- The store's identity (angzarr-ports' `EventStore::identity`; decision
-- 14.172, for owner review): sixteen random bytes made here, once, when
-- the store is created or migrated to this level, and made again by an
-- import (`Import`), so the history under it is told apart from any
-- other store's. A projector that keeps its own position stamps it beside
-- its positions and clears itself when asked under another. One row.
CREATE TABLE store_identity (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    identity BLOB NOT NULL CHECK (length(identity) = 16)
);

INSERT INTO store_identity (id, identity) VALUES (1, randomblob(16));
