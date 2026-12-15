-- The runtime's durable operational state (decisions 14.163 and 14.165;
-- angzarr-ports' RuntimeStore), kept beside the positions and the dead
-- letters and never as events: no aggregate decided it, no handler folds
-- it, and an operator's act on a handler is no business fact. An export
-- carries its rows and an import restores them.
--
-- A row is one record of the kind `kind` names. The one kind is a
-- suspension ('suspension'): the event handlers it holds, `component`
-- ('' for every event handler reading the aggregate; a component is never
-- named ''), on the streams of `domain` (the aggregate) it holds, `root`
-- (one root's sixteen bytes, its stream in main and in every edition; x''
-- for every stream of the aggregate). A suspension put again is the row
-- kept; ResumeSuspension deletes exactly its row. Ordered by kind, then
-- aggregate, then the whole aggregate before each root, then every
-- handler before each component: the order a store lists them in.
CREATE TABLE runtime_state (
    kind TEXT NOT NULL,
    domain TEXT NOT NULL,
    root BLOB NOT NULL,
    component TEXT NOT NULL,
    PRIMARY KEY (kind, domain, root, component)
) WITHOUT ROWID;
