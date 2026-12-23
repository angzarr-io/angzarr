# SQLite migrations

Every open of a store's connections, to write (`connect::to_write`) or to
read (`connect::to_read`), runs what is pending, each migration applied by
sqlx's `Migrate::apply` inside one `BEGIN IMMEDIATE` transaction, so stores
opening a file at once take turns. A migration therefore cannot opt out of a
transaction (`-- no-transaction`) or change `PRAGMA journal_mode` (the store
keeps every file in WAL mode itself): neither can run inside a transaction.
`every_migration_runs_inside_the_open_transaction` in `src/sqlite.test.rs`
checks both.

Before anything is applied to a store holding something, it is backed up beside
itself, `state.db.pre-<applied level>-<UTC time>` (`VACUUM INTO`), and so it is
before an undo. The store is angzarr-ports' `Migrations` and `Backup`
(`src/migrations.rs`): `run_to` and `undo_to` a version go through sqlx's
`apply` and `revert`.

None of these has a down, so no undo past any of them goes through
(`angzarr-ports-store-migration-irreversible`). A migration given a down is
`<version>_<name>.up.sql` with its `<version>_<name>.down.sql`.

A migration that has shipped is never edited, even before a release: a
change to the schema is a new migration after the last one. sqlx records
each applied migration's checksum, and a store refuses a database whose
applied migrations differ from its own (`angzarr-ports-store-migration-changed`,
naming the lowest such version and its name), one a migration failed in
(`-migration-failed`), and one a newer build migrated (`-newer-than-build`).
`every_shipped_migration_is_pinned_at_its_bytes` in `src/migrations.test.rs`
pins every file at the checksum it shipped with (`PINNED`): an edit fails
it, naming the file, and a new file is pinned as it is added. No build
migrates a store across a migration rewritten in place (0008 and 0010 were,
after 82f01b8): it is exported with the build that wrote it and imported
into a fresh store (angzarr-store-transfer), as the refusal's message says.

| Migration | What it does |
|---|---|
| 0001 | The event and snapshot tables. |
| 0002 | A commit position. |
| 0003 | Handlers' positions, the outbox and the backfills. |
| 0004 | No commit position. |
| 0005 | The outbox keyed by the stream its write appended to. |
| 0006 | Durable dead letters. |
| 0007 | The change feed. |
| 0008 | Edition streams' indexes and a fork's parent. |
| 0009 | The wire stamp. |
| 0010 | Contiguous sequences, the database's own guarantee. |
| 0011 | An import's bulk-load mark. |
| 0012 | An outbox entry's trigger. |
| 0013 | The runtime's operational state (`runtime_state`): suspensions. |
| 0014 | A dead letter's id and its replays (`dead_letter_replays`). |
| 0015 | Each follower's place in the change feed (`feed_cursors`). |
| 0016 | The park marks (`park_marks`): the letters that park a receiver's stream, beside its position. |
| 0017 | The store's identity (`store_identity`), made again by an import. |
| 0018 | The feed park marks (`feed_park_marks`): the letters that park an ingester's feed, with where it holds the feed and the position past the failing record. |
| 0019 | Each reactor's state on each stream it reacts to (`reactor_states`), with the version its next write expects, stamped with its wire version as `snapshots` rows are. |
| 0020 | What a handler waits on beside its position (`positions.waiting`, and `positions.target`, the aggregate whose failure it is), each stream parked, or held by a build before 0016, marked, and the trigger that leaves a stream unfinished when its last parking letter goes; and the edition of the stream a suspension holds (`runtime_state.edition`). |
| 0021 | No change feed: its table, its identity and its followers' places. |

A letter written again under a key already kept leaves the kept letter
unchanged (keep-first, decision 14.162; `put_dead_letter` in
`src/statements.rs`). 0006's comment says such a letter replaces the kept
one; the table it makes holds either, and the store keeps the first.

Migration 0014 makes `dead_letters` again with `id`, an `AUTOINCREMENT` row
number, so a letter is addressed by an id never given twice (angzarr-ports'
`LetterId`; the DLQ admin's `StoredDeadLetter.id`), its key still unique: a
letter raised again under it is that letter, under its id. The letters kept
before it are copied in key order and numbered from 1. A letter about no
stream (an outbox entry whose message does not decode, owed from before
0012 with no trigger on record) is kept at the empty aggregate and edition
and the nil root, at the entry's id. `dead_letter_replays` keeps each
replay of a letter beside it, oldest first: when requested and decided
(encoded `Timestamp`s), the outcome by its name (`REPLAY_OUTCOME_APPLIED`)
and the failure it came to (`why_kind`, `why`); a trigger removes a
letter's replays with it, however it is removed. A letter one of whose
replays landed (APPLIED or DUPLICATE) is no longer counted.

Migration 0012 adds the outbox's `trigger` column, the io.angzarr.v1.EventRef
its writer's step ran on, where a letter about an entry whose message does
not decode is placed (decision 14.160). An entry pending from before it has
none on record, `x''`, the empty EventRef: it relays as any entry does (a
relay reads its trigger from the message), and one whose message does not
decode is lettered with no origin and kept at the no-origin place
(migration 0014).

Migration 0009 stamps the wire package that wrote each page and snapshot
(decision 14.113): a `wire` column on `events` and `snapshots`, a one-row
`wire_stamp` (oldest, newest) and triggers that raise `newest` in a write's
own transaction. SQL cannot tell a row's version, so the migration marks the
rows it finds 255 and the one-time `wire-stamp` backfill (`src/stamp.rs`, run
under the same lock, recorded in `backfills`) classifies each by the shape of
its bytes, marks it, and inserts the stamp; a row of no known shape, or a
legacy store with pending outbox or dead-letter rows, refuses the open and
the transaction leaves the store as it was. An open also refuses a stamp
whose `newest` is beyond the build's wire version.

Migration 0010 makes write ordering the database's own guarantee: a
`BEFORE INSERT` trigger on `events` refuses (`RAISE(ABORT)`,
`SQLITE_CONSTRAINT_TRIGGER`) any row that does not continue its stream by
one. A stream with rows of its own takes only one past its last; a main
stream with none begins at 0; an edition stream with none takes its fork at
its parent's next own sequence or below it (decisions 14.86 and 14.142), the
parent the row's `parent` column names (main when NULL).

Migration 0008 indexes the edition streams' rows and adds `events.parent`, a
fork's parent edition (`EditionCreated.parent`) copied out of its page, so a
read walks an edition stream back through its ancestors in SQL. A purge appends its
tombstone at the head before deleting the events below it, so a stream is
dense from 0 or from its latest tombstone. It touches no row, so the
backfills and the wire stamp do not know of it.

Migration 0013 adds `runtime_state`, the runtime's durable operational
state (decisions 14.163 and 14.165; angzarr-ports' `RuntimeStore`), kept
beside the positions and the dead letters and never as events. A row is
one record of the kind its `kind` names; the one kind is a suspension
(`'suspension'`): its aggregate (`domain`), its root (sixteen bytes, or
`x''` for the whole aggregate), its component (`''` for every event
handler) and, from 0020, its root's `edition`.
An export carries its rows after the streams' and an import restores
them; an import refuses a store holding any.

Migration 0020 adds `positions.waiting`, what a handler waits on beside its
position (angzarr-ports' `Waiting`): NULL for nothing, `''` for a stream it
has not finished, else the failure's stable code, never a message or an
argument, since a purge keeps the positions. `positions.target` names the
aggregate whose failure it is, NULL for the handler's own and in every row
the migration marks; a `CHECK` keeps it from standing beside no failure. It
marks each stream the letters
of `park_marks` park (`'dead-lettered'`, at 0 where the handler has no
position). A build before 0016 recorded no park: it held a stream by its
handler's letter about the very event the position is at (0 with no
position), and each such stream not parked is left unfinished (`''`), so the
first start tries it once more. Its trigger leaves a stream unfinished in the transaction that
deletes the last letter parking it, so no way a letter leaves, today's or a
later one, can lose the stream.

It also makes `runtime_state` again with an `edition`, which a suspension of
one stream names (`''` for main; decision 14.180), a whole aggregate's being
`''` and `x''`. A row of 0013 held its root in main and in every edition, so
it becomes one row for main and one for each edition the store knows the root
in, by its events or a position: an upgrade hands nothing suspended on.

Migration 0011 lets an import (angzarr-ports' `Import`) land a stream as
purges left it, which 0010's trigger refuses: one starting at its tombstone,
or an ended edition stream holding its fork, a hole, its end and its
tombstone. It adds the one-row table `bulk_load` and re-creates
`events_run_on` with the same check, skipped while `bulk_load` holds a row.
The import checks every stream's shape before inserting any row
(`angzarr_ports::import::plan`), sets the mark inside its own transaction,
inserts the pages, and deletes the mark before it commits, so no other
write or reader ever sees it.
