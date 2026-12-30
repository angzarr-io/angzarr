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
applied migrations differ from its own (`ANGZARR_REASON_STORE_BEFORE_FIRST_RELEASE`), one a migration failed in
(`-migration-failed`), and one a newer build migrated (`-newer-than-build`).
`every_shipped_migration_is_pinned_at_its_bytes` in `src/migrations.test.rs`
pins every file at the checksum it shipped with (`PINNED`): an edit fails
it, naming the file, and a new file is pinned as it is added. No build
migrates a store across a migration rewritten in place, and nothing brings its data over: only a fresh store helps,
as the refusal's message says.

| Migration | What it does |
|---|---|
| 0001 | The event and snapshot tables. |
| 0002 | A commit position. |
| 0003 | Handlers' positions, the outbox and the backfills. |
| 0004 | No commit position. |
| 0005 | The outbox keyed by the stream its write appended to. |
| 0006 | Durable dead letters. |
| 0007 | The change feed. |
| 0008 | The edition streams' index, and the column `events.parent`. |
| 0009 | The wire stamp. |
| 0010 | Contiguous sequences, the database's own guarantee. |
| 0011 | An import's bulk-load mark. |
| 0012 | An outbox entry's trigger. |
| 0013 | The runtime's operational state (`runtime_state`): suspensions. |
| 0014 | A dead letter's id and its replays (`dead_letter_replays`). |
| 0015 | Each follower's place in the change feed (`feed_cursors`). |
| 0016 | The park marks (`park_marks`): the dead letters that park a receiver's stream, beside its position. |
| 0017 | The store's identity (`store_identity`), made again by an import. |
| 0018 | The feed park marks (`feed_park_marks`): the dead letters that park an ingester's feed, with where it holds the feed and the position past the failing record. Neither written nor read. |
| 0019 | Each reactor's state on each stream it reacts to (`reactor_states`), with the version its next write expects, stamped with its wire version as `snapshots` rows are. |
| 0020 | What a handler waits on beside its position (`positions.waiting`, and `positions.target`, the aggregate whose failure it is), each stream parked, or held by a build before 0016, marked, and the trigger that leaves a stream unfinished when its last parking dead letter goes; and the edition of the stream a suspension holds (`runtime_state.edition`). |
| 0021 | No change feed: its table, its identity and its followers' places. |
| 0022 | No outbox: its table with its index, and any entry still pending. |
| 0023 | A handler stays at the event it fails on: `dead_letters` made again, one dead letter of a handler and a stream, with the triggers that take it as its handler's position moves; no park marks, no feed park marks, no replays, and nothing waited on beside a position. |
| 0024 | Whether a dead letter counts towards suspending its whole handler (`dead_letters.counts`), with the index that counts them; and since when a suspension is in place (`runtime_state.since`). |
| 0025 | When a dead letter's latest failure was, if it can pass by itself (`dead_letters.passing_at`, NULL of a permanent one), with the index that finds the one that failed the longest ago. |
| 0026 | No reactors' states: their table with its triggers, and any row still in it. |
| 0027 | Who has yet to have which event (`outbox`), with the index that a deleted event's entries are found by. |
| 0028 | A dead letter that holds nothing up (`dead_letters.behind`), and why a try failed as a list of reasons. |
| 0029 | A reactor's start beside its position (`positions.starts`, `positions.start_until`; angzarr-ports' `Start`). |
| 0030 | Whether a compensation may be out for the event that a handler stands at (`positions.compensates`; angzarr-ports' `PositionStore::note_compensation`). |
| 0031 | The ingesters' buffer (`feeds`, `buffered_facts`, `seen_facts`; angzarr-ports' `Buffer`). |

A dead letter (0023; angzarr-ports' `Letter`) is the event its handler's
position is at. A failure there again counts on the dead letter it finds
(`put_letter`, angzarr-store-sql's), under the `id` it has: an
`AUTOINCREMENT` row number, never given twice. Two triggers delete it in the
write that moves the position, whichever statement moves it, so a dead letter is
there exactly as long as its event is unhandled. 0023 carries over none of the
dead letters 0006 and 0014 kept, whose key and bytes are of another kind, and
deletes the positions at 0, which 0020 wrote only to say that a handler waited
there.

A dead letter can pass (0025) while its latest failure can: each failure's write
says so anew. `latest_at` is an encoded `Timestamp`, which has no order in SQL, so
`passing_at` holds the same instant in nanoseconds since the Unix epoch. A dead
letter kept before 0025 counts as permanent until its event fails again.

A dead letter `counts` (0024) while its latest failure was for good or a crash, on
an event other than its stream's delete, and its handler has not been resumed
since. The write of a failure that counts reads as many of its handler's as the
limit it was given and, if there are that many, puts the whole handler's
suspension in place in the same transaction (`put_failure`, angzarr-store-sql's):
the `runtime_state` row whose `domain` and `edition` are `''` and whose `root`
is `x''`. The resume that deletes that row sets the handler's counts to 0.

Migration 0009 stamps the wire package that wrote each page and snapshot
(decision 14.113): a `wire` column on `events` and `snapshots`, a one-row
`wire_stamp` (oldest, newest) and triggers that raise `newest` in a write's
own transaction. A store that holds nothing is stamped under the same lock,
once (`src/stamp.rs`, recorded in `backfills`); one that holds anything notes
no format, so the open is refused and the transaction leaves the store as it
was. An open also refuses a stamp whose `newest` is beyond the build's wire
version, and a store whose tables are not those that the migrations make
(`TABLES` and `RULES` in `src/schema.rs`, which a migration that changes them
changes too); a write into a file refuses, by the ledger and the stamp, a store
that a newer build updated since it was opened.

Migration 0010 makes write ordering the database's own guarantee: a
`BEFORE INSERT` trigger on `events` refuses (`RAISE(ABORT)`,
`SQLITE_CONSTRAINT_TRIGGER`) any row that does not continue its stream by
one. A stream with rows of its own takes only one past its last; a main
stream with none begins at 0; an edition stream with none begins at or below
the next sequence of the same root's stream in the edition the row's `parent`
column names (main when NULL). The store begins every stream at 0.

Migration 0008 indexes the edition streams' rows (`events_of_editions`) and
adds `events.parent`. The store writes no `parent`, which stays NULL, and
reads neither. A delete appends its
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

Migration 0020 makes `runtime_state` again with an `edition`, which a suspension of
one stream names (`''` for main; decision 14.180), a whole aggregate's being
`''` and `x''`. A row of 0013 held its root in main and in every edition, so
it becomes one row for main and one for each edition the store knows the root
in, by its events or a position: an upgrade hands nothing suspended on.

Migration 0027 adds `outbox` (angzarr-ports' `EventStore`): who has yet to have which
event. A row comes in the event's own transaction, and goes in the one in which its
hearer has the event or the event is deleted. The migration adds the table empty: a
store that is brought up to it knows of nothing that waited before, which a backfill of
each handler finds.

Migration 0028 gives `dead_letters` the column `behind` (angzarr-ports' `Letter`): a
dead letter whose handler has gone on past the event holds nothing up, so a stream may
have several, and the write that moves the position leaves them. It makes the table anew,
each dead letter as it was, and keeps the last id given. Why each failed becomes a list
(`DiagnosticList`) of the one reason that it held (`Diagnostic`).

Migration 0031 adds the ingesters' buffer (angzarr-ports' `Buffer`): `feeds`, a row for
each line that ever got a fact, with the number of its next one and where its feed stands,
`buffered_facts`, the facts that wait to be sent, and `seen_facts`, the id of
each fact that came in. All begin empty.

Migration 0011 lets an import (angzarr-ports' `Import`) land a stream as
deletes left it, which 0010's trigger refuses: one starting at its tombstone.
It adds the one-row table `bulk_load` and re-creates
`events_run_on` with the same check, skipped while `bulk_load` holds a row.
The import checks every stream's shape before inserting any row
(`angzarr_ports::import::plan`), sets the mark inside its own transaction,
inserts the pages, and deletes the mark before it commits, so no other
write or reader ever sees it.
