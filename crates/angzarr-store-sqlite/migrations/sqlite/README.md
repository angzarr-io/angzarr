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

An applied migration is edited only under the pre-release rule: sqlx records
its checksum, and a store refuses a database whose applied migrations differ
from its own (`angzarr-ports-store-migration-changed`, naming the lowest such
version and its name), one a migration failed in (`-migration-failed`), and
one a newer build migrated (`-newer-than-build`). No build migrates a store
across a migration rewritten in place (0008 and 0010 were, after 82f01b8; 0005,
for an outbox entry's trigger, and 0006, for keep-first, after 185972c): it
is exported with the build that wrote it and imported into a fresh store
(angzarr-store-transfer), as the refusal's message says.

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

Migration 0011 lets an import (angzarr-ports' `Import`) land a stream as
purges left it, which 0010's trigger refuses: one starting at its tombstone,
or an ended edition stream holding its fork, a hole, its end and its
tombstone. It adds the one-row table `bulk_load` and re-creates
`events_run_on` with the same check, skipped while `bulk_load` holds a row.
The import checks every stream's shape before inserting any row
(`angzarr_ports::import::plan`), sets the mark inside its own transaction,
inserts the pages, and deletes the mark before it commits, so no other
write or reader ever sees it.
