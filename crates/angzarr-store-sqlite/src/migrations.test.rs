//! The adapter's own parts of migrating: sqlx's ledger's time read back,
//! a backup's name, and a backup that fails leaving nothing.

use angzarr_ports::SignedDuration;
use std::sync::{Arc, Weak};
use std::time::Duration;

use super::{backup_path, installed_on, utc_stamp, vacuum_into, Made};
use crate::test_database::{database, exists, write};
use angzarr_ports::{StoreError, Timestamp};
use file_system::Fs;

/// A backup that was made, kept.
fn kept(made: Arc<Made>) {
    made.keep(true);
}

/// Why: the ledger's `installed_on` is SQLite's `CURRENT_TIMESTAMP`, UTC
/// with a space for the `T`; it reads as that second, before the epoch
/// included.
#[test]
fn sqlites_timestamp_reads_as_utc_seconds() {
    let seconds = |text| installed_on(1, text).unwrap().as_second();
    assert_eq!(seconds("1970-01-01 00:00:00"), 0);
    assert_eq!(seconds("2026-10-31 21:45:07"), 1_793_483_107);
    assert_eq!(seconds("2000-02-29 12:00:00"), 951_825_600);
    assert_eq!(seconds("1969-12-31 23:59:59"), -1);
}

/// Why: a ledger whose `installed_on` is no time is not the ledger sqlx
/// writes: reading it as the epoch would hide the damage, so it is refused
/// as damage, naming the migration and what it holds.
#[test]
fn an_unreadable_installed_on_is_damage_naming_it() {
    let Err(StoreError::Damaged { cause }) = installed_on(4, "not a time") else {
        panic!("not refused as damage");
    };
    assert_eq!(cause.code, "angzarr-store-sqlite-bad-installed-on");
    assert_eq!(
        cause.args,
        [
            ("version", angzarr_ports::Arg::Uint(4)),
            (
                "installed_on",
                angzarr_ports::Arg::Str("not a time".to_string())
            ),
        ]
    );
    assert!(
        matches!(
            installed_on(4, "2026-02-30 00:00:00"),
            Err(StoreError::Damaged { .. })
        ),
        "no such day"
    );
}

#[test]
fn a_backups_name_is_its_level_and_its_utc_time() {
    let at = Timestamp::UNIX_EPOCH + Duration::from_millis(1_793_483_107_042);
    assert_eq!(utc_stamp(at), "20261031T214507.042Z");
    assert_eq!(
        utc_stamp(Timestamp::UNIX_EPOCH + Duration::from_secs(951_825_600)),
        "20000229T120000.000Z"
    );
    assert_eq!(utc_stamp(Timestamp::UNIX_EPOCH), "19700101T000000.000Z");
    assert_eq!(
        backup_path(std::path::Path::new("/p/state.db"), 4, at),
        std::path::Path::new("/p/state.db.pre-4-20261031T214507.042Z")
    );
}

/// A copy that fails part way, here because the source is no database,
/// leaves nothing at the destination, removed on the filesystem it was made
/// on.
#[tokio::test]
async fn a_backup_that_fails_leaves_nothing_behind() {
    use file_system::{Call, Recording};
    use sqlx::{ConnectOptions, Connection};
    let source = database();
    write(&source, vec![0x5Au8; 8192]);
    let dest = source.with_file_name("state.db.backup");
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&source)
        .read_only(true)
        .connect()
        .await
        .unwrap();
    let fs = Arc::new(Recording::over(Arc::new(crate::test_database::real())));
    let on: Arc<dyn Fs> = fs.clone();
    let copied = vacuum_into(&mut conn, &on, &dest).await.map(kept);
    conn.close().await.unwrap();
    assert!(copied.is_err(), "{copied:?}");
    assert!(!exists(&dest), "nothing left at the destination");
    assert_eq!(
        fs.calls(),
        [Call::Create(dest.clone()), Call::RemoveFile(dest)]
    );
}

/// Why: the backup before a migration is made on the host's filesystem,
/// never beside it on one of the store's own: on a re-rooted one it is
/// where that filesystem puts it, its name the caller's path.
#[tokio::test]
async fn a_backup_on_the_hosts_filesystem_is_where_it_says() {
    use sqlx::{ConnectOptions, Connection};
    let rooted: Arc<dyn Fs> = Arc::new(file_system::Rooted::temp().unwrap());
    let source = database();
    drop(crate::test_database::open(&source).await.unwrap());
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&source)
        .read_only(true)
        .connect()
        .await
        .unwrap();
    let dest = std::path::Path::new("/backups-are-here.db");
    let copied = vacuum_into(&mut conn, &rooted, dest).await.map(kept);
    conn.close().await.unwrap();
    assert_eq!(copied, Ok(()));
    let real = rooted.real_path(dest).unwrap();
    assert!(exists(&real), "made where the filesystem says: {real:?}");
    assert!(!exists(dest), "not at the caller's path on the real disk");
    assert_eq!(
        vacuum_into(
            &mut sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&source)
                .read_only(true)
                .connect()
                .await
                .unwrap(),
            &rooted,
            dest
        )
        .await
        .map(kept),
        Err(StoreError::BackupExists {
            target: dest.display().to_string()
        }),
        "never over one already there"
    );
}

/// Why: a backup is the store, every event of it, and the store's own file
/// is its owner's alone. One made with the umask's mode (0644 under the
/// usual 022) is readable by every user of the machine.
#[cfg(unix)]
#[tokio::test]
async fn a_backup_is_its_owners_alone() {
    use file_system::Fs;
    let source = database();
    let store = crate::test_database::open(&source).await.unwrap();
    let dest = source.with_file_name("state.db.backup");
    angzarr_ports::Backup::backup(&store, &crate::test_database::backup_at(&dest))
        .await
        .unwrap();
    let meta = crate::test_database::real().metadata(&dest).unwrap();
    let mode = meta.mode.expect("a mode on unix").bits();
    assert_eq!(mode & 0o077, 0, "its owner's alone: {mode:o}");
}

/// A run to a version below the stamp's migration stamps nothing: its table is
/// not there yet.
#[tokio::test]
async fn a_run_below_the_stamps_migration_stamps_nothing() {
    use sqlx::ConnectOptions;
    use std::str::FromStr;
    let mut conn = sqlx::sqlite::SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .connect()
        .await
        .unwrap();
    let applied = super::run_to(&mut conn, None, &crate::sqlite::MIGRATOR, 2)
        .await
        .unwrap();
    let versions: Vec<u64> = applied.iter().map(|r| r.version).collect();
    assert_eq!(versions, [1, 2]);
}

// ------------------------------------------------- shipped migrations

/// Every migration this crate has shipped, by file name, with sqlx's
/// checksum of it (SHA-384 of the file's text, what `Migration::new` takes
/// and the ledger, `_sqlx_migrations`, records): `sha384sum <file>`. A
/// shipped migration is never edited, even before a release: a store that
/// applied it records this checksum and refuses a build whose file differs
/// ([`StoreError::MigrationChanged`]). A change to the schema is a
/// new migration after the last one, pinned here as it is added.
const PINNED: [(&str, &str); 31] = [
    (
        "0001_initial_schema.sql",
        "33a399da7876fc3cc923efd4afaf686628fa44897cbd8ddffb1412a8687a1fbaf14a1e3abbd2d39e6c2b25b78e6f9ee7",
    ),
    (
        "0002_commit_position.sql",
        "e3fc061266a9e54e7485243f231037fe0a1cc851c3fa023fb0866f41e881a2f9daf9d7742caa03ddff1c69d838be1afa",
    ),
    (
        "0003_ports.sql",
        "f8b2753448a4fa20fde3077ca91af003e8e28b2cb946531cb41c2b07382461a1eed18676a4f667c659944d1d1197b936",
    ),
    (
        "0004_no_commit_position.sql",
        "5530b3176b3b7a5691a7451d14f6a8c1d57d0dfc5a85c5137e153e0b2aa01318e0aef37e85ea14f5494b5e1c0a5df93e",
    ),
    (
        "0005_outbox_per_stream.sql",
        "9dfea761e68928d64b45fe240baa98aaa79a12067e1dbfd2d0c432194367a9e35e100366bcd0d33c6125064fc7bd890d",
    ),
    (
        "0006_dead_letters.sql",
        "ccce6ddebeb0569faf155f7ab18549429582f6a2bda15bbb1886d48912081145e202a2527e65abf96e957e5821a6dbf4",
    ),
    (
        "0007_changes.sql",
        "3b43ac8ce8876ab1ad5e3ebe755982a5091b72a4bc620f3aa411418f03d0471e06d046fe22995fbc0d74c9ee366f11ab",
    ),
    (
        "0008_editions.sql",
        "fef20d5217bb79e19d934334b51786c0075751ff41742fe6c33f3fa87d2c89fdcf5b8c5d09139187ad6a82a3f3207a12",
    ),
    (
        "0009_wire_stamp.sql",
        "7f6c8728bc1fd4c8ebed3ab02fc752b47e69a66d737fbc135059cf0e4396b3ec99b770998ebc7503f3fcbf3a19cab029",
    ),
    (
        "0010_contiguous_sequences.sql",
        "c4d563478b2d8e6ded32eb9ea4aa5906fbd9a7fd539da6a105a266fba34d2b9a66b08ec64038f66b0599ccfd1834f490",
    ),
    (
        "0011_import.sql",
        "29f835f7623d3c693df0b374c87be4253dfab93290710ba350ee863ee2a5f522e42ff67c4c8c75eb094f18b23329a89d",
    ),
    (
        "0012_outbox_trigger.sql",
        "d4be7ac848c10d6a7d668057b0f7f08ac39107c0e931782e23971eea45dd814140098f859494bf24a4ab5488a9df6983",
    ),
    (
        "0013_runtime_state.sql",
        "96ca37c8657a50eea0e647d66482db379fcf187fd49a8e04f61ed324e16f41d4812b83022fa28cbdfcee9f8e96134d79",
    ),
    (
        "0014_dead_letter_ids.sql",
        "90019f1e3ee57a723037f0ce15094c76b272afe21f0b42870bd2ae5b6197d557170619bfed65b2b82717cf5e208131dc",
    ),    (
        "0015_feed_cursors.sql",
        "91dfdef99c02aa3856a4b89aed462266e80d953baccbb66dc3ce5486e62a60c54dac4fa6a592093373fbb42d71f87181",
    ),
    (
        "0016_park_marks.sql",
        "b0df5c2046c279fcfcdb581954771f7cc9ab748d3d245abb323f950a6454d9a4ba63233d81e8d01bd7a030ed88505446",
    ),
    (
        "0017_store_identity.sql",
        "86586635b86a01df08dbf9a8e843b141f86f73d777b48591c74ee03c252e743528e26e49cd9ec0ecd93cf9e57d946bb9",
    ),
    (
        "0018_feed_park_marks.sql",
        "e17f27c6cbaeff3ae556f295486e9b5d73c94747b6ca27248a504e3f8e585a750847c9e473843253e75b05911f5e23fa",
    ),
    (
        "0019_reactor_states.sql",
        "24ab49af4cdbb4540a1f8c6b558667ec36a02dd07d3e307adf4461dfb3a650c54e9eafa7237f6484c5eee3aebc9523b8",
    ),
    (
        "0020_waiting_positions.sql",
        "41c3a0701d3802c9ddf3f9d20e75f0ed416961e18319db930dd9a1c12cde5031ea4449eb8d18d16df3a129b0c40c57c7",
    ),
    (
        "0021_no_change_feed.sql",
        "e0f7fc0745547f50d7fbcb2cbfc8bf2e32a21ae892c40e48804668dc07b2684386e872cefaa5522ddab8ddf051bbcbbf",
    ),
    (
        "0022_no_outbox.sql",
        "ba64a61f9bf15405c56cc50e56cdd65396093fc6394e93b91af83abcd24de36c021415a692501c3c7fab18f6cba10361",
    ),
    (
        "0023_failed_events.sql",
        "53084aed689e133b139b513323788423b68230e39df366b0ff9c44a28974f198792aab61d3d67497bd5fee89efeb0ad2",
    ),
    (
        "0024_suspended_handlers.sql",
        "4b74859c39da7c17b8af16243242ff7a40b312d11919dae4587f23fb800f14b75b9912f6c3d678b45762b3c044fbb8a6",
    ),
    (
        "0025_failures_that_can_pass.sql",
        "cce36615b6d8618745340c9bbc559300d8c464b5612b332b2017e989fbe1a6cf1b32f4fbc0e063a62355e815796d6e82",
    ),
    (
        "0026_no_reactor_states.sql",
        "cec71939ab53ab3f1a46821ca029f0e5c937b03c34673406c420e4a5825b1e02436a5f4b8a6a80af4433c28c4f2ea5a8",
    ),
    (
        "0027_event_outbox.sql",
        "32daca80866e1e82ecfb0fec6bfa28c3c5d4c2456601b58406d84656e03862c74c3bbcfbdd3109d601ae9898720c9781",
    ),
    (
        "0028_letters_behind.sql",
        "2131564136134c4b7d1188f5507c6a5aa778f441757a2923c8cb2d21d46b870a8a493c27ebe254ceef853ee40aaa8bfd",
    ),
    (
        "0029_reactor_starts.sql",
        "33c7d6f717581beb90c35d45b8dc1eac03cea852db6ba16f277a64ee521ef816b3f0cd5e4f532bd75ae8524c308cc0b5",
    ),
    (
        "0030_compensations.sql",
        "b0361368e6164e97ec6a8470069dabdb56eb3c14b5e9a3a4c98c001ac61b9b4aefaa28b385c084b659dd910316dabd5a",
    ),
    (
        "0031_ingest_buffer.sql",
        "588223b6a569cae36c5fb08f8e86a61eef68544a961a8095a349acc32fb60b32c37e6fdd45c443cf3d767a1817a4bbca",
    ),
];

/// The file `migration` was read from: sqlx turns the `_`s of its name
/// into the spaces of its description.
fn file_name(migration: &sqlx::migrate::Migration) -> String {
    use sqlx::migrate::MigrationType;
    let suffix = match migration.migration_type {
        MigrationType::Simple => ".sql",
        MigrationType::ReversibleUp => ".up.sql",
        MigrationType::ReversibleDown => ".down.sql",
    };
    let stem = migration.description.replace(' ', "_");
    format!("{:04}_{stem}{suffix}", migration.version)
}

/// `bytes` as lowercase hex, as `sha384sum` prints a digest.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// `text`, lowercase hex, as bytes.
fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}

/// Why: a migration edited after it shipped breaks every database that
/// applied it, which the ledger then refuses to open
/// ([`StoreError::MigrationChanged`]): a consumer's live stores
/// stop opening. Each file the build embeds must be pinned at the bytes
/// it shipped with, so an edit fails here, naming the file, before it
/// reaches a store; a file added without a pin fails too, so a new
/// migration's pin is written with it; and a pinned file gone from the
/// build fails, since stores have applied it.
#[test]
fn every_shipped_migration_is_pinned_at_its_bytes() {
    let mut wrong = Vec::new();
    for migration in crate::sqlite::MIGRATOR.iter() {
        let name = file_name(migration);
        let checksum = hex(&migration.checksum);
        match PINNED.iter().find(|(pinned, _)| *pinned == name) {
            None => wrong.push(format!(
                "{name} is not pinned: add it to PINNED with its checksum, {checksum}"
            )),
            Some((_, pinned)) if *pinned != checksum => wrong.push(format!(
                "{name} changed after it shipped (pinned {pinned}, now {checksum}): a store \
                 that applied it refuses this build; restore it and write the change as a \
                 new migration after the last one"
            )),
            Some(_) => {}
        }
    }
    let built: Vec<String> = crate::sqlite::MIGRATOR.iter().map(file_name).collect();
    for (pinned, _) in PINNED {
        if !built.iter().any(|name| name == pinned) {
            wrong.push(format!(
                "{pinned} shipped and is gone from the build: stores have applied it"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The last migration before the outbox went (migration 0022).
const BEFORE_NO_OUTBOX: u64 = 21;

/// Why: a database a shipped build made, its ledger holding the shipped
/// migrations' checksums, must open with this build and take the
/// migrations that came after its own, keeping the events it holds. A
/// shipped migration rewritten in place fails it: the open is refused
/// ([`StoreError::MigrationChanged`]). An outbox entry pending in it
/// goes with the table, its index and its counter, and refuses no open; what the table
/// of that name says now is not what it said then.
#[tokio::test]
async fn a_database_the_shipped_migrations_made_opens_without_its_outbox() {
    use angzarr_ports::contract::{main_stream, page};
    use prost::Message;
    use sqlx::Connection;
    let path = database();
    let mut conn = shipped_to(&path, BEFORE_NO_OUTBOX).await;
    let kept = page(0, 1);
    sqlx::query(
        "INSERT INTO events (domain, edition, root, sequence, command_id, page, wire) \
         VALUES ('tasks', '', ?, 0, NULL, ?, 1)",
    )
    .bind(vec![1u8; 16])
    .bind(kept.encode_to_vec())
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO outbox (id, domain, stream_edition, root, sequence, place, origin, \
         message, edition, trigger) VALUES (x'03', '', '', x'', 0, 0, 'a', x'00', NULL, x'')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();
    let store = crate::test_database::open(&path).await.unwrap();
    let ledger = angzarr_ports::Migrations::applied(&store).await.unwrap();
    let levels: Vec<u64> = ledger.iter().map(|r| r.version).collect();
    assert_eq!(levels, (1..=PINNED.len() as u64).collect::<Vec<_>>());
    let read = angzarr_ports::EventStore::read(&store, main_stream("tasks", 1), 0, None).await;
    assert_eq!(read.unwrap().pages, [kept]);
    store.close().await.unwrap();
    let mut conn = sqlx::SqliteConnection::connect(path.to_str().unwrap())
        .await
        .unwrap();
    let sql = "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE '%outbox%'";
    let named: Vec<String> = sqlx::query_scalar(sql).fetch_all(&mut conn).await.unwrap();
    let kept: i64 = sqlx::query_scalar("SELECT count(sequence) FROM outbox WHERE hearer <> ''")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    assert_eq!((named, kept), (vec!["outbox".to_string()], 0));
}

/// A connection to a new database at `path` the shipped migrations to
/// `level` made, as a shipped build made it, its ledger holding their
/// pinned checksums.
async fn shipped_to(path: &std::path::Path, level: u64) -> sqlx::SqliteConnection {
    use sqlx::ConnectOptions;
    let shipped = sqlx::migrate::Migrator {
        migrations: std::borrow::Cow::Owned(
            (crate::sqlite::MIGRATOR.iter())
                .filter(|m| m.version as u64 <= level)
                .map(|m| sqlx::migrate::Migration {
                    checksum: std::borrow::Cow::Owned(unhex(pinned(&file_name(m)))),
                    ..m.clone()
                })
                .collect(),
        ),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    crate::sqlite::into_wal(&mut conn, crate::connect::WAL_ATTEMPTS)
        .await
        .unwrap();
    super::run_to(&mut conn, None, &shipped, level)
        .await
        .unwrap();
    conn
}

/// The levels of the stores that consumers' builds, and the branches they
/// may pin, may have made.
const SHIPPED_LEVELS: std::ops::RangeInclusive<u64> = 12..=22;

/// The last migration before events had an outbox (migration 0027).
const BEFORE_EVENT_OUTBOX: u64 = 26;

/// Why (BUS-RUN-005): a store of a release that kept no entries has none for its history,
/// whatever its handlers have still to hear of: made up here they would hand a handler
/// that is new every event there is, and a backfill is what gives them. From then on
/// each event has its own.
#[tokio::test]
async fn an_upgrade_adds_an_empty_outbox_and_leaves_the_events() {
    use angzarr_ports::contract::{heard, main_stream, page};
    use angzarr_ports::{EventStore, Hearer, Write};
    use prost::Message;
    use sqlx::Connection;
    let path = database();
    let mut conn = shipped_to(&path, BEFORE_EVENT_OUTBOX).await;
    let (s, kept) = (main_stream("tasks", 1), page(0, 1));
    let sql = "INSERT INTO events (domain, edition, root, sequence, page, wire) \
               VALUES (?, ?, ?, ?, ?, 1)";
    put_row(&mut conn, sql, s, 0, kept.encode_to_vec()).await;
    conn.close().await.unwrap();
    let store = crate::test_database::open(&path).await.unwrap();
    assert_eq!(store.read(s, 0, None).await.unwrap().pages, [kept]);
    let hearers = [Hearer {
        name: "task-list",
        aggregate: "tasks",
    }];
    let open = async || {
        let open = store.open_streams("task-list", None, 10);
        open.await.unwrap()
    };
    assert_eq!(open().await, []);
    let pages = [page(1, 1)];
    let write = Write::append("tasks", s, 1, &pages);
    store.write(heard(write, &hearers)).await.unwrap();
    assert_eq!(open().await, [(s.to_cover(), 2)]);
    store.close().await.unwrap();
}

/// The handler the stores [`seeded`] makes keep letters of, and one with
/// none.
const LEDGER: &str = "order-ledger";
const WALLET: &str = "order-wallet";

/// `aggregate`'s main stream `root`.
fn root(aggregate: &'static str, root: u8) -> angzarr_ports::StreamRef<'static> {
    angzarr_ports::contract::main_stream(aggregate, root)
}

/// `conn`'s `sql`, its `?`s the stream `s` (aggregate, edition, root), then
/// `n` and `bytes`, landed.
async fn put_row(
    conn: &mut sqlx::SqliteConnection,
    sql: &'static str,
    s: angzarr_ports::StreamRef<'_>,
    n: i64,
    bytes: Vec<u8>,
) {
    sqlx::query(sql)
        .bind(s.aggregate.to_string())
        .bind(s.edition.unwrap_or_default().to_string())
        .bind(s.root.as_bytes().to_vec())
        .bind(n)
        .bind(bytes)
        .execute(conn)
        .await
        .unwrap();
}

/// `handler`'s letter about `s`'s event at `at`, kept in `conn` as every
/// level to 22 keeps one.
async fn put_letter(
    conn: &mut sqlx::SqliteConnection,
    handler: &str,
    s: angzarr_ports::StreamRef<'_>,
    at: u64,
) {
    sqlx::query(
        "INSERT INTO dead_letters (domain, edition, root, at_kind, at, component, letter) \
         VALUES (?, ?, ?, 0, ?, ?, x'00')",
    )
    .bind(s.aggregate.to_string())
    .bind(s.edition.unwrap_or_default().to_string())
    .bind(s.root.as_bytes().to_vec())
    .bind(at.to_be_bytes().to_vec())
    .bind(handler.to_string())
    .execute(conn)
    .await
    .unwrap();
}

/// A store at `path` as a build of `level` left it: stream 1's two events,
/// both handlers' positions on it, and the letters the ledger keeps, of ids
/// 1 to 4: two about stream 1, the first at its position there, which is
/// how a build before migration 0016 held it; one about stream 2, where it
/// has no position; and one about stream 3. From 0016 on the first three
/// park their streams, and from 0020 on the ledger's positions there say so,
/// at 0 on stream 2.
async fn seeded(path: &std::path::Path, level: u64) {
    use angzarr_ports::contract::page;
    use prost::Message;
    use sqlx::Connection;
    let mut conn = shipped_to(path, level).await;
    let first = root("order", 1);
    for n in [0, 1] {
        let sql = "INSERT INTO events (domain, edition, root, sequence, page, wire) \
                   VALUES (?, ?, ?, ?, ?, 1)";
        let event = page(n, 1).encode_to_vec();
        put_row(&mut conn, sql, first, n as i64, event).await;
    }
    for (handler, next) in [(LEDGER, 1), (WALLET, 2)] {
        let sql = "INSERT INTO positions (domain, edition, root, next, handler) \
                   VALUES (?, ?, ?, ?, CAST(? AS TEXT))";
        put_row(&mut conn, sql, first, next, handler.into()).await;
    }
    let letters = [(1, 1, true), (2, 1, true), (3, 2, true), (4, 3, false)];
    for (id, about, parks) in letters {
        let s = root("order", about);
        put_letter(&mut conn, LEDGER, s, id).await;
        if parks && level >= 16 {
            let sql = "INSERT INTO park_marks (domain, edition, root, letter, component) \
                       VALUES (?, ?, ?, ?, CAST(? AS TEXT))";
            put_row(&mut conn, sql, s, id as i64, LEDGER.into()).await;
        }
    }
    if level >= 20 {
        for (about, next) in [(1, 1), (2, 0)] {
            let sql = "INSERT INTO positions (domain, edition, root, next, handler, waiting) \
                       VALUES (?, ?, ?, ?, CAST(? AS TEXT), 'dead-lettered') \
                       ON CONFLICT DO UPDATE SET waiting = 'dead-lettered', target = 'payment'";
            put_row(&mut conn, sql, root("order", about), next, LEDGER.into()).await;
        }
    }
    conn.close().await.unwrap();
}

/// Why: a consumer's store is its history, and a schema change that lost or
/// moved any of it could not be taken back. From each level a consumer's
/// build made, the events and both handlers' positions read back as they
/// were, and the ledger is this build's. A letter of before says nothing a
/// position does not (ruling 423): a stream that waited stands at the event
/// it waited on, parked or not, and none is kept; the first that fails now
/// is kept, and handled it is gone.
#[tokio::test]
async fn a_populated_store_of_every_consumers_level_keeps_its_history_and_no_letter() {
    use angzarr_ports::contract::{every_letter, fails, page, put, put_failure};
    use angzarr_ports::{EventStore, PositionKey, PositionStore};
    for level in SHIPPED_LEVELS {
        let path = database();
        seeded(&path, level).await;
        let store = crate::test_database::open(&path).await.unwrap();
        let ledger = angzarr_ports::Migrations::applied(&store).await.unwrap();
        let levels: Vec<u64> = ledger.iter().map(|r| r.version).collect();
        assert_eq!(
            levels,
            (1..=PINNED.len() as u64).collect::<Vec<_>>(),
            "from {level}"
        );
        let stream = root("order", 1);
        let events = store.read(stream, 0, None).await.unwrap();
        assert_eq!(events.pages, [page(0, 1), page(1, 1)], "from {level}");
        for (handler, stream, next) in [
            (LEDGER, stream, 1),
            (WALLET, stream, 2),
            (LEDGER, root("order", 2), 0),
        ] {
            let at = store.position(PositionKey { handler, stream }).await;
            assert_eq!(at, Ok(next), "{handler} from {level}");
        }
        assert_eq!(every_letter(&store).await, [], "from {level}");
        let failure = fails(stream, 1, 1);
        put_failure(&store, LEDGER, &failure).await.unwrap();
        assert_eq!(every_letter(&store).await, [failure.letter(LEDGER, 1)]);
        let handler = LEDGER;
        put(&store, PositionKey { handler, stream }, 2)
            .await
            .unwrap();
        assert_eq!(every_letter(&store).await, [], "from {level}");
    }
}

/// Why: a table left behind is one a later reader takes for the store's, with
/// the letters and waits of a build that parked.
#[tokio::test]
async fn an_upgrade_takes_the_parks_the_replays_and_what_a_position_waited_on() {
    use sqlx::{ConnectOptions, Connection};
    let path = database();
    seeded(&path, 22).await;
    let store = crate::test_database::open(&path).await.unwrap();
    store.close().await.unwrap();
    let options = sqlx::sqlite::SqliteConnectOptions::new();
    let mut conn = options.filename(&path).connect().await.unwrap();
    let left = "SELECT name FROM sqlite_master WHERE name LIKE '%park%' OR name LIKE '%replay%' \
                OR name LIKE '%wait%'";
    let left: Vec<String> = sqlx::query_scalar(left).fetch_all(&mut conn).await.unwrap();
    let columns = "SELECT name FROM pragma_table_info('positions') ORDER BY name";
    let columns: Vec<String> = sqlx::query_scalar(columns)
        .fetch_all(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    assert_eq!(left, Vec::<String>::new());
    let later = ["compensates", "start_until", "starts"];
    let columns: Vec<&str> = (columns.iter().map(String::as_str))
        .filter(|column| !later.contains(column))
        .collect();
    assert_eq!(columns, ["domain", "edition", "handler", "next", "root"]);
}

/// Why: every store a build of 0007 to 0020 wrote holds a list of its recent
/// changes, a row for each commit, and a bus's place in it. Nothing reads
/// them, so an upgrade takes them, and takes nothing of the events they name.
#[tokio::test]
async fn an_upgrade_takes_the_change_feed_and_leaves_the_events() {
    use angzarr_ports::contract::page;
    use angzarr_ports::EventStore;
    use sqlx::{ConnectOptions, Connection};
    let path = database();
    seeded(&path, 20).await;
    let connect = || {
        let options = sqlx::sqlite::SqliteConnectOptions::new();
        async { options.filename(&path).connect().await.unwrap() }
    };
    let mut conn = connect().await;
    let told = "INSERT INTO changes (domain, edition, root, purged) \
                SELECT domain, edition, root, 0 FROM events; \
                INSERT INTO feed_cursors (key, cursor) VALUES ('bus', x'01')";
    sqlx::raw_sql(told).execute(&mut conn).await.unwrap();
    conn.close().await.unwrap();

    let store = crate::test_database::open(&path).await.unwrap();

    let events = store.read(root("order", 1), 0, None).await.unwrap();
    assert_eq!(events.pages, [page(0, 1), page(1, 1)]);
    let mut conn = connect().await;
    let left = "SELECT name FROM sqlite_master WHERE name IN ('changes', 'feed', 'feed_cursors')";
    let left: Vec<String> = sqlx::query_scalar(left).fetch_all(&mut conn).await.unwrap();
    assert!(left.is_empty(), "{left:?}");
}

/// Why: a store that a build of 0019 to 0025 made may hold what a reactor kept,
/// which nothing reads. An upgrade takes it, table and triggers, and takes nothing
/// of the reactor's position, the stream's events or its snapshot.
#[tokio::test]
async fn an_upgrade_takes_what_a_reactor_kept_and_leaves_the_rest() {
    use angzarr_ports::contract::{page, snapshot};
    use angzarr_ports::{EventStore, PositionKey, PositionStore, SnapshotStore};
    use prost::Message;
    let path = database();
    let mut conn = shipped_to(&path, 25).await;
    let (stream, own) = (root("order", 1), snapshot(0, "own"));
    let rows = [
        (
            "INSERT INTO events (domain, edition, root, sequence, page, wire) \
             VALUES (?, ?, ?, ?, ?, 1)",
            0,
            page(0, 1).encode_to_vec(),
        ),
        (
            "INSERT INTO snapshots (domain, edition, root, wire, snapshot) VALUES (?, ?, ?, ?, ?)",
            1,
            own.encode_to_vec(),
        ),
        (
            "INSERT INTO positions (domain, edition, root, next, handler) \
             VALUES (?, ?, ?, ?, CAST(? AS TEXT))",
            1,
            LEDGER.into(),
        ),
        (
            "INSERT INTO reactor_states (domain, edition, root, version, reactor, state, wire) \
             VALUES (?, ?, ?, ?, CAST(? AS TEXT), x'', 1)",
            1,
            LEDGER.into(),
        ),
    ];
    for (sql, n, bytes) in rows {
        put_row(&mut conn, sql, stream, n, bytes).await;
    }
    sqlx::Connection::close(conn).await.unwrap();

    let store = crate::test_database::open(&path).await.unwrap();

    let events = store.read(stream, 0, None).await.unwrap();
    assert_eq!(events.pages, [page(0, 1)]);
    assert_eq!(store.read_snapshot(stream).await, Ok(Some(own)));
    let handler = LEDGER;
    let at = store.position(PositionKey { handler, stream }).await;
    assert_eq!(at, Ok(1));
    let left = "SELECT name FROM sqlite_master WHERE name LIKE '%reactor%'";
    let mut conn = connected(&path).await;
    let left: Vec<String> = sqlx::query_scalar(left).fetch_all(&mut conn).await.unwrap();
    assert_eq!(left, Vec::<String>::new());
}

/// Lay down in `conn`, a store of a build before a suspension named its
/// edition: `order` 1's stream in main and in the edition `what-if`, with a
/// position on the latter, and a position on it in the edition `afar`, whose
/// events another store holds,
/// and three suspensions for the ledger: `order` 1, `order` 9, of which the
/// store holds nothing, and every stream of `payment`.
async fn seed_suspensions(conn: &mut sqlx::SqliteConnection) {
    use angzarr_ports::contract::page;
    use angzarr_ports::StreamRef;
    use prost::Message;
    let main = root("order", 1);
    let what_if = StreamRef::in_edition("order", "what-if", main.root);
    let afar = StreamRef::in_edition("order", "afar", main.root);
    for (stream, n, event) in [(main, 0, page(0, 1)), (what_if, 1, page(1, 1))] {
        let sql = "INSERT INTO events (domain, edition, root, sequence, page, wire) \
                   VALUES (?, ?, ?, ?, ?, 1)";
        put_row(conn, sql, stream, n, event.encode_to_vec()).await;
    }
    let sql = "INSERT INTO positions (domain, edition, root, next, handler) \
               VALUES (?, ?, ?, ?, CAST(? AS TEXT))";
    for (stream, next) in [(what_if, 2), (afar, 4)] {
        put_row(conn, sql, stream, next, LEDGER.into()).await;
    }
    for (aggregate, root) in [
        ("order", main.root.as_bytes().to_vec()),
        ("order", vec![9; 16]),
        ("payment", Vec::new()),
    ] {
        sqlx::query("INSERT INTO runtime_state VALUES ('suspension', ?, ?, ?)")
            .bind(aggregate)
            .bind(root)
            .bind(LEDGER)
            .execute(&mut *conn)
            .await
            .unwrap();
    }
}

/// Why: a suspension stored before it named an edition held its root in
/// main and in every edition, and one stored now holds a stream in its
/// edition alone (C-1446, decision 14.180). An upgrade that read the old
/// row as main's would hand a handler, with nobody asking, what an operator
/// stopped it on: so the root is suspended in main and in each edition the
/// store knows of it, by its events or by a position. A whole aggregate's
/// is one, as before. Each is in place since the epoch, no store having kept
/// since when, and lifting one leaves the others as they were.
#[tokio::test]
async fn an_upgraded_store_keeps_each_suspended_stream_suspended() {
    use angzarr_ports::{RuntimeStore, StreamRef, Suspended, Suspension};
    use sqlx::Connection;
    for level in 13..=19 {
        let path = database();
        let mut conn = shipped_to(&path, level).await;
        seed_suspensions(&mut conn).await;
        conn.close().await.unwrap();
        let store = crate::test_database::open(&path).await.unwrap();
        let main = root("order", 1);
        let edition = |name| StreamRef::in_edition("order", name, main.root);
        let of = |stream| Suspension::of_stream(stream, LEDGER);
        let want = [
            of(main),
            of(root("order", 9)),
            of(edition("afar")),
            of(edition("what-if")),
            Suspension::of_aggregate("payment", LEDGER),
        ]
        .map(|suspension| Suspended {
            suspension,
            since: Default::default(),
        });
        assert_eq!(store.suspensions(LEDGER).await.unwrap(), want, "{level}");
        assert_eq!(store.suspensions(WALLET).await.unwrap(), []);
        for stream in [edition("what-if"), main] {
            assert_eq!(store.is_suspended(LEDGER, stream).await, Ok(true));
            store.resume_suspension(&of(stream)).await.unwrap();
            assert_eq!(store.is_suspended(LEDGER, stream).await, Ok(false));
        }
        let left = store.is_suspended(LEDGER, edition("afar")).await;
        assert_eq!(left, Ok(true), "from {level}");
    }
}

/// Why (ruling 429): a letter kept before a letter said whether it counts may
/// be of a target that was away. Counted, an upgrade would bring a handler to
/// its limit by letters nobody judged; so none counts until its event is given
/// again and fails again.
#[tokio::test]
async fn an_upgraded_stores_letters_count_only_once_they_fail_again() {
    use angzarr_ports::contract::{at, every_letter, fails, put_failure};
    use angzarr_ports::{DeadLetterStore, LetterId};
    use sqlx::Connection;
    let path = database();
    let mut conn = shipped_to(&path, 23).await;
    let failure = fails(root("order", 1), 0, 1).counting(2);
    for n in [1u8, 2] {
        let sql = "INSERT INTO dead_letters (handler, handler_kind, domain, edition, root, event, \
                   failures, first_at, first_why_kind, first_why, latest_at, latest_why_kind, \
                   latest_why) \
                   VALUES (?, 3, 'order', '', ?, ?, 1, x'', 'reason', x'', x'', 'reason', x'')";
        let event = prost::Message::encode_to_vec(&failure.event);
        let row = sqlx::query(sql).bind(LEDGER).bind(vec![n; 16]).bind(event);
        row.execute(&mut conn).await.unwrap();
    }
    conn.close().await.unwrap();
    let store = crate::test_database::open(&path).await.unwrap();
    let counting = async || {
        let letters = every_letter(&store).await;
        letters.iter().map(|l| l.counts).collect::<Vec<_>>()
    };
    assert_eq!(counting().await, [false, false]);
    assert_eq!(store.give_again(LetterId(1), at(7)).await, Ok(true));
    let written = put_failure(&store, LEDGER, &failure).await.unwrap();
    assert!(!written.suspended, "1 of 2");
    assert_eq!(counting().await, [false, true]);
}

/// Why (BUS-STUCK-004): nobody gave the event of a letter again that was kept before a
/// letter could say so. It rests: an upgrade tries none by itself.
#[tokio::test]
async fn an_upgraded_stores_letters_rest() {
    use angzarr_ports::contract::{every_letter, fails, given_again};
    use sqlx::Connection;
    let path = database();
    let mut conn = shipped_to(&path, 24).await;
    let failure = fails(root("order", 1), 0, 1);
    let sql = "INSERT INTO dead_letters (handler, handler_kind, domain, edition, root, event, \
               failures, first_at, first_why_kind, first_why, latest_at, latest_why_kind, \
               latest_why) \
               VALUES (?, 3, 'order', '', ?, ?, 1, x'', 'reason', x'', x'', 'reason', x'')";
    let event = prost::Message::encode_to_vec(&failure.event);
    let row = sqlx::query(sql)
        .bind(LEDGER)
        .bind(vec![1u8; 16])
        .bind(event);
    row.execute(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    let store = crate::test_database::open(&path).await.unwrap();
    assert_eq!(every_letter(&store).await.len(), 1);
    assert!(given_again(&store).await.is_empty());
}

/// The last migration before a dead letter could be behind its handler (0028).
const BEFORE_LETTERS_BEHIND: u64 = 27;

/// A store at `path` of a build before 0028, with a dead letter of each kind there was,
/// as they are to read back: one that counts, one whose event is given again, one in
/// an edition whose reason is long, one of a delete. Why one failed was one reason
/// and no list. A fifth was kept after them, under the id 9, and is gone.
/// The handler of the first stands at its event.
async fn with_letters_of_each_kind(path: &std::path::Path) -> Vec<angzarr_ports::Letter> {
    use angzarr_ports::angzarr_proto::v1::Diagnostic;
    use angzarr_ports::contract::{edition_stream, fails, main_stream};
    use angzarr_ports::{tombstone, Letter, LetterFailure, Timestamp, WireTime as _};
    use prost::Message;
    use sqlx::Connection;
    let on = |n| main_stream("order", n);
    let mut what_if = fails(edition_stream("order", 1, "early"), 4, 5);
    let long = "why ".repeat(5_000);
    what_if.failure.reasons.items = vec![Diagnostic::with_text_args(
        "shop-refused",
        [("why".into(), long)],
    )];
    let mut delete = fails(on(3), 6, 1);
    delete.event = tombstone::page(6, Default::default());
    let kept: Vec<Letter> = vec![
        fails(on(1), 1, 1).counting(9).letter(LEDGER, 2),
        Letter {
            again: Some(Timestamp::constant(7, 5)),
            ..fails(on(1), 0, 7).letter(WALLET, 3)
        },
        what_if.letter(LEDGER, 5),
        delete.letter(WALLET, 7),
        fails(on(4), 0, 1).letter(LEDGER, 9),
    ];
    let mut conn = shipped_to(path, BEFORE_LETTERS_BEHIND).await;
    let sql = "INSERT INTO positions (domain, edition, root, next, handler) \
               VALUES (?, ?, ?, ?, CAST(? AS TEXT))";
    put_row(&mut conn, sql, on(1), 1, LEDGER.into()).await;
    let packed = |failure: &LetterFailure| failure.reasons.items[0].encode_to_vec();
    let when = |failure: &LetterFailure| prost_types::Timestamp::of(failure.at).encode_to_vec();
    for letter in &kept {
        let stream = angzarr_ports::StreamRef::try_from(&letter.stream).unwrap();
        let sql = "INSERT INTO dead_letters (id, handler, handler_kind, domain, edition, root, \
                   event, failures, first_at, first_why_kind, first_why, latest_at, \
                   latest_why_kind, latest_why, counts, passing_at) \
                   VALUES (?, ?, ?, ?, ?, ?, ?, 3, ?, 'reason', ?, ?, 'reason', ?, ?, ?)";
        let again = letter.again.map(|again| again.as_nanosecond());
        sqlx::query(sql)
            .bind(letter.id.0 as i64)
            .bind(letter.handler.clone())
            .bind(i32::from(letter.handler_kind))
            .bind(stream.aggregate.to_string())
            .bind(stream.edition.unwrap_or_default().to_string())
            .bind(stream.root.as_bytes().to_vec())
            .bind(letter.event.encode_to_vec())
            .bind(when(&letter.failure))
            .bind(packed(&letter.failure))
            .bind(when(&letter.failure))
            .bind(packed(&letter.failure))
            .bind(letter.counts)
            .bind(again.map(|nanos| nanos as i64))
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let gone = "DELETE FROM dead_letters WHERE id = 9";
    sqlx::query(gone).execute(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    kept[..4].to_vec()
}

/// Every dead letter of `store`, those that rest and those that are given again, by id.
async fn both_kinds(store: &crate::SqliteStore) -> Vec<angzarr_ports::Letter> {
    use angzarr_ports::DeadLetterStore;
    let given = store.letters_given_again(None, None, None, 9).await;
    let mut both = angzarr_ports::contract::every_letter(store).await;
    both.extend(given.unwrap());
    both.sort_by_key(|one| one.id);
    both
}

/// Why (BUS-STUCK-008): an operator holds a dead letter by its id, and each still says
/// what is unhandled. So an upgrade that makes the table anew leaves each as it was,
/// holding its handler up, and gives no id again, not that of one which is gone.
#[tokio::test]
async fn an_upgrade_keeps_each_dead_letter_and_gives_no_id_again() {
    use angzarr_ports::contract::{every_letter, fails, main_stream, put, put_failure};
    use angzarr_ports::PositionKey;
    let path = database();
    let kept = with_letters_of_each_kind(&path).await;
    let store = crate::test_database::open(&path).await.unwrap();
    assert_eq!(both_kinds(&store).await, kept);
    let one_more = fails(main_stream("order", 5), 0, 1).counting(2);
    let written = put_failure(&store, LEDGER, &one_more).await.unwrap();
    assert!(written.suspended, "the first one counts on");
    let ids = every_letter(&store)
        .await
        .iter()
        .map(|one| one.id.0)
        .collect::<Vec<_>>();
    assert_eq!(ids, [2, 5, 7, 10]);
    let first = PositionKey {
        handler: LEDGER,
        stream: main_stream("order", 1),
    };
    put(&store, first, 2).await.unwrap();
    assert_eq!(both_kinds(&store).await[..3], kept[1..]);
}

/// Why: a power cut may come at any statement of a migration. This one drops the table
/// that the dead letters were in: a store that it was cut off in has them there still,
/// and the next open brings it up to date.
#[tokio::test]
async fn an_upgrade_cut_off_leaves_the_dead_letters_where_they_were() {
    use sqlx::{ConnectOptions, Connection};
    let path = database();
    let kept = with_letters_of_each_kind(&path).await;
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(&path);
    let made = "SELECT type || name || ifnull(sql, '') FROM sqlite_master \
                UNION ALL SELECT name || seq FROM sqlite_sequence ORDER BY 1";
    let schema = async || -> Vec<String> {
        let mut conn = options.clone().connect().await.unwrap();
        let made = sqlx::query_scalar(made).fetch_all(&mut conn).await.unwrap();
        conn.close().await.unwrap();
        made
    };
    let before = schema().await;
    let whole = (crate::sqlite::MIGRATOR.iter())
        .find(|m| m.version == 28)
        .unwrap();
    let ends: Vec<usize> = (whole.sql.as_str().match_indices(";\n"))
        .map(|(at, _)| at + 2)
        .collect();
    assert!(ends.len() > 10, "its statements: {ends:?}");
    for end in ends {
        let cut_off = format!("{}SELECT cut_off_here();", &whole.sql.as_str()[..end]);
        let cut_off = sqlx::migrate::Migration {
            sql: sqlx::SqlSafeStr::into_sql_str(sqlx::AssertSqlSafe(cut_off)),
            ..whole.clone()
        };
        let set = (crate::sqlite::MIGRATOR.iter())
            .filter(|m| m.version < 28)
            .cloned();
        let set = sqlx::migrate::Migrator {
            migrations: std::borrow::Cow::Owned(set.chain([cut_off]).collect()),
            ..sqlx::migrate::Migrator::DEFAULT
        };
        let mut conn = options.clone().connect().await.unwrap();
        let answer = super::run_to(&mut conn, None, &set, 28).await;
        assert!(answer.is_err(), "cut off at {end}");
        conn.close().await.unwrap();
        assert_eq!(schema().await, before, "cut off at {end}");
    }
    let store = crate::test_database::open(&path).await.unwrap();
    assert_eq!(both_kinds(&store).await, kept);
}

/// Why: an upgrade holds the write lock, so its cost is the time no command
/// is taken. A search of the events, or the positions, by aggregate alone
/// for each suspension reads the whole aggregate each time: seconds for a
/// hundred suspensions of a large one. The step starts from the editions'
/// streams, each read once whatever is suspended, the events by the index
/// that holds the editions' alone.
#[tokio::test]
async fn an_upgrade_reads_the_edition_streams_once_whatever_is_suspended() {
    use sqlx::Row;
    let path = database();
    let mut conn = shipped_to(&path, 19).await;
    let made = (crate::sqlite::MIGRATOR.iter()).find(|m| m.version == 20);
    let sql = made.unwrap().sql.as_str();
    let statement = |start: &str| {
        let from = &sql[sql.find(start).unwrap()..];
        from[..from.find(';').unwrap()].to_string()
    };
    let table = statement("CREATE TABLE runtime_state_by_edition");
    sqlx::query(sqlx::AssertSqlSafe(table))
        .execute(&mut conn)
        .await
        .unwrap();
    let step = statement("INSERT INTO runtime_state_by_edition");
    let explain = format!("EXPLAIN QUERY PLAN {step}");
    let rows = sqlx::query(sqlx::AssertSqlSafe(explain))
        .fetch_all(&mut conn)
        .await
        .unwrap();
    let plan: Vec<String> = rows.iter().map(|row| row.get("detail")).collect();
    let by_aggregate = plan.iter().any(|step| step.ends_with("(domain=?)"));
    assert!(!by_aggregate, "an aggregate read per suspension: {plan:#?}");
    let events: Vec<_> = plan.iter().filter(|s| s.contains(" events")).collect();
    let by_index = |step: &&String| step.contains("events_of_editions");
    assert!(events.iter().all(by_index), "main's events read: {plan:#?}");
}

/// The pinned checksum of `name`, which must be pinned.
fn pinned(name: &str) -> &'static str {
    let found = PINNED.iter().find(|(pinned, _)| *pinned == name);
    found.map(|(_, checksum)| *checksum).unwrap()
}

/// Why: an open compares a store's tables with [`crate::schema`]'s, so a
/// migration that adds one and leaves it out there would leave a change to it
/// unseen, and one that drops one would refuse every store.
#[tokio::test]
async fn the_schemas_names_are_what_the_migrations_make() {
    use crate::schema::{RULES, TABLES};
    let path = database();
    let mut conn = shipped_to(&path, PINNED.len() as u64).await;
    let names = "SELECT name FROM sqlite_master WHERE type = ? AND name NOT LIKE 'sqlite%' \
                 AND name <> '_sqlx_migrations' ORDER BY name";
    let mut made = Vec::new();
    for kind in ["table", "index", "trigger"] {
        let named = sqlx::query_scalar::<_, String>(names).bind(kind);
        made.push(named.fetch_all(&mut conn).await.unwrap());
    }
    let mut rules = made.split_off(1).concat();
    rules.sort();
    assert_eq!(made[0], TABLES.map(|(table, _)| table));
    assert_eq!(rules, RULES);
}

/// Every file in the directory of `path`, by name, with its bytes.
fn directory_of(path: &std::path::Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    let dir = path.parent().unwrap();
    let entries = file_system::Fs::read_dir(&crate::test_database::real(), dir).unwrap();
    (entries.into_iter())
        .map(|entry| entry.name)
        .map(|name| {
            let bytes = crate::test_database::read(&dir.join(&name));
            (name.to_string_lossy().into_owned(), bytes)
        })
        .collect()
}

/// Why (STORE-OPEN-002, C-1194): a store that is refused is left as it was,
/// and so is its directory: a platform that starts the application again and
/// again would otherwise fill the disk with a copy at each start, and the
/// release that can open the store would find a file that this one changed.
/// Whichever way it is opened, whatever journal it is in, and whether it is
/// found unfit at once or only once it is brought up to date.
#[tokio::test]
async fn a_refused_store_and_its_directory_stay_as_they_were() {
    use sqlx::Connection;
    let current = PINNED.len() as u64;
    let event = "INSERT INTO events (domain, edition, root, sequence, page) \
                 VALUES ('order', '', x'01010101010101010101010101010101', 0, x'00')";
    let unrecognised = "angzarr-ports-store-wire-unrecognised";
    let newer = "angzarr-ports-store-wire-newer-than-build";
    for (level, unfit, why) in [
        (8, event, unrecognised),
        (12, "DROP TRIGGER events_wire_newest", unrecognised),
        (current, "DROP TRIGGER events_wire_newest", unrecognised),
        (current, "UPDATE wire_stamp SET newest = 2", newer),
        (12, "DELETE FROM wire_stamp", unrecognised),
        (current, "DELETE FROM wire_stamp", unrecognised),
    ] {
        for journal in ["PRAGMA journal_mode = WAL", "PRAGMA journal_mode = DELETE"] {
            let path = database();
            let mut conn = shipped_to(&path, level).await;
            for made in [unfit, journal] {
                sqlx::query(made).execute(&mut conn).await.unwrap();
            }
            conn.close().await.unwrap();
            let before = directory_of(&path);
            let refused = crate::test_database::open(&path).await.map(drop);
            let code = refused.as_ref().map_err(angzarr_ports::StoreError::code);
            assert_eq!(code, Err(why), "{unfit}, {journal}, from {level}");
            assert_eq!(names(&before), names(&directory_of(&path)), "{unfit}");
            assert!(before == directory_of(&path), "{unfit}, {journal}, {level}");
            let read = crate::test_database::open_existing(&path).await.map(drop);
            assert_eq!(read, refused, "{unfit}, {journal}, from {level}");
            let after = read_of(&path);
            assert_eq!(names(&before), names(&after), "{unfit}, read");
            assert!(before == after, "{unfit}, {journal}, {level}, read");
        }
    }
}

/// Why (STORE-OPEN-002, C-1194): a backup that its host wants and that cannot be
/// made refuses the store as any fault does. Moved to another journal first, a
/// file could be opened no more where that journal cannot be held.
#[tokio::test]
async fn a_store_that_cannot_be_backed_up_stays_as_it_was() {
    use crate::connect::{to_read, to_write, Backup, Settings};
    use crate::test_database::{real, settings};
    use sqlx::Connection;
    for journal in ["PRAGMA journal_mode = WAL", "PRAGMA journal_mode = DELETE"] {
        let path = database();
        let mut conn = shipped_to(&path, 12).await;
        sqlx::query(journal).execute(&mut conn).await.unwrap();
        conn.close().await.unwrap();
        let before = directory_of(&path);
        let settings = Settings {
            backups: Backup::Into(path.with_file_name("missing")),
            ..settings()
        };
        let written = to_write(&path, &settings).await.map(drop);
        let code = written.as_ref().map_err(angzarr_ports::StoreError::code);
        assert_eq!(code, Err("angzarr-ports-store-backup-uncreatable"));
        assert_eq!(names(&before), names(&directory_of(&path)), "{journal}");
        assert!(before == directory_of(&path), "{journal}");
        let read = to_read(&real(), &path, &settings).await.map(drop);
        let code = read.as_ref().map_err(angzarr_ports::StoreError::code);
        assert_eq!(code, Err("angzarr-ports-store-backup-uncreatable"));
        assert!(before == read_of(&path), "{journal}, read");
    }
}

/// Why (STORE-OPEN-002): a store in no WAL cannot be migrated while another
/// process reads it, and a platform that starts the application again and again
/// meanwhile would fill the disk with a whole copy at each start. A migration
/// that is not made needs no copy; the one that is keeps its.
#[tokio::test]
async fn a_migration_that_a_reader_holds_up_keeps_no_backup() {
    use crate::connect::{to_read, to_write, Settings};
    use crate::test_database::{real, settings};
    use sqlx::Connection;
    let path = database();
    let mut conn = shipped_to(&path, 12).await;
    let journal = "PRAGMA journal_mode = DELETE";
    sqlx::query(journal).execute(&mut conn).await.unwrap();
    let before = directory_of(&path);
    let mut reader = conn.begin().await.unwrap();
    crate::probe::ledger(&mut reader).await.unwrap();
    let settings = Settings {
        busy_timeout: SignedDuration::from_millis(50),
        ..settings()
    };
    for start in 0..2 {
        let written = to_write(&path, &settings).await.map(drop);
        let read = to_read(&real(), &path, &settings).await.map(drop);
        for held_up in [written, read] {
            let code = held_up.as_ref().map_err(StoreError::code);
            assert_eq!(code, Err("angzarr-ports-store-unavailable"), "{start}");
        }
        assert_eq!(names(&before), names(&directory_of(&path)), "{start}");
        assert!(before == directory_of(&path), "{start}");
    }
    reader.rollback().await.unwrap();
    conn.close().await.unwrap();
    let opened = crate::test_database::open(&path).await.unwrap();
    opened.close().await.unwrap();
    let after = directory_of(&path);
    let backups = after.keys().filter(|name| name.contains(".pre-12-"));
    assert_eq!(backups.count(), 1, "{:?}", names(&after));
}

/// Why: a failure does not always say that nothing was committed, by this
/// process or by one that took the lock after it. The copy is then the store as
/// it was, which nothing else holds any more.
#[tokio::test]
async fn a_backup_of_a_store_that_has_moved_on_stays() {
    use sqlx::Connection;
    let path = database();
    let mut conn = shipped_to(&path, 12).await;
    let before = super::ledger(&mut conn).await.unwrap();
    let dest = path.with_file_name("kept");
    let fs: Arc<dyn Fs> = Arc::new(crate::test_database::real());
    let made = vacuum_into(&mut conn, &fs, &dest).await.unwrap();
    super::run_to(&mut conn, None, &crate::sqlite::MIGRATOR, 13)
        .await
        .unwrap();
    super::unneeded(&mut conn, &made, &before).await;
    drop(made);
    assert!(exists(&dest), "the only copy of level 12");
    let now = super::ledger(&mut conn).await.unwrap();
    let dest = path.with_file_name("needless");
    let made = vacuum_into(&mut conn, &fs, &dest).await.unwrap();
    super::unneeded(&mut conn, &made, &now).await;
    drop(made);
    assert!(!exists(&dest), "a copy of what the store still is");
    conn.close().await.unwrap();
}

/// Why (STORE-FORMAT-001): a store whose ledger or stamp has a column of another
/// name is of a form that this build cannot ask, and no later try finds it any
/// better. Told that the store is away, a platform would try for ever.
#[tokio::test]
async fn a_store_whose_ledger_or_stamp_names_its_columns_anew_has_changed_its_format() {
    use sqlx::ConnectOptions;
    for renamed in [
        "ALTER TABLE _sqlx_migrations RENAME COLUMN version TO number",
        "ALTER TABLE _sqlx_migrations RENAME COLUMN checksum TO hash",
        "ALTER TABLE wire_stamp RENAME COLUMN oldest TO first",
        "ALTER TABLE wire_stamp RENAME COLUMN newest TO latest",
    ] {
        let path = database();
        let store = crate::test_database::open(&path).await.unwrap();
        store.close().await.unwrap();
        let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&path)
            .connect()
            .await
            .unwrap();
        sqlx::query(renamed).execute(&mut conn).await.unwrap();
        let written = crate::test_database::open(&path).await.map(drop);
        let read = crate::test_database::open_existing(&path).await.map(drop);
        let changed = || Err(StoreError::FormatChanged);
        assert_eq!([written, read], [changed(), changed()], "{renamed}");
    }
}

/// [`directory_of`] a store opened to read: without the empty log that SQLite
/// keeps beside a file in WAL that a connection which may not write it was the
/// last to close.
fn read_of(path: &std::path::Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    let mut after = directory_of(path);
    after.retain(|name, _| !name.ends_with("-shm"));
    after.retain(|name, log| !(name.ends_with("-wal") && log.is_empty()));
    after
}

/// The names in a directory's `files`.
fn names(files: &std::collections::BTreeMap<String, Vec<u8>>) -> Vec<&String> {
    files.keys().collect()
}

/// What an open that was dropped after `polls` polls of it left beside the store
/// at `path`: the level that the store is at, and how many backups. `None` once it opened.
async fn left_by_an_open_dropped_after(
    path: &std::path::Path,
    polls: usize,
) -> Option<(u64, usize)> {
    use std::future::Future as _;
    use std::task::Poll;
    let settings = crate::test_database::settings();
    let fs = backs_up_on(&settings);
    let mut open = Box::pin(crate::connect::to_write(path, &settings));
    let mut polled = 0;
    let opened = std::future::poll_fn(|cx| {
        polled += 1;
        match open.as_mut().poll(cx) {
            Poll::Ready(opened) => Poll::Ready(Some(opened)),
            Poll::Pending if polled == polls => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    });
    if let Some(opened) = opened.await {
        opened.unwrap().close().await;
        return None;
    }
    drop(open);
    drop(settings);
    Some(left_beside(path, fs).await)
}

/// The filesystem that `settings` back a store up on, not held.
fn backs_up_on(settings: &crate::connect::Settings) -> Weak<dyn Fs> {
    Arc::downgrade(&settings.backer.as_ref().unwrap().fs)
}

/// The level that the store at `path` is at, and how many backups are beside it,
/// once the open that was dropped, which backs up on `fs`, is done with both.
async fn left_beside(path: &std::path::Path, fs: Weak<dyn Fs>) -> (u64, usize) {
    use sqlx::Connection;
    // SQLite's threads end what they were sent, and hold the filesystem while
    // a backup is theirs to remove.
    let ended = async {
        while fs.strong_count() > 0 {
            tokio::task::yield_now().await;
        }
    };
    let ended = tokio::time::timeout(Duration::from_secs(10), ended).await;
    ended.expect("the copy is let go of");
    // Under the lock: a commit that was sent has ended.
    let mut conn = connected(path).await;
    let mut tx = conn.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let ledger = super::ledger(&mut tx).await.unwrap();
    tx.rollback().await.unwrap();
    conn.close().await.unwrap();
    // Their names alone: a connection that closes takes its log with it.
    let left = (crate::test_database::real().read_dir(path.parent().unwrap())).unwrap();
    let names = left.iter().map(|entry| entry.name.to_string_lossy());
    let backups = names.filter(|name| name.contains(".pre-12-"));
    (ledger.last().unwrap().version, backups.count())
}

/// A connection to the database at `path`.
async fn connected(path: &std::path::Path) -> sqlx::SqliteConnection {
    use sqlx::ConnectOptions;
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(path);
    options.connect().await.unwrap()
}

/// Why (STORE-OPEN-002): a host that stops drops the open that is under way, and
/// a platform that starts it again and again would fill the disk with a whole
/// copy at each start. Dropped at each of its waits in turn, SQLite's thread in
/// the middle of what it was sent: a store that is as it was has no copy beside
/// it.
#[tokio::test]
async fn an_open_that_is_dropped_leaves_no_backup_that_nothing_needs() {
    use sqlx::Connection;
    let mut path = database();
    shipped_to(&path, 12).await.close().await.unwrap();
    let mut as_it_was = 0;
    for polls in 1.. {
        match left_by_an_open_dropped_after(&path, polls).await {
            None => break,
            Some((12, backups)) => {
                assert_eq!(backups, 0, "dropped after {polls} polls");
                as_it_was += 1;
            }
            // As the next test has it.
            Some((level, backups)) => {
                assert_eq!(backups, 1, "at {level}, dropped after {polls} polls");
                path = database();
                shipped_to(&path, 12).await.close().await.unwrap();
            }
        }
    }
    assert!(as_it_was > 0, "dropped before its commit");
}

/// Why (STORE-OPEN-002): SQLite ends a commit that it was sent, though the open
/// that sent it is dropped. The copy is then the only one of the store as it was.
/// The commit is held by SQLite's commit hook, which it calls from within a `COMMIT`
/// of something written, and at no other time. Not by a reader whom nobody else is let
/// in beside: a store in no WAL refuses one now and then before its commit too, its
/// rolled-back journal taken for one left by a crash.
#[tokio::test]
async fn an_open_that_is_dropped_in_its_commit_leaves_the_backup() {
    use sqlx::Connection;
    let path = database();
    shipped_to(&path, 12).await.close().await.unwrap();
    let settings = crate::connect::Settings {
        connections: 1,
        ..crate::test_database::settings()
    };
    let fs = backs_up_on(&settings);
    let connections = crate::connect::file(
        super::writing_options(&path, true, &settings),
        settings.backups.of(&path, settings.backer.as_ref()),
        &settings,
    );
    let connections = connections.await.unwrap();
    let (inside, mut reached) = tokio::sync::mpsc::unbounded_channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let mut conn = connections.taken().await.unwrap();
    let mut handle = conn.lock_handle().await.unwrap();
    handle.set_commit_hook(move || inside.send(()).is_ok() && released.recv().is_ok());
    drop(handle);
    drop(conn);
    let open = tokio::spawn(async move {
        let opened = super::opened_over(connections, &crate::sqlite::MIGRATOR, &settings);
        opened.await.map(drop)
    });
    let committing = tokio::time::timeout(Duration::from_secs(10), reached.recv()).await;
    committing
        .expect("no hang")
        .expect("it is inside its commit");
    open.abort();
    assert!(open.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    let latest = PINNED.len() as u64;
    assert_eq!(left_beside(&path, fs).await, (latest, 1));
}

/// Whether the file at `path` is judged [`fit`](super::fit), another process's
/// `writer` committing just as SQLite is at the `at`th moment of it, on its own
/// thread, `steps` of its instructions after the one before; none, the judging ended before.
async fn judged_as_it_commits(
    path: &std::path::Path,
    writer: sqlx::Transaction<'_, sqlx::Sqlite>,
    (at, steps): (usize, i32),
) -> Option<Result<bool, StoreError>> {
    use sqlx::Connection;
    let mut conn = connected(path).await;
    let (there, reached) = tokio::sync::oneshot::channel();
    let (go_on, committed) = std::sync::mpsc::channel::<()>();
    let (mut there, mut left) = (Some(there), at);
    let mut handle = conn.lock_handle().await.unwrap();
    handle.set_progress_handler(steps, move || {
        if left > 0 {
            left -= 1;
        } else if let Some(there) = there.take() {
            there.send(()).unwrap();
            committed.recv().unwrap();
        }
        true
    });
    drop(handle);
    let judged = async {
        let settings = crate::test_database::settings();
        let judged = super::fit(&mut conn, &crate::sqlite::MIGRATOR, &settings).await;
        conn.lock_handle().await.unwrap().remove_progress_handler();
        judged
    };
    let commits = async {
        reached.await.ok()?;
        writer.commit().await.unwrap();
        go_on.send(()).unwrap();
        Some(())
    };
    let (judged, met) = tokio::join!(judged, commits);
    conn.close().await.unwrap();
    met.map(|()| judged)
}

/// Why (STORE-OPEN-002): two processes open one file, and one migrates it while the
/// other judges it. The one that judges sees the file as it was or as it is after,
/// whichever moment the commit falls on: a ledger from before beside tables from
/// after would have it say that the file is not angzarr's, and its host would take
/// a sound store for a lost one.
#[tokio::test]
async fn a_store_migrated_while_it_is_judged_is_never_taken_for_anothers() {
    use sqlx::Connection;
    let latest = PINNED.len() as u64;
    let newer = StoreError::NewerThanBuild {
        applied: 9999,
        build: latest,
    };
    // From nothing by another process of this build, and by one of a newer.
    let cases = [
        (0, 1, Ok(false), Ok(true)),
        (latest, 40, Ok(true), Err(newer)),
    ];
    for (level, steps, before, after) in cases {
        let mut found = Vec::new();
        for at in 0.. {
            let path = database();
            let mut writer = shipped_to(&path, level).await;
            let mut tx = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
            match level {
                0 => migrated_here(&mut tx).await,
                _ => migrated_by_a_newer_build(&mut tx).await,
            }
            let Some(judged) = judged_as_it_commits(&path, tx, (at, steps)).await else {
                break;
            };
            found.push(judged);
        }
        let neither = (found.iter().enumerate())
            .filter(|(_, judged)| **judged != before && **judged != after)
            .collect::<Vec<_>>();
        assert_eq!(neither, [], "from {level}, by the moment of the commit");
        // Else no moment was one of the judging's.
        assert!(found.contains(&before) && found.contains(&after));
    }
}

/// The new store that `conn` writes brought up to date, as an open does.
async fn migrated_here(conn: &mut sqlx::SqliteConnection) {
    let latest = PINNED.len() as u64;
    let all: Vec<u64> = (1..=latest).collect();
    let migrated = super::brought_up(conn, &crate::sqlite::MIGRATOR, &all, latest);
    migrated.await.unwrap();
}

/// The store that `conn` writes brought to a form of a later release.
async fn migrated_by_a_newer_build(conn: &mut sqlx::SqliteConnection) {
    for statement in [
        "ALTER TABLE events ADD COLUMN newer",
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
         VALUES (9999, 'from a newer build', TRUE, x'00', 0)",
    ] {
        sqlx::query(statement).execute(&mut *conn).await.unwrap();
    }
}

/// Why: a run asks for the versions that were planned for its own migrations, and an undo
/// too. One that they do not have must be refused under its number, never end the program
/// in the middle of a write.
#[tokio::test]
async fn a_version_that_the_migrations_do_not_have_is_refused() {
    let migrator = &crate::sqlite::MIGRATOR;
    let none = super::latest(&super::build(migrator)) + 1;
    let connections = crate::connections::SqliteConnections::in_memory(
        sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap(),
    );
    let mut conn = connections.taken().await.unwrap();
    assert_eq!(
        super::brought_up(&mut conn, migrator, &[none], 0).await,
        Err(StoreError::MigrationUnknown { version: none })
    );
    assert_eq!(
        super::down(migrator, none).map(|down| down.version),
        Err(StoreError::MigrationIrreversible { version: none })
    );
}
