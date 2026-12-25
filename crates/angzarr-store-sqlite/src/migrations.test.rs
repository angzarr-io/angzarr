//! The adapter's own parts of migrating: sqlx's ledger's time read back,
//! a backup's name, and a backup that fails leaving nothing.

use std::time::Duration;

use super::{backup_path, installed_on, utc_stamp, vacuum_into};
use crate::test_database::{database, exists, write};
use angzarr_ports::{StoreError, UnixTime};

/// Why: the ledger's `installed_on` is SQLite's `CURRENT_TIMESTAMP`, UTC
/// with a space for the `T`; it reads as that second, before the epoch
/// included.
#[test]
fn sqlites_timestamp_reads_as_utc_seconds() {
    let seconds = |text| installed_on(1, text).unwrap().seconds;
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
    let at = UnixTime::from_since_epoch(Duration::from_millis(1_793_483_107_042));
    assert_eq!(utc_stamp(at), "20261031T214507.042Z");
    assert_eq!(
        utc_stamp(UnixTime::from_since_epoch(Duration::from_secs(951_825_600))),
        "20000229T120000.000Z"
    );
    assert_eq!(utc_stamp(UnixTime::EPOCH), "19700101T000000.000Z");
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
    let fs = Recording::over(std::sync::Arc::new(crate::test_database::real()));
    let copied = vacuum_into(&mut conn, &fs, &dest).await;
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
    let rooted = file_system::Rooted::temp().unwrap();
    let source = database();
    drop(crate::test_database::open(&source).await.unwrap());
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&source)
        .read_only(true)
        .connect()
        .await
        .unwrap();
    let dest = std::path::Path::new("/backups-are-here.db");
    let copied = vacuum_into(&mut conn, &rooted, dest).await;
    conn.close().await.unwrap();
    assert_eq!(copied, Ok(()));
    let real = file_system::Fs::real_path(&rooted, dest).unwrap();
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
        .await,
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

/// A run to a version below the backfill's migration runs no backfill,
/// whose table is not there yet.
#[tokio::test]
async fn a_run_below_the_backfills_migration_runs_no_backfill() {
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
/// (`angzarr-ports-store-migration-changed`). A change to the schema is a
/// new migration after the last one, pinned here as it is added.
const PINNED: [(&str, &str); 21] = [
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
/// (`angzarr-ports-store-migration-changed`): a consumer's live stores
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

/// The highest migration of the builds before the outbox's trigger
/// column (migration 0012).
const BEFORE_THE_TRIGGER: u64 = 11;

/// Why: a database a shipped build made, its ledger holding the shipped
/// migrations' checksums, must open with this build and take the
/// migrations that came after its own, keeping what it holds. A shipped
/// migration rewritten in place fails it: the rows a shipped build wrote
/// no longer fit the schema, or the open is refused
/// (`angzarr-ports-store-migration-changed`). Entries owed before 0012
/// stay owed, in their order, each with no trigger on record (the empty
/// EventRef), and an entry written after keeps its own.
#[tokio::test]
async fn a_database_the_shipped_migrations_made_opens_and_keeps_its_owed_entries() {
    use angzarr_ports::contract::entry;
    use angzarr_ports::{Outbox, OutboxEntry, Write};
    use prost::Message;
    use sqlx::Connection;
    let path = database();
    let mut conn = shipped_to(&path, BEFORE_THE_TRIGGER).await;
    let owed = [entry(3, "a", 1), entry(1, "b", 2)];
    for (sequence, owed) in owed.iter().enumerate() {
        sqlx::query(
            "INSERT INTO outbox (id, domain, stream_edition, root, sequence, place, origin, \
             message, edition) VALUES (?, '', '', x'', ?, 0, ?, ?, NULL)",
        )
        .bind(owed.id.as_bytes().to_vec())
        .bind(i64::try_from(sequence).unwrap())
        .bind(&owed.origin)
        .bind(owed.message.encode_to_vec())
        .execute(&mut conn)
        .await
        .unwrap();
    }
    conn.close().await.unwrap();
    let store = crate::test_database::open(&path).await.unwrap();
    let ledger = angzarr_ports::Migrations::applied(&store).await.unwrap();
    let levels: Vec<u64> = ledger.iter().map(|r| r.version).collect();
    assert_eq!(levels, (1..=PINNED.len() as u64).collect::<Vec<_>>());
    let untriggered = owed.clone().map(|owed| OutboxEntry {
        trigger: Default::default(),
        ..owed
    });
    assert_eq!(store.pending(10).await, Ok(untriggered.to_vec()));
    let written = entry(5, "a", 3);
    let write = Write {
        outbox: std::slice::from_ref(&written),
        ..Write::by("a")
    };
    angzarr_ports::EventStore::write(&store, write)
        .await
        .unwrap();
    let pending = store.pending(10).await.unwrap();
    assert!(pending.contains(&written), "its trigger kept: {pending:?}");
}

/// The last migration before the dead letters' ids (migration 0014).
const BEFORE_LETTER_IDS: u64 = 13;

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

/// Why: letters a shipped build kept, before a letter had an id (migration
/// 0014), are what an operator must clear to lift a halt (decision
/// 14.165): they survive 0014, each given an id in its key's order, read
/// back whole and recorded against, and a letter kept after is given the
/// next id. A 0014 that dropped them, or numbered none, would leave a
/// halted handler with nothing to clear.
#[tokio::test]
async fn letters_the_shipped_migrations_kept_survive_and_are_given_ids() {
    use angzarr_ports::contract::dead_letter;
    use angzarr_ports::{
        DeadLetterAt, DeadLetterStore, LetterId, Replay, ReplayOutcome, StreamRef, Write,
    };
    use prost::Message;
    use sqlx::Connection;
    let path = database();
    let mut conn = shipped_to(&path, BEFORE_LETTER_IDS).await;
    let s = StreamRef::main("order", angzarr_ports::Uuid::from_bytes([1; 16]));
    let letters = [
        dead_letter(s, DeadLetterAt::Sequence(2), "summary", 1),
        dead_letter(s, DeadLetterAt::Sequence(1), "summary", 2),
    ];
    for letter in &letters {
        let DeadLetterAt::Sequence(at) = letter.at else {
            unreachable!()
        };
        sqlx::query(
            "INSERT INTO dead_letters (domain, edition, root, at_kind, at, component, letter) \
             VALUES ('order', '', ?, 0, ?, 'summary', ?)",
        )
        .bind(s.root.as_bytes().to_vec())
        .bind(at.to_be_bytes().to_vec())
        .bind(letter.letter.encode_to_vec())
        .execute(&mut conn)
        .await
        .unwrap();
    }
    conn.close().await.unwrap();
    let store = crate::test_database::open(&path).await.unwrap();
    let kept = store.kept_letters(None, 10).await.unwrap();
    let ids: Vec<LetterId> = kept.iter().map(|kept| kept.id).collect();
    assert_eq!(ids, [LetterId(1), LetterId(2)], "numbered in key order");
    assert_eq!(kept[0].letter, letters[1], "the letter at 1 first, whole");
    assert_eq!(kept[1].letter, letters[0]);
    let replay = Replay {
        replayed_at: prost_types::Timestamp::default(),
        outcome: ReplayOutcome::Applied,
        outcome_at: None,
        why: None,
        held_by: None,
        preview: None,
        warnings: Vec::new(),
    };
    assert_eq!(store.record_replay(LetterId(2), &replay).await, Ok(true));
    let after = dead_letter(s, DeadLetterAt::Sequence(3), "summary", 3);
    let write = Write {
        dead_letters: std::slice::from_ref(&after),
        ..Write::by("summary")
    };
    angzarr_ports::EventStore::write(&store, write)
        .await
        .unwrap();
    let kept = store.kept_letters(Some(LetterId(1)), 10).await.unwrap();
    assert_eq!(kept[0].replays, [replay], "recorded against the old letter");
    assert_eq!(kept[1].id, LetterId(3), "the next id");
}

/// The levels of the stores that consumers' builds, and the branches they
/// may pin, may have made: the first four from before a letter could park a
/// stream (migration 0016), the newest the last before a position says what
/// its handler waits on.
const UNMARKED_LEVELS: [u64; 8] = [12, 13, 14, 15, 16, 17, 18, 19];

/// The handler the stores [`seeded`] makes are of, and one that parks
/// nothing.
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
/// level keeps one.
async fn put_letter(
    conn: &mut sqlx::SqliteConnection,
    handler: &str,
    s: angzarr_ports::StreamRef<'_>,
    at: u64,
) {
    use angzarr_ports::contract::dead_letter;
    use angzarr_ports::DeadLetterAt;
    use prost::Message;
    let letter = dead_letter(s, DeadLetterAt::Sequence(at), handler, 1);
    sqlx::query(
        "INSERT INTO dead_letters (domain, edition, root, at_kind, at, component, letter) \
         VALUES (?, ?, ?, 0, ?, ?, ?)",
    )
    .bind(s.aggregate.to_string())
    .bind(s.edition.unwrap_or_default().to_string())
    .bind(s.root.as_bytes().to_vec())
    .bind(at.to_be_bytes().to_vec())
    .bind(handler.to_string())
    .bind(letter.letter.encode_to_vec())
    .execute(conn)
    .await
    .unwrap();
}

/// A store at `path` as a build of `level` left it: stream 1's two events,
/// both handlers' positions on it, and the letters the ledger keeps, of ids
/// 1 to 4: two about stream 1, the first at its position there, which is
/// how a build before migration 0016 held it; one about stream 2, where it
/// has no position; and one about stream 3. From 0016 on the first three
/// park their streams.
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
    conn.close().await.unwrap();
}

/// Why: a stream parked before positions said what their handlers wait on
/// has only its letters to say so, and once the last is gone nothing does:
/// an upgraded store that did not mark it would lose it at that moment.
/// Each stream a letter parks is marked, once, one with no position
/// included; a letter that parks nothing marks nothing; and from there the
/// letters' leaving works as on a new store: the mark stands while one is
/// left, and the stream is unfinished when none is.
#[tokio::test]
async fn a_store_with_parks_is_upgraded_with_its_marks() {
    use angzarr_ports::{DeadLetterStore, LetterId, Position, PositionStore, Waiting};
    let waits = |next, waiting| Position {
        next,
        waiting: Some(waiting),
    };
    let parked = Waiting::Failed("dead-lettered".to_string());
    for level in UNMARKED_LEVELS.into_iter().filter(|level| *level >= 16) {
        let path = database();
        seeded(&path, level).await;
        let store = crate::test_database::open(&path).await.unwrap();
        let (first, second) = (root("order", 1), root("order", 2));
        let (cover, ids) = (first.to_cover(), vec![LetterId(1), LetterId(2)]);
        assert_eq!(
            store.waiting(LEDGER).await,
            Ok(vec![
                (cover.clone(), waits(1, parked.clone()), ids),
                (
                    second.to_cover(),
                    waits(0, parked.clone()),
                    vec![LetterId(3)]
                ),
            ]),
            "from {level}"
        );
        assert_eq!(store.waiting(WALLET).await, Ok(vec![]), "from {level}");
        let letters = store.dead_letters(first).await.unwrap();
        for (letter, left, waiting) in [
            (&letters[0], vec![LetterId(2)], parked.clone()),
            (&letters[1], vec![], Waiting::Unfinished),
        ] {
            let removed = [letter.key().unwrap()];
            store.remove_dead_letters(&removed).await.unwrap();
            let listed = store.waiting(LEDGER).await.unwrap();
            assert_eq!(listed[0], (cover.clone(), waits(1, waiting), left));
        }
        store.drain_dead_letters(second).await.unwrap();
        let listed = store.waiting(LEDGER).await.unwrap();
        let drained = (second.to_cover(), waits(0, Waiting::Unfinished), vec![]);
        assert_eq!(listed[1], drained, "from {level}");
    }
}

/// Why: a consumer's store is its history, and a schema change that lost or
/// moved any of it could not be taken back. From each level a consumer's
/// build made, the events, both handlers' positions and every letter read
/// back as they were, and the ledger is this build's.
#[tokio::test]
async fn a_populated_store_of_every_consumers_level_keeps_its_history() {
    use angzarr_ports::contract::{dead_letter, page};
    use angzarr_ports::{DeadLetterAt, DeadLetterStore, EventStore, PositionKey, PositionStore};
    for level in UNMARKED_LEVELS {
        let path = database();
        seeded(&path, level).await;
        let store = crate::test_database::open(&path).await.unwrap();
        let ledger = angzarr_ports::Migrations::applied(&store).await.unwrap();
        let levels: Vec<u64> = ledger.iter().map(|r| r.version).collect();
        assert_eq!(levels, (1..=21).collect::<Vec<_>>(), "from {level}");
        let stream = root("order", 1);
        let events = store.read(stream, 0, None).await.unwrap();
        assert_eq!(events.pages, [page(0, 1), page(1, 1)], "from {level}");
        for (handler, next) in [(LEDGER, 1), (WALLET, 2)] {
            let at = store.position(PositionKey { handler, stream }).await;
            assert_eq!(at.unwrap().next, next, "{handler} from {level}");
        }
        let kept = store.kept_letters(None, 10).await.unwrap();
        let kept: Vec<_> = kept.into_iter().map(|k| (k.id.0, k.letter)).collect();
        let letters = [(1, 1), (2, 1), (3, 2), (4, 3)].map(|(id, about)| {
            let at = DeadLetterAt::Sequence(id);
            (id, dead_letter(root("order", about), at, LEDGER, 1))
        });
        assert_eq!(kept, letters, "from {level}");
    }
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

/// `conn`, of a build of `level`, given what its builds leave of the ledger
/// and the wallet on their streams, each a way
/// to be held, or not.
async fn seed_held(conn: &mut sqlx::SqliteConnection, level: u64) {
    use angzarr_ports::contract::page;
    use angzarr_ports::StreamRef;
    use prost::Message;
    let stream = |n| root("order", n);
    let edition = StreamRef::in_edition("order", "what-if", stream(1).root);
    for (handler, s, next, letter) in [
        // Held, on main, and past what one byte counts in an edition.
        (LEDGER, stream(1), 1, Some(1)),
        (LEDGER, edition, 300, Some(300)),
        // Moved past its letter, and a letter ahead of the position.
        (LEDGER, stream(3), 5, Some(4)),
        (LEDGER, stream(4), 1, Some(2)),
        // Held by the wallet's letter, not by the ledger's.
        (LEDGER, stream(5), 1, None),
        (WALLET, stream(5), 1, Some(1)),
        // Purged: the position stays, the letters are gone.
        (LEDGER, stream(6), 2, Some(2)),
        (LEDGER, stream(7), 1, Some(1)),
    ] {
        let sql = "INSERT INTO positions (domain, edition, root, next, handler) \
                   VALUES (?, ?, ?, ?, CAST(? AS TEXT))";
        put_row(conn, sql, s, next, handler.into()).await;
        if let Some(at) = letter {
            put_letter(conn, handler, s, at).await;
        }
    }
    // Held at its first event, the position's row not yet written.
    put_letter(conn, LEDGER, stream(2), 0).await;
    let tombstone = angzarr_ports::tombstone::page(2);
    for (n, event) in [page(0, 1), page(1, 1), tombstone].into_iter().enumerate() {
        let sql = "INSERT INTO events (domain, edition, root, sequence, page, wire) \
                   VALUES (?, ?, ?, ?, ?, 1)";
        put_row(conn, sql, stream(6), n as i64, event.encode_to_vec()).await;
    }
    let mut purges = vec![
        "DELETE FROM events WHERE root = ? AND sequence < 2",
        "DELETE FROM dead_letters WHERE root = ?",
    ];
    if level >= 16 {
        // Parked, by the letter at its position.
        purges.push(
            "INSERT INTO park_marks (component, domain, edition, root, letter) \
             SELECT component, domain, edition, root, id FROM dead_letters WHERE root = ?",
        );
    }
    for (sql, s) in purges.into_iter().zip([stream(6), stream(6), stream(7)]) {
        let run = sqlx::query(sql).bind(s.root.as_bytes().to_vec());
        run.execute(&mut *conn).await.unwrap();
    }
}

/// Why (ruling 86): a build before migration 0016 recorded no park: it held
/// a stream by a letter at the very sequence its handler's position is at,
/// 0 where it has none. A start finds what waits by the marks alone, so an
/// upgrade that marked none would leave such a stream held for ever, with
/// nobody told. It is left unfinished, main's or an edition's, at the
/// position it is at: the start tries it once more, and a failure parks it
/// then. A letter the handler moved past, or has not come to, holds nothing,
/// nor does another handler's; a purge took its stream's letters; and a
/// stream already parked stays parked.
#[tokio::test]
async fn a_stream_held_before_parks_were_recorded_is_left_unfinished() {
    use angzarr_ports::{Position, PositionStore, StreamRef, Waiting};
    use sqlx::Connection;
    let first = root("order", 1);
    let edition = StreamRef::in_edition("order", "what-if", first.root);
    for level in UNMARKED_LEVELS {
        let path = database();
        let mut conn = shipped_to(&path, level).await;
        seed_held(&mut conn, level).await;
        conn.close().await.unwrap();
        let store = crate::test_database::open(&path).await.unwrap();
        let listed = async |handler| {
            let waiting = store.waiting(handler).await.unwrap();
            let listed = waiting.into_iter().map(|(stream, at, _)| (stream, at));
            listed.collect::<Vec<_>>()
        };
        let waits = |s: StreamRef<'_>, next, waiting: &Waiting| {
            let waiting = Some(waiting.clone());
            (s.to_cover(), Position { next, waiting })
        };
        let unfinished = Waiting::Unfinished;
        let last = match level < 16 {
            true => unfinished.clone(),
            false => Waiting::Failed("dead-lettered".to_string()),
        };
        let want = [
            waits(first, 1, &unfinished),
            waits(root("order", 2), 0, &unfinished),
            waits(root("order", 7), 1, &last),
            waits(edition, 300, &unfinished),
        ];
        assert_eq!(listed(LEDGER).await, want, "from {level}");
        let want = [waits(root("order", 5), 1, &unfinished)];
        assert_eq!(listed(WALLET).await, want, "from {level}");
    }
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
/// is one, as before. Lifting one then hands over its own stream, the
/// others staying as they were.
#[tokio::test]
async fn an_upgraded_store_keeps_each_suspended_stream_suspended() {
    use angzarr_ports::{CommitNotify, RuntimeStore, StreamRef, Suspension, Touched};
    use sqlx::Connection;
    for level in UNMARKED_LEVELS.into_iter().filter(|level| *level >= 13) {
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
        ];
        assert_eq!(store.suspensions(LEDGER).await.unwrap(), want, "{level}");
        assert_eq!(store.suspensions(WALLET).await.unwrap(), []);
        let mut follower = store.follow();
        for (stream, head) in [(edition("what-if"), 2), (main, 1)] {
            assert_eq!(store.is_suspended(LEDGER, stream).await, Ok(true));
            store.resume_suspension(&of(stream)).await.unwrap();
            assert_eq!(store.is_suspended(LEDGER, stream).await, Ok(false));
            let stream = stream.to_cover();
            assert_eq!(
                follower.next().await,
                [Touched::at(stream, head)],
                "{level}"
            );
        }
        let left = store.is_suspended(LEDGER, edition("afar")).await;
        assert_eq!(left, Ok(true), "from {level}");
    }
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

/// Why: a database from before the edition tables (at 0007), holding an
/// edition's stream and outbox entries pending from its step, opens migrated:
/// the stream is listed, and its entries stay pending.
#[tokio::test]
async fn a_database_before_the_edition_tables_opens_migrated_and_keeps_its_streams() {
    use angzarr_ports::contract::{command, edition_stream, entry_in, page};
    use angzarr_ports::{EventStore, Outbox};
    use prost::Message;
    use sqlx::Connection;
    let path = database();
    let mut conn = shipped_to(&path, 7).await;
    let root = vec![1u8; 16];
    sqlx::query(
        "INSERT INTO events (domain, edition, root, sequence, command_id, page) \
         VALUES ('tasks', 'x', ?, 0, NULL, ?)",
    )
    .bind(&root)
    .bind(page(0, 1).encode_to_vec())
    .execute(&mut conn)
    .await
    .unwrap();
    let message = entry_in(1, "a", 1, "x").message.encode_to_vec();
    for (n, edition, stream_edition) in [(1, Some("x"), "x"), (2, Some("x"), ""), (3, None, "x")] {
        sqlx::query(
            "INSERT INTO outbox (id, domain, stream_edition, root, sequence, place, origin, message, edition) \
             VALUES (?, 'tasks', ?, ?, 0, 0, 'a', ?, ?)",
        )
        .bind(command(n).as_bytes().to_vec())
        .bind(stream_edition)
        .bind(&root)
        .bind(&message)
        .bind(edition)
        .execute(&mut conn)
        .await
        .unwrap();
    }
    conn.close().await.unwrap();
    let store = crate::test_database::open(&path).await.unwrap();
    let listed = [edition_stream("tasks", 1, "x").to_cover()];
    assert_eq!(store.covers("tasks").await.unwrap(), listed);
    assert_eq!(
        store.pending(10).await.map(|left| left.len()),
        Ok(3),
        "every entry still pending"
    );
}
