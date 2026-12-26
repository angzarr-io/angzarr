//! The stamp and its rewrite on stores built by hand: rows in the shape
//! angzarr 4d7ef35 wrote (spelled with `wire::v0`) and in the current one. The store's behaviour through `open` is
//! `wire.test.rs`'s.

use angzarr_ports::angzarr_proto::wire::v0;
use angzarr_ports::contract::{main_stream, page, snapshot};
use angzarr_ports::{EventStore, PositionKey, SnapshotStore, StoreError, WireVersion};
use prost::Message;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{ConnectOptions, Row};

use super::STAMPED_FROM;
use crate::sqlite::MIGRATOR;
use crate::test_database::{database, open};

const ROOT: [u8; 16] = [1; 16];

fn old_page(sequence: u64) -> v0::EventPage {
    v0::EventPage {
        payload: Some(angzarr_ports::angzarr_proto::Any {
            type_url: "/t.v1.Added".into(),
            value: vec![1].into(),
        }),
        meta: Some(v0::EventMeta {
            command_id: Some(v0::Uuid {
                value: vec![7; 16].into(),
            }),
            ..Default::default()
        }),
        sequence,
    }
}

async fn raw(path: &std::path::Path) -> SqliteConnection {
    SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap()
}

/// A store that an earlier release left, holding `pages`, old ones, as stored
/// bytes of stream 1 in sequence 0.., with a `snapshot` or none, and noting
/// their format.
async fn of_an_earlier_release(path: &std::path::Path, pages: &[Vec<u8>], snapshot: bool) {
    let mut conn = raw(path).await;
    crate::migrations::run_to(&mut conn, None, &MIGRATOR, STAMPED_FROM)
        .await
        .unwrap();
    for (n, bytes) in pages.iter().enumerate() {
        sqlx::query(
            "INSERT INTO events (domain, edition, root, sequence, command_id, page) \
             VALUES ('tasks', '', ?, ?, NULL, ?)",
        )
        .bind(ROOT.to_vec())
        .bind(i64::try_from(n).unwrap())
        .bind(bytes)
        .execute(&mut conn)
        .await
        .unwrap();
    }
    if snapshot {
        let old = v0::Snapshot {
            sequence: 1,
            state: Some(angzarr_ports::angzarr_proto::Any {
                type_url: "/t.v1.State".into(),
                value: vec![9].into(),
            }),
            rules_version: "1".into(),
        };
        sqlx::query(
            "INSERT INTO snapshots (domain, edition, root, snapshot) VALUES ('tasks', '', ?, ?)",
        )
        .bind(ROOT.to_vec())
        .bind(old.encode_to_vec())
        .execute(&mut conn)
        .await
        .unwrap();
    }
    let noted = "UPDATE events SET wire = 0; UPDATE snapshots SET wire = 0; \
                 UPDATE wire_stamp SET oldest = 0, newest = 0";
    sqlx::raw_sql(noted).execute(&mut conn).await.unwrap();
}

fn new_bytes(sequence: u64) -> Vec<u8> {
    angzarr_ports::angzarr_proto::v1::EventPage::from(old_page(sequence)).encode_to_vec()
}

#[tokio::test]
async fn a_stamp_reads_back_at_its_path_without_opening() {
    let db = database();
    assert_eq!(
        crate::connect::wire_stamp_at(&crate::test_database::real(), &db, &Default::default())
            .await,
        Ok(None)
    );
    open(&db).await.unwrap().close().await.unwrap();
    let stamp =
        crate::connect::wire_stamp_at(&crate::test_database::real(), &db, &Default::default())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        (stamp.oldest, stamp.newest),
        (WireVersion::V1, WireVersion::V1)
    );
}

#[tokio::test]
async fn rewriting_makes_every_row_current_and_raises_the_oldest() {
    let db = database();
    of_an_earlier_release(
        &db,
        &[old_page(0).encode_to_vec(), old_page(1).encode_to_vec()],
        true,
    )
    .await;
    let store = open(&db).await.unwrap();
    let before = store.read(main_stream("tasks", 1), 0, None).await.unwrap();
    let done = store.rewrite_to_current().await.unwrap();
    assert_eq!((done.pages, done.snapshots), (2, 1));
    let after = store.read(main_stream("tasks", 1), 0, None).await.unwrap();
    assert_eq!(
        after.pages, before.pages,
        "the same pages, now current bytes"
    );
    let stamp = store.wire_stamp().await.unwrap();
    assert_eq!(
        (stamp.oldest, stamp.newest),
        (WireVersion::V1, WireVersion::V1)
    );
    store.close().await.unwrap();
    let mut conn = raw(&db).await;
    let marks: Vec<i64> = sqlx::query_scalar("SELECT wire FROM events")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(marks, [1, 1]);
    let again = open(&db).await.unwrap();
    assert_eq!(again.rewrite_to_current().await.unwrap().pages, 0);
    again.close().await.unwrap();
}

/// A store at `path` holding the state of reactor `name` on stream 1 for
/// each of `states`, as stored bytes marked with a wire version.
async fn holding_states(path: &std::path::Path, states: &[(&str, Vec<u8>, i64)]) {
    open(path).await.unwrap().close().await.unwrap();
    let mut conn = raw(path).await;
    for (reactor, state, wire) in states {
        sqlx::query(
            "INSERT INTO reactor_states (domain, edition, root, reactor, state, version, wire) \
             VALUES ('tasks', '', ?, ?, ?, 1, ?)",
        )
        .bind(ROOT.to_vec())
        .bind(*reactor)
        .bind(state)
        .bind(wire)
        .execute(&mut conn)
        .await
        .unwrap();
    }
}

fn mailer() -> PositionKey<'static> {
    PositionKey {
        handler: "mailer",
        stream: main_stream("tasks", 1),
    }
}

/// Why: a decoder is retired once no row needs it. A rewrite that passed
/// over the reactors' states would raise `oldest` above rows still in the
/// old encoding, and the build after it could not read them. Until then an
/// old one reads as its own version.
#[tokio::test]
async fn rewriting_makes_every_reactors_state_current() {
    let db = database();
    let current = angzarr_ports::angzarr_proto::v1::Snapshot::from(old_snapshot());
    holding_states(
        &db,
        &[
            ("biller", current.encode_to_vec(), 1),
            ("mailer", old_snapshot().encode_to_vec(), 0),
        ],
    )
    .await;
    let store = open(&db).await.unwrap();
    let read = store.read_reactor_state(mailer()).await.unwrap();
    assert_eq!(read.state, Some(current.clone()), "as its own");
    let done = store.rewrite_to_current().await.unwrap();
    assert_eq!((done.snapshots, done.reactor_states), (0, 1));
    assert_eq!(
        store.read_reactor_state(mailer()).await,
        Ok(read),
        "the same"
    );
    store.close().await.unwrap();
    let mut conn = raw(&db).await;
    let rows: Vec<(String, Vec<u8>, i64)> =
        sqlx::query_as("SELECT reactor, state, wire FROM reactor_states ORDER BY reactor")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    let bytes = current.encode_to_vec();
    assert_eq!(
        rows,
        [
            ("biller".to_string(), bytes.clone(), 1),
            ("mailer".to_string(), bytes, 1)
        ]
    );
}

/// Why: a build refuses a store of a newer wire version by the stamp
/// alone, before it reads a row. A reactor's state written by one, over
/// another or new, must raise it, or an older build opens the store and
/// misreads the state.
#[tokio::test]
async fn a_reactors_state_raises_the_stamps_newest() {
    let state = |reactor, wire| [(reactor, old_snapshot().encode_to_vec(), wire)];
    for over in [false, true] {
        let db = database();
        holding_states(&db, &state("mailer", 1)).await;
        assert_eq!(stamped(&db).await, (WireVersion::V1, WireVersion::V1));
        let mut conn = raw(&db).await;
        let newer = if over {
            "UPDATE reactor_states SET wire = 2"
        } else {
            "INSERT INTO reactor_states \
             SELECT domain, edition, root, 'biller', state, version, 2 \
             FROM reactor_states"
        };
        sqlx::query(newer).execute(&mut conn).await.unwrap();
        let stamp =
            crate::connect::wire_stamp_at(&crate::test_database::real(), &db, &Default::default())
                .await;
        assert_eq!(
            stamp.unwrap().map(|s| (s.oldest, s.newest)),
            Some((WireVersion::V1, WireVersion(2)))
        );
        assert!(matches!(
            open(&db).await.err(),
            Some(StoreError::WireNewerThanBuild { stamped: 2, .. })
        ));
    }
}

#[tokio::test]
async fn a_current_snapshot_write_stamps_its_row_and_replaces_a_legacy_one() {
    let db = database();
    of_an_earlier_release(&db, &[old_page(0).encode_to_vec()], true).await;
    let store = open(&db).await.unwrap();
    angzarr_ports::contract::put_snapshot(&store, main_stream("tasks", 1), &snapshot(3, "2"))
        .await
        .unwrap();
    assert_eq!(
        store.read_snapshot(main_stream("tasks", 1)).await.unwrap(),
        Some(snapshot(3, "2"))
    );
    store.close().await.unwrap();
    let mut conn = raw(&db).await;
    let row = sqlx::query("SELECT wire FROM snapshots")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(row.get::<i64, _>(0), 1);
    let stamp =
        crate::connect::wire_stamp_at(&crate::test_database::real(), &db, &Default::default())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        (stamp.oldest, stamp.newest),
        (WireVersion::V0, WireVersion::V1)
    );
}

#[tokio::test]
async fn a_row_marked_with_an_unknown_version_is_refused_when_read() {
    let db = database();
    let store = open(&db).await.unwrap();
    angzarr_ports::contract::append(&store, main_stream("tasks", 1), 0, &[page(0, 1)])
        .await
        .unwrap();
    store.close().await.unwrap();
    {
        let mut conn = raw(&db).await;
        sqlx::query("UPDATE events SET wire = 9")
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let store = open(&db).await.unwrap();
    let refused = store.read(main_stream("tasks", 1), 0, None).await;
    assert_eq!(refused, Err(StoreError::WireUnknownVersion { wire: 9 }));
    store.close().await.unwrap();
}

#[tokio::test]
async fn an_export_gives_a_legacy_page_as_the_current_version_writes_it() {
    use angzarr_ports::{Export, ExportRow};
    let db = database();
    of_an_earlier_release(&db, &[old_page(0).encode_to_vec()], true).await;
    let store = open(&db).await.unwrap();
    let rows = store.export().await.unwrap();
    let pages: Vec<&Vec<u8>> = rows
        .iter()
        .filter_map(|r| match r {
            ExportRow::Page { stored, .. } => Some(stored),
            _ => None,
        })
        .collect();
    assert_eq!(pages, [&new_bytes(0)]);
    let current = angzarr_ports::angzarr_proto::v1::Snapshot::from(old_snapshot());
    assert!(rows
        .iter()
        .any(|r| matches!(r, ExportRow::Snapshot { stored, .. }
        if *stored == current.encode_to_vec())));
    store.close().await.unwrap();
}

fn old_snapshot() -> v0::Snapshot {
    v0::Snapshot {
        sequence: 1,
        state: Some(angzarr_ports::angzarr_proto::Any {
            type_url: "/t.v1.State".into(),
            value: vec![9].into(),
        }),
        rules_version: "1".into(),
    }
}

/// Why (rulings 415, 423): the letters of a store from before migration 0023
/// are not carried over, whatever wire package wrote them, so they keep no
/// such store shut.
#[tokio::test]
async fn a_legacy_store_with_dead_letters_opens_without_them() {
    let db = database();
    of_an_earlier_release(&db, &[old_page(0).encode_to_vec()], false).await;
    {
        let mut conn = raw(&db).await;
        sqlx::query(
            "INSERT INTO dead_letters (domain, edition, root, at_kind, at, component, letter) \
             VALUES ('tasks', '', ?, 0, x'0000000000000000', 'c', x'00')",
        )
        .bind(ROOT.to_vec())
        .execute(&mut conn)
        .await
        .unwrap();
    }
    let store = open(&db).await.unwrap();
    let stamp = store.wire_stamp().await.unwrap();
    assert_eq!(stamp.oldest, WireVersion::V0);
    assert_eq!(angzarr_ports::contract::every_letter(&store).await, []);
}

/// The stamp of the store at `db`, opened.
async fn stamped(db: &std::path::Path) -> (WireVersion, WireVersion) {
    open(db).await.unwrap().close().await.unwrap();
    let stamp =
        crate::connect::wire_stamp_at(&crate::test_database::real(), db, &Default::default())
            .await
            .unwrap()
            .unwrap();
    (stamp.oldest, stamp.newest)
}

/// Why (STORE-OPEN-002, C-1194): a store whose tables something other than
/// angzarr has changed is not in a form this build knows: a write that relies
/// on what is gone would damage it, and one refused for it would be taken for a
/// store that is away and tried for ever. It is refused as it is opened, to
/// write or to read, whether the open brings it up to date or not. What a host
/// adds beside angzarr's tables is the host's.
#[tokio::test]
async fn a_store_whose_tables_were_changed_is_refused_and_left_as_it_was() {
    use crate::connect::{to_read, to_write, Backup, Settings};
    use crate::test_database::{real, settings};
    // Both opens would name their backup by the one time of the tests' clock.
    let settings = Settings {
        backups: Backup::Skip,
        ..settings()
    };
    let changes = [
        "ALTER TABLE positions RENAME COLUMN handler TO reader",
        "ALTER TABLE events ADD COLUMN note TEXT",
        "DROP TABLE positions",
        "DROP INDEX events_by_time",
        "DROP TRIGGER events_wire_newest",
        "DROP TRIGGER events_wire_newest; \
         CREATE TRIGGER events_wire_newest AFTER INSERT ON events BEGIN SELECT 1; END",
        "DROP INDEX events_by_time; CREATE INDEX events_by_time ON events (recorded_at)",
    ];
    for change in changes {
        for current in [true, false] {
            let db = database();
            of_an_earlier_release(&db, &[old_page(0).encode_to_vec()], true).await;
            if current {
                open(&db).await.unwrap().close().await.unwrap();
            }
            let mut conn = raw(&db).await;
            sqlx::raw_sql(change).execute(&mut conn).await.unwrap();
            let before = crate::probe::ledger(&mut conn).await.unwrap();
            let read = to_read(&real(), &db, &settings).await;
            for refused in [to_write(&db, &settings).await.map(drop), read.map(drop)] {
                let refused = refused.expect_err(change);
                assert_eq!(
                    refused,
                    StoreError::WireUnrecognised,
                    "{change}, current: {current}"
                );
            }
            assert_eq!(crate::probe::ledger(&mut conn).await.unwrap(), before);
        }
    }
    let db = database();
    open(&db).await.unwrap().close().await.unwrap();
    let mut conn = raw(&db).await;
    let own = "CREATE TABLE summaries (id INTEGER); CREATE INDEX of_mine ON summaries (id)";
    sqlx::raw_sql(own).execute(&mut conn).await.unwrap();
    open(&db).await.unwrap().close().await.unwrap();
}

/// Why: what a host keeps beside angzarr's tables is the host's, and nothing of
/// it is asked for: a virtual table whose module only the host's own
/// connections load would have every open told to try again, for ever.
#[tokio::test]
async fn a_hosts_table_that_only_the_host_can_read_keeps_no_store_shut() {
    let db = database();
    open(&db).await.unwrap().close().await.unwrap();
    let mut conn = raw(&db).await;
    let own = "PRAGMA writable_schema = ON; \
               INSERT INTO sqlite_master (type, name, tbl_name, rootpage, sql) VALUES \
               ('table', 'mine', 'mine', 0, 'CREATE VIRTUAL TABLE mine USING of_the_host(x)'); \
               PRAGMA writable_schema = OFF";
    sqlx::raw_sql(own).execute(&mut conn).await.unwrap();
    drop(conn);
    let store = open(&db).await.unwrap();
    store.close().await.unwrap();
}

/// Why: SQLite keeps an index's and a trigger's text as it was given, and an
/// open holds each to it, so nothing that a host does to its own file may
/// change it: a vacuum, a table of its own renamed, a column of it dropped.
#[tokio::test]
async fn a_store_opens_whatever_its_host_does_beside_it() {
    let db = database();
    of_an_earlier_release(&db, &[old_page(0).encode_to_vec()], true).await;
    open(&db).await.unwrap().close().await.unwrap();
    let mut conn = raw(&db).await;
    let own = "CREATE TABLE mine (id INTEGER, note TEXT); ALTER TABLE mine RENAME TO notes; \
               ALTER TABLE notes RENAME COLUMN note TO said; ALTER TABLE notes DROP COLUMN said; \
               ANALYZE; VACUUM";
    sqlx::raw_sql(own).execute(&mut conn).await.unwrap();
    open(&db).await.unwrap().close().await.unwrap();
}
