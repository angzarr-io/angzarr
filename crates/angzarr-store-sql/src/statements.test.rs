//! What the statements' columns hold.

use angzarr_ports::outbox::Entries;
use angzarr_ports::{StreamRef, Timestamp, Uuid};
use sea_query::{PostgresQueryBuilder, QueryStatementWriter, SqliteQueryBuilder};

use super::{
    add_entries, backlog, instant_column, open_streams, remove_entries, waiting, waiting_for_each,
};
use crate::schema::Outbox;

/// An instant is kept as nanoseconds since the epoch, before it as well as
/// after, saturating where an `i64` ends.
#[test]
fn an_instant_is_its_nanoseconds_since_the_epoch_saturating() {
    let at = |seconds, nanos| Timestamp::constant(seconds, nanos);
    assert_eq!(instant_column(at(1, 5)), 1_000_000_005);
    assert_eq!(instant_column(at(-1, 0)), -1_000_000_000);
    assert_eq!(instant_column(at(-2, 5)), -1_999_999_995);
    assert_eq!(instant_column(Timestamp::MAX), i64::MAX);
    assert_eq!(instant_column(Timestamp::MIN), i64::MIN);
}

/// The text of `statement` for Postgres. SQLite's is the same, but that its parameters have no
/// number and the parts of a union no parentheses.
fn text(statement: &impl QueryStatementWriter) -> String {
    let (postgres, _) = statement.build(PostgresQueryBuilder);
    let (sqlite, _) = statement.build(SqliteQueryBuilder);
    let bare = |text: &str| {
        let is_dressing = |c: char| c.is_ascii_digit() || "()".contains(c);
        text.replace(is_dressing, "").replace('$', "?")
    };
    assert_eq!(bare(&postgres), bare(&sqlite));
    postgres
}

/// Why: each save and each sweep runs these, and a database prepares and plans each by its
/// text. A change of the code that builds them is no change of what is run, unless it is meant.
#[test]
fn the_outboxs_statements_are_these() {
    let stream = StreamRef::main("order", Uuid::from_bytes([7; 16]));
    let entries = Entries {
        stream,
        hearer: "a",
        events: 2..5,
    };
    let of_two = waiting_for_each(stream, &["a", "b"]).expect("two ask");
    let added = add_entries(std::slice::from_ref(&entries)).expect("one is made");
    let texts = [
        text(&remove_entries::<Outbox>(&entries)),
        text(&waiting::<Outbox>(stream, "a", 3, 10)),
        text(&of_two),
        text(&open_streams::<Outbox>("a", None, 10)),
        text(&open_streams::<Outbox>("a", Some(stream), 10)),
        text(&backlog::<Outbox>(&["a", "b"])),
        text(&added.expect("it is built")),
    ];
    let expected = [
        r#"DELETE FROM "outbox" WHERE "domain" = $1 AND "edition" = $2 AND "root" = $3 AND "hearer" = $4 AND "sequence" >= $5 AND "sequence" < $6"#,
        r#"SELECT "hearer", "sequence" FROM "outbox" WHERE "domain" = $1 AND "edition" = $2 AND "root" = $3 AND "hearer" = $4 AND "sequence" >= $5 AND "sequence" < $6 ORDER BY "sequence" ASC LIMIT $7"#,
        r#"SELECT "hearer", "sequence" FROM (SELECT "hearer", "sequence" FROM "outbox" WHERE "domain" = $1 AND "edition" = $2 AND "root" = $3 AND "hearer" = $4 AND "sequence" >= $5 AND "sequence" < $6 ORDER BY "sequence" ASC LIMIT $7) AS "lowest" UNION ALL (SELECT "hearer", "sequence" FROM (SELECT "hearer", "sequence" FROM "outbox" WHERE "domain" = $8 AND "edition" = $9 AND "root" = $10 AND "hearer" = $11 AND "sequence" >= $12 AND "sequence" < $13 ORDER BY "sequence" ASC LIMIT $14) AS "lowest")"#,
        r#"SELECT "domain", "edition", "root", MAX("sequence") + $1 FROM "outbox" WHERE "hearer" = $2 GROUP BY "domain", "edition", "root" ORDER BY "domain" ASC, "edition" ASC, "root" ASC LIMIT $3"#,
        r#"SELECT "domain", "edition", "root", MAX("sequence") + $1 FROM "outbox" WHERE "hearer" = $2 AND ("domain", "edition", "root") > ($3, $4, $5) GROUP BY "domain", "edition", "root" ORDER BY "domain" ASC, "edition" ASC, "root" ASC LIMIT $6"#,
        r#"SELECT "hearer", COUNT("sequence"), MIN("recorded_at"), NULL, NULL FROM "outbox" WHERE "hearer" IN ($1, $2) GROUP BY "hearer" UNION ALL (SELECT "counted"."handler", NULL, NULL, "counted"."dead_letters_kept", "dead_letters"."latest_at" FROM (SELECT "handler", COUNT("id") AS "dead_letters_kept", MIN("id") AS "first" FROM "dead_letters" WHERE "handler" IN ($3, $4) AND "passing_at" IS NULL GROUP BY "handler") AS "counted" INNER JOIN "dead_letters" ON "dead_letters"."id" = "counted"."first") UNION ALL (SELECT "handler", COUNT("id"), MIN("passing_at"), NULL, NULL FROM "dead_letters" WHERE "handler" IN ($5, $6) AND "passing_at" IS NOT NULL GROUP BY "handler")"#,
        r#"INSERT INTO "outbox" ("hearer", "domain", "edition", "root", "sequence", "recorded_at") SELECT $1, "domain", "edition", "root", "sequence", "recorded_at" FROM "events" WHERE "domain" = $2 AND "edition" = $3 AND "root" = $4 AND "sequence" >= $5 AND "sequence" < $6 ON CONFLICT ("hearer", "domain", "edition", "root", "sequence") DO NOTHING"#,
    ];
    for (text, expected) in texts.iter().zip(expected) {
        assert_eq!(text, expected);
    }
}
