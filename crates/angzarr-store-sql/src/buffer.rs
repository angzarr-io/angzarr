//! An ingester's buffer (angzarr-ports' [`Buffer`](angzarr_ports::buffer::Buffer)) on one
//! connection: its statements, and what a store does with them there. What leaves it is the
//! outbox's ([`crate::statements::remove_entries`]), of this table.

use std::collections::BTreeSet;

use angzarr_ports::angzarr_proto::v1::EventPage;
use angzarr_ports::buffer::{
    forgotten_at_once, key_of, numbered, slice, unknown, FactKey, Ids, Line, Place, TakeIn, TakenIn,
};
use angzarr_ports::import::ImportPlan;
use angzarr_ports::{
    ExportRow, SeenFact, Slice, StoreError, StreamRef, Timestamp, Touched, Uuid, WireVersion,
};
use prost::Message as _;
use sea_query::{
    Cond, Condition, DeleteStatement, Expr, ExprTrait as _, OnConflict, Order, Query,
    SelectStatement, SimpleExpr, UpdateStatement,
};
use sea_query::{LockBehavior, LockType};

use crate::schema::{BufferedFacts, Feeds, Keyed as _, SeenFacts};
use crate::session::INSERT_CHUNK;
use crate::statements::{ascending, keyed, meta_columns, sequence_column, stream_key, Built};
use crate::{rows, Dialect, Session, SqlRunner, SqlStatement, Stored};

/// Row `(next, place)` of `line`.
fn feed(line: StreamRef<'_>) -> SelectStatement {
    Query::select()
        .columns([Feeds::Next, Feeds::Place])
        .from(Feeds::Table)
        .cond_where(keyed::<Feeds>(stream_key(line)))
        .to_owned()
}

/// `more` numbers taken on `line`, and `place`, if it is given, put where it had none. Row
/// `(next)`, after them; none, where a place is given and it had one.
fn number_on(line: StreamRef<'_>, more: u64, place: Option<&[u8]>) -> Built {
    let (aggregate, edition, root) = stream_key(line);
    let there = |column| Expr::col((Feeds::Table, column));
    let next = there(Feeds::Next).add(sequence_column(more));
    let mut again = OnConflict::columns(Feeds::KEY);
    again.value(Feeds::Next, next);
    if place.is_some() {
        again.update_column(Feeds::Place);
        again.action_and_where(there(Feeds::Place).is_null());
    }
    let values: [SimpleExpr; 5] = [
        aggregate.into(),
        edition.into(),
        root.into(),
        sequence_column(more).into(),
        place.map(<[u8]>::to_vec).into(),
    ];
    Ok(Query::insert()
        .into_table(Feeds::Table)
        .columns(Feeds::KEY.into_iter().chain([Feeds::Next, Feeds::Place]))
        .values(values)?
        .on_conflict(again)
        .returning_col(Feeds::Next)
        .to_owned())
}

/// `more` numbers taken on `line`, and its place moved to `through`, only if it is at
/// `held`. Row `(next)`, after them; none, where it is not.
fn move_on(line: StreamRef<'_>, more: u64, (held, through): (&[u8], &[u8])) -> UpdateStatement {
    Query::update()
        .table(Feeds::Table)
        .value(
            Feeds::Next,
            Expr::col(Feeds::Next).add(sequence_column(more)),
        )
        .value(Feeds::Place, through.to_vec())
        .cond_where(keyed::<Feeds>(stream_key(line)))
        .and_where(Expr::col(Feeds::Place).eq(held.to_vec()))
        .returning_col(Feeds::Next)
        .to_owned()
}

/// `facts` of `line`, numbered, as the rows that they are stored as.
fn insert_facts<D: Dialect>(line: StreamRef<'_>, facts: &[EventPage]) -> Built {
    let (aggregate, edition, root) = stream_key(line);
    let columns = [
        BufferedFacts::Sequence,
        BufferedFacts::RecordedAt,
        BufferedFacts::Page,
        BufferedFacts::Wire,
    ];
    let format = D::PAYLOAD_FORMAT.map(|_| BufferedFacts::PayloadFormat);
    let columns = BufferedFacts::KEY.into_iter().chain(columns).chain(format);
    let mut insert = Query::insert()
        .into_table(BufferedFacts::Table)
        .columns(columns)
        .to_owned();
    for fact in facts {
        let (_, recorded_at) = meta_columns(fact);
        let values: [SimpleExpr; 7] = [
            aggregate.clone().into(),
            edition.clone().into(),
            root.clone().into(),
            sequence_column(fact.plain_sequence()).into(),
            recorded_at.into(),
            fact.encode_to_vec().into(),
            i64::from(WireVersion::CURRENT.0).into(),
        ];
        let format = D::PAYLOAD_FORMAT.map(SimpleExpr::from);
        insert.values(values.into_iter().chain(format))?;
    }
    Ok(insert)
}

/// Rows `(sequence, page, wire)` of `line` from `from` to `to`, in order.
fn facts_of(line: StreamRef<'_>, from: u64, to: Option<u64>) -> SelectStatement {
    let number = || Expr::col(BufferedFacts::Sequence);
    let to = to.map(|to| number().lt(sequence_column(to)));
    let asked = Cond::all().add(number().gte(sequence_column(from)));
    Query::select()
        .columns([
            BufferedFacts::Sequence,
            BufferedFacts::Page,
            BufferedFacts::Wire,
        ])
        .from(BufferedFacts::Table)
        .cond_where(keyed::<BufferedFacts>(stream_key(line)))
        .cond_where(asked.add_option(to))
        .order_by(BufferedFacts::Sequence, Order::Asc)
        .to_owned()
}

/// A `seen_facts` row's key.
const SEEN: [SeenFacts; 3] = [SeenFacts::Domain, SeenFacts::Type, SeenFacts::FactId];

/// `known`, a row for each, unless `ingester` knows it. Rows `(type, fact_id)`: those that
/// were new.
fn learn_facts<'k>(
    ingester: &str,
    known: impl Iterator<Item = &'k FactKey>,
    at: Timestamp,
) -> Built {
    let mut insert = Query::insert()
        .into_table(SeenFacts::Table)
        .columns(SEEN.into_iter().chain([SeenFacts::SeenAt]))
        .on_conflict(OnConflict::columns(SEEN).do_nothing().to_owned())
        .returning(Query::returning().columns([SeenFacts::Type, SeenFacts::FactId]))
        .to_owned();
    for fact in known {
        let values: [SimpleExpr; 4] = [
            ingester.into(),
            fact.type_name.as_str().into(),
            fact.id.as_bytes().to_vec().into(),
            rows::nanos(at).into(),
        ];
        insert.values(values)?;
    }
    Ok(insert)
}

/// The `seen_facts` rows of `ingester`'s that are one of `known`.
fn seen_of(ingester: &str, known: &[FactKey]) -> Condition {
    let one = |fact: &FactKey| {
        Cond::all()
            .add(Expr::col(SeenFacts::Type).eq(fact.type_name.as_str()))
            .add(Expr::col(SeenFacts::FactId).eq(fact.id.as_bytes().to_vec()))
    };
    let any = known.iter().map(one).fold(Cond::any(), Condition::add);
    Cond::all()
        .add(Expr::col(SeenFacts::Domain).eq(ingester))
        .add(any)
}

fn forget_facts(ingester: &str, known: &[FactKey]) -> DeleteStatement {
    Query::delete()
        .from_table(SeenFacts::Table)
        .cond_where(seen_of(ingester, known))
        .to_owned()
}

/// The `limit` oldest of what `ingester` knows since before `before`, gone. One that another
/// writer holds is passed over, where the database can: it goes the next time.
fn forget_old(ingester: &str, before: Timestamp, limit: usize) -> DeleteStatement {
    let old = Query::select()
        .columns(SEEN)
        .from(SeenFacts::Table)
        .and_where(Expr::col(SeenFacts::Domain).eq(ingester))
        .and_where(Expr::col(SeenFacts::SeenAt).lt(rows::nanos(before)))
        .order_by(SeenFacts::SeenAt, Order::Asc)
        .limit(limit as u64)
        .lock_with_behavior(LockType::Update, LockBehavior::SkipLocked)
        .to_owned();
    Query::delete()
        .from_table(SeenFacts::Table)
        .and_where(Expr::tuple(SEEN.map(Expr::col)).in_subquery(old))
        .to_owned()
}

/// Rows `(domain, type, fact_id, seen_at)`: what every ingester knows, in order.
fn export_facts_seen() -> SelectStatement {
    Query::select()
        .columns(SEEN)
        .column(SeenFacts::SeenAt)
        .from(SeenFacts::Table)
        .order_by_columns(ascending(SEEN))
        .to_owned()
}

/// Rows `(domain, edition, root, next, place)`: every line.
fn export_feeds() -> SelectStatement {
    Query::select()
        .columns(Feeds::KEY)
        .columns([Feeds::Next, Feeds::Place])
        .from(Feeds::Table)
        .order_by_columns(ascending(Feeds::KEY))
        .to_owned()
}

/// Rows `(domain, edition, root, sequence, page, wire)`: every fact, by line and number.
fn export_facts() -> SelectStatement {
    Query::select()
        .columns(BufferedFacts::KEY)
        .columns([
            BufferedFacts::Sequence,
            BufferedFacts::Page,
            BufferedFacts::Wire,
        ])
        .from(BufferedFacts::Table)
        .order_by_columns(ascending(BufferedFacts::KEY))
        .order_by(BufferedFacts::Sequence, Order::Asc)
        .to_owned()
}

/// A number that `statement` answers, in its one row's first column; none, of no row.
async fn number<S: Session + ?Sized>(
    on: &mut S,
    statement: impl SqlStatement,
) -> Result<Option<u64>, StoreError> {
    let rows = on.rows(statement).await?;
    let number = rows.first().map(|row| row.number(0)).transpose();
    let number = number.map_err(<S as SqlRunner>::Dialect::unavailable)?;
    Ok(number.map(i64::unsigned_abs))
}

/// The number after the facts of `line` once they have theirs, which its row gives and
/// keeps to this transaction until it ends; none, where the feed is not at `place`'s held.
async fn numbers<S: Session + ?Sized>(
    on: &mut S,
    line: Line<'_>,
    place: Option<Place<'_>>,
) -> Result<Option<u64>, StoreError> {
    let more = line.facts.len() as u64;
    let Some(place) = place else {
        let numbered = number_on(line.stream, more, None);
        return number(on, numbered.map_err(S::Dialect::unbuildable)?).await;
    };
    match place.held {
        Some(held) => {
            let moved = move_on(line.stream, more, (held, place.through));
            number(on, moved).await
        }
        None => {
            let first = number_on(line.stream, more, Some(place.through));
            number(on, first.map_err(S::Dialect::unbuildable)?).await
        }
    }
}

/// The facts of `line`, the last of them before `next`, saved: what is told of them; none,
/// of none.
async fn add<S: Session + ?Sized>(
    on: &mut S,
    line: Line<'_>,
    next: u64,
) -> Result<Option<Touched>, StoreError> {
    if line.facts.is_empty() {
        return Ok(None);
    }
    let facts = numbered(line.facts, next - line.facts.len() as u64);
    put(on, line.stream, &facts).await?;
    Ok(Some(Touched::wrote(line.stream.to_cover(), &facts)))
}

/// `facts` of `line`, numbered, inserted.
async fn put<S: Session + ?Sized>(
    on: &mut S,
    line: StreamRef<'_>,
    facts: &[EventPage],
) -> Result<(), StoreError> {
    for chunk in facts.chunks(INSERT_CHUNK) {
        on.insert(insert_facts::<S::Dialect>(line, chunk)).await?;
    }
    Ok(())
}

/// The keys of `lines` that `ingester` did not know, and now does, and some that are old gone.
/// They are asked for in one order, whoever hands them in, or two could wait for each other.
async fn learn<S: Session + ?Sized>(
    on: &mut S,
    ingester: &str,
    lines: &[Line<'_>],
    ids: Ids,
) -> Result<BTreeSet<FactKey>, StoreError> {
    let facts = lines.iter().flat_map(|line| line.facts);
    let known: BTreeSet<FactKey> = facts.filter_map(key_of).collect();
    let known: Vec<FactKey> = known.into_iter().collect();
    let mut new = BTreeSet::new();
    for chunk in known.chunks(INSERT_CHUNK) {
        let learnt = learn_facts(ingester, chunk.iter(), ids.at);
        let learnt = learnt.map_err(S::Dialect::unbuildable)?;
        for row in on.rows(learnt).await? {
            new.insert(fact_key(&row, 0).map_err(S::Dialect::unavailable)?);
        }
    }
    if let (Some(before), false) = (ids.forget_before, new.is_empty()) {
        let old = forget_old(ingester, before, forgotten_at_once(new.len()));
        on.execute(old).await?;
    }
    Ok(new)
}

/// The key in columns `at` and the one after it.
fn fact_key(row: &impl Stored, at: usize) -> Result<FactKey, sqlx::Error> {
    let id = Uuid::from_slice(&row.bytes(at + 1)?);
    Ok(FactKey {
        type_name: row.text(at)?,
        id: id.map_err(|e| sqlx::Error::Decode(e.into()))?,
    })
}

/// That `ingester` knows the fact in `event`, a stored page, no more; nothing, of a page
/// that holds none.
///
/// # Errors
///
/// The database's.
pub(crate) async fn forget<S: Session + ?Sized>(
    on: &mut S,
    ingester: &str,
    event: &[u8],
) -> Result<(), StoreError> {
    let known = EventPage::decode(event).ok().as_ref().and_then(key_of);
    match known {
        Some(known) => on.execute(forget_facts(ingester, &[known])).await.map(drop),
        None => Ok(()),
    }
}

/// [`Buffer::take_in`](angzarr_ports::buffer::Buffer::take_in), in a write transaction.
///
/// # Errors
///
/// The database's.
pub async fn take_in<S: Session + ?Sized>(
    on: &mut S,
    taking: TakeIn<'_>,
    ids: Ids,
) -> Result<TakenIn, StoreError> {
    let (lines, place) = match &taking {
        TakeIn::Feed(line, place) => (std::slice::from_ref(line), Some(*place)),
        TakeIn::Unplaced(lines) => (*lines, None),
    };
    let Some(ingester) = lines.first().map(|line| line.stream.aggregate) else {
        return Ok(TakenIn::Saved {
            touched: Vec::new(),
            outcomes: Vec::new(),
        });
    };
    let mut new = learn(on, ingester, lines, ids).await?;
    let learnt: Vec<FactKey> = new.iter().cloned().collect();
    let (facts, outcomes) = unknown(lines, &mut new);
    let mut own: Vec<_> = (lines.iter().zip(&facts).enumerate())
        .map(|(at, (line, facts))| {
            let stream = line.stream;
            (at, Line { stream, facts })
        })
        .filter(|(_, line)| place.is_some() || !line.facts.is_empty())
        .collect();
    // In one order, as the keys are.
    own.sort_by_key(|(_, line)| line.stream);
    let mut saved = Vec::with_capacity(own.len());
    for (at, line) in own {
        let Some(next) = numbers(on, line, place).await? else {
            // Nothing is saved: what was learnt just now is not known.
            for chunk in learnt.chunks(INSERT_CHUNK) {
                on.execute(forget_facts(ingester, chunk)).await?;
            }
            let stands = feed_place(on, line.stream).await?;
            return Ok(TakenIn::Moved { stands });
        };
        saved.push((at, add(on, line, next).await?));
    }
    saved.sort_by_key(|(at, _)| *at);
    let touched = saved.into_iter().filter_map(|(_, saved)| saved).collect();
    Ok(TakenIn::Saved { touched, outcomes })
}

/// [`Buffer::feed_place`](angzarr_ports::buffer::Buffer::feed_place): one statement.
///
/// # Errors
///
/// The database's.
pub async fn feed_place<S: Session + ?Sized>(
    on: &mut S,
    line: StreamRef<'_>,
) -> Result<Option<Vec<u8>>, StoreError> {
    let rows = on.rows(feed(line)).await?;
    let place = rows.first().map(|row| row.bytes_or_none(1)).transpose();
    Ok(place.map_err(S::Dialect::unavailable)?.flatten())
}

/// [`Buffer::buffered_facts`](angzarr_ports::buffer::Buffer::buffered_facts), in one moment:
/// a fact goes from the table into its dead letter, and between two it would be in neither.
///
/// # Errors
///
/// The database's.
pub async fn buffered_facts<S: Session + ?Sized>(
    on: &mut S,
    line: StreamRef<'_>,
    (from, to): (u64, Option<u64>),
) -> Result<Slice, StoreError> {
    let next = number(on, feed(line)).await?.unwrap_or_default();
    let mut facts = on.pages(line, facts_of(line, from, to)).await?;
    let letters = on.letters(Some(line.aggregate), Some(line), None, usize::MAX);
    facts.extend(letters.await?.into_iter().map(|letter| letter.event));
    Ok(slice(facts, (from, to), next))
}

/// Every line, and then every fact, as rows of an export.
///
/// # Errors
///
/// The database's, and a row that is damaged.
pub(crate) async fn export<S: Session + ?Sized>(
    on: &mut S,
    gathered: &mut crate::session::Gathered,
) -> Result<(), StoreError> {
    let feeds = on.rows(export_feeds()).await?;
    gathered.add(feeds, |stream, row| {
        Ok(ExportRow::Feed {
            stream,
            next: (row.number(3).map_err(S::Dialect::unavailable)?).unsigned_abs(),
            place: row.bytes_or_none(4).map_err(S::Dialect::unavailable)?,
        })
    })?;
    let facts = on.rows(export_facts()).await?;
    gathered.add(facts, |stream, row| {
        let sequence = row.number(3).map_err(S::Dialect::unavailable)?;
        let stored = row.bytes(4).map_err(S::Dialect::unavailable)?;
        let wire = row.number(5).map_err(S::Dialect::unavailable)?;
        Ok(ExportRow::Fact {
            stored: rows::current_page(&stream, sequence, wire, stored)?,
            stream,
            sequence: sequence.unsigned_abs(),
        })
    })
}

/// What the ingesters know, as rows of an export.
///
/// # Errors
///
/// The database's, and a row that is damaged.
pub(crate) async fn export_seen<S: Session + ?Sized>(
    on: &mut S,
) -> Result<Vec<ExportRow>, StoreError> {
    let rows = on.rows(export_facts_seen()).await?;
    let seen = |row| -> Result<ExportRow, sqlx::Error> {
        let row: &_ = row;
        Ok(ExportRow::SeenFact(SeenFact {
            ingester: Stored::text(row, 0)?,
            fact: fact_key(row, 1)?,
            at: rows::instant(Stored::number(row, 3)?),
        }))
    };
    let seen: Result<Vec<_>, _> = rows.iter().map(seen).collect();
    seen.map_err(S::Dialect::unavailable)
}

/// The feeds of `plan` landed, with their facts, and what the ingesters know.
///
/// # Errors
///
/// The database's.
pub(crate) async fn import<S: Session + ?Sized>(
    on: &mut S,
    plan: &ImportPlan,
) -> Result<(), StoreError> {
    for feed in &plan.feeds {
        let line = StreamRef::try_from(&feed.stream)?;
        on.insert(number_on(line, feed.next, feed.place.as_deref()))
            .await?;
        put(on, line, &feed.facts).await?;
    }
    for SeenFact { ingester, fact, at } in &plan.seen_facts {
        let learnt = learn_facts(ingester, std::iter::once(fact), *at);
        on.insert(learnt).await?;
    }
    Ok(())
}
