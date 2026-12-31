//! At a start: the facts that an ingester has yet to send, for an aggregate that this program
//! does not have and does not know to be elsewhere, or that takes their type no more
//! (angzarr-project's `ingesters.md` §5). Nobody can record them, nor end the streams that they
//! are for, so whoever left the aggregate out has to hear of it at once.
//!
//! The start does not wait for it. What waits is read once, by pages, on a task of its own,
//! which ends with the handlers.

use std::collections::BTreeMap;
use std::sync::Arc;

use angzarr_ports::buffer::{fact_of, Buffer};
use angzarr_ports::{DeadLetterStore, PositionKey, Store, StoreError, StreamRef};
use angzarr_proto::v1::{Cover, EventPage};

use super::dead_letters::{self, Kept};
use super::handle::Kernel;
use super::log;
use super::payload::type_name;

/// How many lines, dead letters or facts of one line are read at once.
const PAGE: usize = 100;

/// Tells of what waits in `store` for an aggregate that takes it no more: one line for each
/// ingester and aggregate, at warn. What cannot be read is not counted, and the look
/// ([`Handler::waits_at`](angzarr_bus::event_hub::Handler::waits_at)) tells of it: a line, or
/// a page of dead letters. A store that is away has its other readers say so.
pub(crate) async fn tell<S>(kernel: Kernel, store: Arc<S>)
where
    S: Store + DeadLetterStore + Buffer,
{
    for ingester in kernel.registry().catalog().ingesters() {
        let mut waiting = Waiting {
            kernel: &kernel,
            store: &*store,
            ingester: &ingester,
            facts: BTreeMap::new(),
        };
        let Ok(()) = waiting.count().await else {
            return;
        };
        for (aggregate, facts) in &waiting.facts {
            log::taken_by_none(store.name(), &ingester, (aggregate, *facts));
        }
    }
}

/// What waits for nobody, of one ingester.
struct Waiting<'a, S> {
    kernel: &'a Kernel,
    store: &'a S,
    ingester: &'a str,
    /// How many facts, by the aggregate that they are for.
    facts: BTreeMap<String, u64>,
}

impl<S: Store + DeadLetterStore + Buffer> Waiting<'_, S> {
    async fn count(&mut self) -> Result<(), StoreError> {
        for kept in [Kept::Resting, Kept::GivenAgain] {
            self.count_kept(kept).await;
        }
        let mut last: Option<Cover> = None;
        loop {
            let after = last.as_ref().map(StreamRef::try_from).transpose()?;
            let open = self.store.open_lines(self.ingester, after, PAGE).await?;
            for (line, head) in &open {
                // Its error is that line's; one of the store's meets the next listing too.
                let _ = self.count_on(StreamRef::try_from(line)?, *head).await;
            }
            let is_last = open.len() < PAGE;
            last = open.into_iter().next_back().map(|(line, _)| line);
            if is_last {
                return Ok(());
            }
        }
    }

    /// The dead letters that are `kept` so.
    async fn count_kept(&mut self, kept: Kept) {
        let mut after = None;
        while let Ok(letters) = (kept.page(self.store, (Some(self.ingester), None), after)).await {
            // One that its ingester went on past waits for nothing.
            let held = letters.iter().filter(|letter| !letter.behind);
            held.for_each(|letter| self.add(&letter.event));
            after = letters.last().map(|last| last.id);
            if after.is_none() {
                return;
            }
        }
    }

    /// Those of `line` before `head` that no dead letter has.
    async fn count_on(&mut self, line: StreamRef<'_>, head: u64) -> Result<(), StoreError> {
        let held = dead_letters::on(self.store, (self.ingester, line), |one| !one.behind).await?;
        let mut from = match held {
            Some(letter) => letter.event.plain_sequence() + 1,
            None => {
                let handler = self.ingester;
                let stands = PositionKey {
                    handler,
                    stream: line,
                };
                self.store.position(stands).await?
            }
        };
        while from < head {
            let to = from + PAGE as u64;
            let facts = self.store.buffered_facts(line, from, Some(to)).await?;
            facts.pages.iter().for_each(|page| self.add(page));
            from = to;
        }
        Ok(())
    }

    /// The fact in `page` counted, if nobody takes it.
    fn add(&mut self, page: &EventPage) {
        let Some(book) = fact_of(page).and_then(|kept| kept.fact) else {
            return;
        };
        let aggregate = book.cover.unwrap_or_default().aggregate;
        let payload = book.page.and_then(|page| page.payload).unwrap_or_default();
        let catalog = self.kernel.registry().catalog();
        if !catalog.takes_fact(&aggregate, type_name(&payload.type_url)) {
            *self.facts.entry(aggregate).or_default() += 1;
        }
    }
}
