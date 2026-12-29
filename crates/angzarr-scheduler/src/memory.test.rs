//! The list's table in memory, for the tests that are about something else.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_ports::{Arg, Cause};
use angzarr_embedded::angzarr_proto::BoxFuture;
use angzarr_embedded::markup::AggregateRoot as _;
use angzarr_embedded::{StoreError, Timestamp};

use crate::domain::SchedulerAggregateRoot;
use crate::table::{AlarmTable, SetAlarm};

/// The alarms, by the scheduler's root and their name.
type Rows = BTreeMap<(Vec<u8>, String), SetAlarm>;

/// The table. Its clones are one, as the pools on one database are.
#[derive(Clone, Default)]
pub(crate) struct MemoryAlarms {
    /// None until it is made.
    rows: Arc<Mutex<Option<Rows>>>,
    away: Arc<Mutex<bool>>,
}

fn key(alarm: &SetAlarm) -> (Vec<u8>, String) {
    (root(&alarm.scheduler), alarm.alarm_id.clone())
}

fn root(scheduler: &SchedulerAggregateRoot) -> Vec<u8> {
    scheduler.uuid().value.to_vec()
}

impl MemoryAlarms {
    /// Whether its database is away: every call fails until it is back.
    pub(crate) fn is_away(&self, away: bool) {
        *self.away.lock().expect("no test panics with it") = away;
    }

    pub(crate) fn is_made(&self) -> bool {
        self.rows.lock().expect("no test panics with it").is_some()
    }

    /// `asked` of the rows, as a database answers it.
    fn with<T: Send + 'static>(
        &self,
        asked: impl FnOnce(&mut Rows) -> T,
    ) -> BoxFuture<'_, Result<T, StoreError>> {
        let away = *self.away.lock().expect("no test panics with it");
        let mut rows = self.rows.lock().expect("no test panics with it");
        let rows = rows.as_mut().filter(|_| !away);
        let words = ("ext_err_txt", Arg::Str("no such table".to_string()));
        let answer = rows
            .map(asked)
            .ok_or_else(|| StoreError::transient(Cause::new("memory-alarms-away", vec![words])));
        Box::pin(async move { answer })
    }
}

impl AlarmTable for MemoryAlarms {
    fn make(&self) -> BoxFuture<'_, Result<(), StoreError>> {
        if !*self.away.lock().expect("no test panics with it") {
            let mut rows = self.rows.lock().expect("no test panics with it");
            rows.get_or_insert_default();
        }
        self.with(|_| ())
    }

    fn put(&self, alarm: SetAlarm) -> BoxFuture<'_, Result<(), StoreError>> {
        self.with(|rows| {
            let there = rows.get(&key(&alarm));
            if there.is_none_or(|there| there.armed_at <= alarm.armed_at) {
                rows.insert(key(&alarm), alarm);
            }
        })
    }

    fn remove<'a>(
        &'a self,
        scheduler: &'a SchedulerAggregateRoot,
        alarm_id: &'a str,
        sequence: u64,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        let gone = (root(scheduler), alarm_id.to_string());
        self.with(|rows| rows.retain(|key, alarm| *key != gone || alarm.armed_at >= sequence))
    }

    fn remove_all<'a>(
        &'a self,
        scheduler: &'a SchedulerAggregateRoot,
        sequence: u64,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        let gone = root(scheduler);
        self.with(|rows| rows.retain(|(of, _), alarm| *of != gone || alarm.armed_at >= sequence))
    }

    fn due(&self, now: Timestamp) -> BoxFuture<'_, Result<Vec<SetAlarm>, StoreError>> {
        self.with(|rows| {
            let due = rows.values().filter(|alarm| alarm.at <= now);
            let mut due: Vec<_> = due.cloned().collect();
            due.sort_by_key(|alarm| alarm.at);
            due
        })
    }

    fn next(&self, now: Timestamp) -> BoxFuture<'_, Result<Option<Timestamp>, StoreError>> {
        self.with(|rows| {
            let ahead = rows.values().map(|alarm| alarm.at).filter(|at| *at > now);
            ahead.min()
        })
    }
}
