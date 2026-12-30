//! The bank, as an ingester meets it: outside. A customer's payments are on its
//! statement, line by line; and it calls when one came by card, again and again until it
//! hears that the call was taken.

use std::sync::{Arc, Mutex, MutexGuard};

/// One payment, by the bank's own id, for the order whose number the customer gave.
#[derive(Clone, Debug, PartialEq)]
pub struct Payment {
    pub id: String,
    pub order: String,
    pub cents: i64,
}

impl Payment {
    pub fn new(id: &str, order: &str, cents: i64) -> Payment {
        Payment {
            id: id.to_string(),
            order: order.to_string(),
            cents,
        }
    }
}

/// What a line of the statement says.
#[derive(Clone, Debug, PartialEq)]
pub enum Line {
    Paid(Payment),
    /// What the account cost, which no order is about.
    Charge,
}

/// The line went dead.
#[derive(Clone, Copy, Debug)]
pub struct Closed;

impl std::fmt::Display for Closed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("bank-closed")
    }
}

impl std::error::Error for Closed {}

#[derive(Clone, Debug, Default)]
pub struct Bank(Arc<Mutex<Books>>);

#[derive(Debug, Default)]
struct Books {
    statement: Vec<Line>,
    calls: Vec<Payment>,
    closed: bool,
    /// The last line that it gives before it closes, if it is about to.
    last: Option<u64>,
    /// The lines that were read, by their number from 1.
    read: Vec<u64>,
}

impl Bank {
    fn books(&self) -> MutexGuard<'_, Books> {
        self.0.lock().expect("no call panicked")
    }

    /// `line` is on the statement.
    pub fn states(&self, line: Line) {
        self.books().statement.push(line);
    }

    /// It calls about `payment`.
    pub fn calls(&self, payment: Payment) {
        self.books().calls.push(payment);
    }

    /// Whether nobody answers there from now on.
    pub fn closed(&self, closed: bool) {
        let mut books = self.books();
        books.closed = closed;
        books.last = None;
    }

    /// Nobody answers there once line `last` was read.
    pub fn closes_after(&self, last: u64) {
        self.books().last = Some(last);
    }

    /// The number of each line that was read, in the order they were.
    pub fn read(&self) -> Vec<u64> {
        self.books().read.clone()
    }

    /// The calls that nobody took yet.
    pub fn waiting(&self) -> Vec<Payment> {
        self.books().calls.clone()
    }

    /// The lines after the one numbered `after`, or all of them.
    pub async fn lines_after(&self, after: Option<u64>) -> Result<Lines, Closed> {
        match self.books().closed {
            true => Err(Closed),
            false => Ok(Lines {
                bank: self.clone(),
                last: after.unwrap_or(0),
            }),
        }
    }

    /// Its next call, if one waits.
    pub async fn next_call(&self) -> Option<Delivery> {
        let payment = self.books().calls.first()?.clone();
        let bank = self.clone();
        Some(Delivery { bank, payment })
    }
}

/// The statement, as it is read.
pub struct Lines {
    bank: Bank,
    last: u64,
}

impl Lines {
    /// The next line and its number; none at the end.
    pub async fn next(&mut self) -> Result<Option<(u64, Line)>, Closed> {
        let mut books = self.bank.books();
        if books.closed || books.last == Some(self.last) {
            return Err(Closed);
        }
        let at = usize::try_from(self.last).expect("a small number");
        let Some(line) = books.statement.get(at).cloned() else {
            return Ok(None);
        };
        self.last += 1;
        books.read.push(self.last);
        Ok(Some((self.last, line)))
    }
}

/// One call of the bank's.
pub struct Delivery {
    bank: Bank,
    pub payment: Payment,
}

impl Delivery {
    /// The call was taken: the bank does not call again.
    pub async fn ack(self) {
        let calls = &mut self.bank.books().calls;
        calls.retain(|payment| *payment != self.payment);
    }
}
