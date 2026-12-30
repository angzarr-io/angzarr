//! How the shop's bank (`src/bin/bank.rs`) is asked for its statement: a machine outside the
//! application, on a port. A question is a line, `after <number>`, and its answer a line: the
//! next one of the statement, `<number> <payment> <order> <cents>`, or `none`. Beside that the
//! bank is told what happens there: `paid <payment> <order> <cents>`, answered with the
//! line's number, and `closes` and `opens`, `done`; closed, it answers no question.

use std::io;

use angzarr_embedded::v1::Uuid;
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpStream;

/// The bank at a host and port.
#[derive(Clone, Debug)]
pub struct Bank {
    at: String,
}

/// A line of the statement: a payment, by the bank's own id, for an order.
#[derive(Clone, Debug, PartialEq)]
pub struct Line {
    /// Its number, from 1.
    pub number: u64,
    pub payment: String,
    pub order: Uuid,
    pub cents: u32,
}

impl Default for Bank {
    /// Where the shop's cluster has it.
    fn default() -> Bank {
        Bank::at("bank:9200")
    }
}

impl Bank {
    pub fn at(at: impl Into<String>) -> Bank {
        Bank { at: at.into() }
    }

    /// The line after the one of `number`, or the first; none if nothing more was paid yet.
    ///
    /// # Errors
    ///
    /// The bank was not reached, or what it answered is no line.
    pub async fn after(&self, number: Option<u64>) -> io::Result<Option<Line>> {
        let question = format!("after {}", number.unwrap_or(0));
        let answer = self.asked(&question).await?;
        if answer == "none" {
            return Ok(None);
        }
        let unread = || io::Error::new(io::ErrorKind::InvalidData, answer.clone());
        read(&answer).map(Some).ok_or_else(unread)
    }

    /// `cents` were paid for `order`, a payment that the bank calls `payment`.
    ///
    /// # Errors
    ///
    /// The bank was not reached.
    pub async fn is_paid(&self, payment: &str, order: &Uuid, cents: u32) -> io::Result<()> {
        let told = format!("paid {payment} {order} {cents}");
        self.asked(&told).await.map(drop)
    }

    /// Whether the bank answers no question from now on.
    ///
    /// # Errors
    ///
    /// It was not reached.
    pub async fn is_closed(&self, closed: bool) -> io::Result<()> {
        let told = if closed { "closes" } else { "opens" };
        self.asked(told).await.map(drop)
    }

    async fn asked(&self, question: &str) -> io::Result<String> {
        let mut connection = TcpStream::connect(&self.at).await?;
        let question = format!("{question}\n");
        connection.write_all(question.as_bytes()).await?;
        let mut answer = String::new();
        let read = BufReader::new(connection).read_line(&mut answer).await?;
        match read {
            0 => Err(io::ErrorKind::UnexpectedEof.into()),
            _ => Ok(answer.trim_end().to_string()),
        }
    }
}

/// `answer` as a line of the statement.
fn read(answer: &str) -> Option<Line> {
    let mut parts = answer.split(' ');
    let line = Line {
        number: parts.next()?.parse().ok()?,
        payment: parts.next()?.to_string(),
        order: parts.next()?.parse().ok()?,
        cents: parts.next()?.parse().ok()?,
    };
    parts.next().is_none().then_some(line)
}
