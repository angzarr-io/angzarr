//! The shop's bank, a machine and no part of the application: it keeps a statement, line by
//! line, and says it to whoever asks (`src/bank.rs`). It knows nothing of who has read what,
//! so that the reader has to. What it is told twice is on the statement twice, as banks do
//! that send a day again. It writes a line for each payment.
//!
//! It is asked on BANK_LISTEN, `0.0.0.0:9200` unless set.

use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{TcpListener, TcpStream};

#[derive(Default)]
struct Books {
    statement: Vec<String>,
    is_closed: bool,
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let at = std::env::var("BANK_LISTEN").unwrap_or_else(|_| "0.0.0.0:9200".to_string());
    let listener = TcpListener::bind(at).await?;
    let books = Arc::<Mutex<Books>>::default();
    loop {
        let (connection, _) = listener.accept().await?;
        let books = Arc::clone(&books);
        // Whoever asked and is gone hears nothing.
        tokio::spawn(async move { answers(connection, &books).await });
    }
}

async fn answers(mut connection: TcpStream, books: &Mutex<Books>) -> io::Result<()> {
    let mut question = String::new();
    let mut lines = BufReader::new(&mut connection);
    lines.read_line(&mut question).await?;
    let answer = {
        let mut books = books.lock().unwrap_or_else(PoisonError::into_inner);
        books.answer(question.trim_end())
    };
    match answer {
        Some(answer) => connection.write_all(format!("{answer}\n").as_bytes()).await,
        None => Ok(()),
    }
}

impl Books {
    /// What `question` is answered; nothing while the bank is closed, or for no question.
    fn answer(&mut self, question: &str) -> Option<String> {
        match question.split_once(' ') {
            Some(("paid", payment)) => {
                println!("paid {payment}");
                self.statement.push(payment.to_string());
                Some(self.statement.len().to_string())
            }
            Some(("after", number)) if !self.is_closed => {
                let number: usize = number.parse().ok()?;
                Some(match self.statement.get(number) {
                    Some(line) => format!("{} {line}", number + 1),
                    None => "none".to_string(),
                })
            }
            None if ["closes", "opens"].contains(&question) => {
                self.is_closed = question == "closes";
                Some("done".to_string())
            }
            _ => None,
        }
    }
}
