//! The shop's printer, a machine and no part of the application. It prints what it is
//! asked to under a number, and says whether it has printed a number. Asked twice to
//! print one, it does so twice. Once it has begun, it finishes, whoever asked is there
//! or not. It writes a line for each question, and as it begins and ends to print.
//!
//! It is asked on PRINTER_LISTEN, `0.0.0.0:9100` unless set, and takes PRINTER_TAKES
//! milliseconds for a receipt, none unless set.

use std::collections::BTreeSet;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_embedded::Time as _;
use angzarr_embedded_host::TokioTime;
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> io::Result<()> {
    let at = std::env::var("PRINTER_LISTEN").unwrap_or_else(|_| "0.0.0.0:9100".to_string());
    let takes = std::env::var("PRINTER_TAKES").ok();
    let takes = takes.and_then(|takes| takes.parse().ok()).unwrap_or(0);
    let takes = Duration::from_millis(takes);
    let listener = TcpListener::bind(at).await?;
    let printed = Arc::<Mutex<BTreeSet<String>>>::default();
    loop {
        let (connection, _) = listener.accept().await?;
        let printed = Arc::clone(&printed);
        // Whoever asked and is gone hears nothing.
        tokio::spawn(async move { answers(connection, &printed, takes).await });
    }
}

async fn answers(
    mut connection: TcpStream,
    printed: &Mutex<BTreeSet<String>>,
    takes: Duration,
) -> io::Result<()> {
    let mut question = String::new();
    let mut lines = BufReader::new(&mut connection);
    lines.read_line(&mut question).await?;
    let printed = || printed.lock().unwrap_or_else(PoisonError::into_inner);
    let question: Vec<&str> = question.trim_end().splitn(3, ' ').collect();
    let answer = match question[..] {
        ["printed", number] => {
            let answer = match printed().contains(number) {
                true => "yes",
                false => "no",
            };
            println!("asked {number} {answer}");
            answer
        }
        ["print", number, receipt] => {
            println!("begins {number} {receipt}");
            TokioTime::new().sleep(takes).await;
            println!("printed {number} {receipt}");
            printed().insert(number.to_string());
            "done"
        }
        _ => "what?",
    };
    connection.write_all(format!("{answer}\n").as_bytes()).await
}
