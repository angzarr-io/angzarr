//! How the shop's printer (`src/bin/printer.rs`) is asked: a machine outside the
//! application, on a port. A question is a line, `printed <number>` or
//! `print <number> <text>`, and its answer a line, `yes`, `no` or `done`.

use std::io;

use angzarr_embedded::v1::Uuid;
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpStream;

/// The printer at a host and port.
#[derive(Clone, Debug)]
pub struct Printer {
    at: String,
}

/// The printer was not reached, or went away before it answered.
#[derive(Debug)]
pub struct Away(io::Error);

impl std::fmt::Display for Away {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl From<io::Error> for Away {
    fn from(error: io::Error) -> Away {
        Away(error)
    }
}

/// `key` as the printer is told it.
fn number(key: &Uuid) -> String {
    let bytes = key.value.iter();
    bytes.map(|byte| format!("{byte:02x}")).collect()
}

impl Default for Printer {
    /// Where the shop's cluster has it.
    fn default() -> Printer {
        Printer::at("printer:9100")
    }
}

impl Printer {
    pub fn at(at: impl Into<String>) -> Printer {
        Printer { at: at.into() }
    }

    /// Whether the receipt of `key` is printed.
    pub async fn has_printed(&self, key: &Uuid) -> Result<bool, Away> {
        let question = format!("printed {}", number(key));
        Ok(self.asked(&question).await? == "yes")
    }

    /// Has `receipt` printed for `key`; answered once it is.
    pub async fn print(&self, key: &Uuid, receipt: &str) -> Result<(), Away> {
        let question = format!("print {} {receipt}", number(key));
        self.asked(&question).await.map(drop)
    }

    async fn asked(&self, question: &str) -> Result<String, Away> {
        let mut connection = TcpStream::connect(&self.at).await?;
        connection
            .write_all(format!("{question}\n").as_bytes())
            .await?;
        let mut answer = String::new();
        let read = BufReader::new(connection).read_line(&mut answer).await?;
        match read {
            0 => Err(Away(io::ErrorKind::UnexpectedEof.into())),
            _ => Ok(answer.trim_end().to_string()),
        }
    }
}
