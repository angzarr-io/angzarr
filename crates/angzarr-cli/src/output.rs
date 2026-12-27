//! What a command answers, and how it ends: its value on stdout, as text or as
//! the one JSON document (cli-support's [`Voice`]), what it noticed and why it
//! failed on stderr or in that document, and the exit it ends with.

use std::io::{self, Write};

use cli_support::{Exit, Failure, Said, Voice};
use coded_diagnostic::Diagnostic;
use presentation::Typed;
use presentation::text::{pad, width};
use serde::Serialize;

/// The program's name, which its failures and its document carry.
pub(crate) const PROG: &str = "angzarr";

/// A value a command answers with: [`Serialize`] is its JSON.
pub(crate) trait Shown: Typed + Serialize {
    /// The value as a person reads it.
    fn text(&self, out: &mut dyn Write) -> io::Result<()>;
}

/// What a command found: its value, what it noticed on the way, and, when the
/// value is itself a failure (a check that found problems), that.
pub(crate) struct Answer<T> {
    pub(crate) value: T,
    pub(crate) notes: Vec<Box<dyn Diagnostic>>,
    pub(crate) failure: Option<Failure>,
}

impl<T> Answer<T> {
    /// `value` alone: nothing noticed, nothing wrong.
    pub(crate) fn of(value: T) -> Answer<T> {
        Answer {
            value,
            notes: Vec::new(),
            failure: None,
        }
    }
}

/// Says `ended` through `voice` and answers how the command ends.
pub(crate) fn finish<T: Shown>(
    voice: &Voice<'_>,
    ended: Result<Answer<T>, Failure>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> io::Result<Exit> {
    let answer = match ended {
        Ok(answer) => answer,
        Err(failure) => {
            voice.say(Said::Failure(&failure), err)?;
            voice.close(out)?;
            return Ok(failure.exit);
        }
    };
    for note in &answer.notes {
        voice.say(Said::Notice(&**note), err)?;
    }
    let mut exit = Exit::OK;
    if let Some(failure) = &answer.failure {
        voice.say(Said::Failure(failure), err)?;
        exit = failure.exit;
    }
    voice.answer_failed(out, &answer.value, |out| answer.value.text(out))?;
    out.flush()?;
    Ok(exit)
}

/// `rows` in columns two spaces apart, no line ending in a space.
pub(crate) fn table(out: &mut dyn Write, rows: &[Vec<String>]) -> io::Result<()> {
    let columns = rows.iter().map(Vec::len).max().unwrap_or(0);
    let widths: Vec<usize> = (0..columns)
        .map(|at| {
            let cells = rows.iter().filter_map(|row| row.get(at));
            cells.map(|cell| width(cell)).max().unwrap_or(0)
        })
        .collect();
    for row in rows {
        let cells: Vec<String> = (row.iter().zip(&widths))
            .map(|(cell, width)| pad(cell, *width))
            .collect();
        writeln!(out, "{}", cells.join("  ").trim_end())?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "output.test.rs"]
mod tests;
