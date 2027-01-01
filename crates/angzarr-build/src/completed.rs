//! An author's Python with the functions that it lacks put in, read by Python itself
//! before it is written: how a file can be laid out is without end, and what reads it line
//! by line (angzarr-codegen's) is right of most of them. A file that is not surely his with
//! these functions is left as it is, and he is told what to add.

use std::io::Write as _;
use std::path::Path;
use std::process::{Command, Stdio};

use angzarr_codegen::{Completion, Existing, ScaffoldFile};

use crate::BuildError;

/// Reads the three texts, and says what it has found.
const CHECK: &str = include_str!("completed.py");

/// `completion`, composed of `fresh` and `mine`, his file, if Python has the two in it; else
/// with nothing to write, and what he is to add in its notes. `python` runs Python, as
/// [`by_uv`] does.
pub(crate) fn checked(
    python: Command,
    (fresh, mine): (&ScaffoldFile, &str),
    mut completion: Completion,
) -> Result<Completion, BuildError> {
    let Some(made) = &completion.completed else {
        return Ok(completion);
    };
    let said = said(python, [&fresh.source, mine, made])?;
    let mut lines = said.lines();
    match lines.next() {
        Some("fits") => return Ok(completion),
        Some("apart") => completion.notes.lacks = lines.map(str::to_string).collect(),
        // Python does not read his own, so what it lacks is what its lines say.
        _ => {
            let kept = angzarr_codegen::complete(fresh, mine, Existing::Keep);
            completion.notes.lacks = kept.map_err(BuildError::Codegen)?.notes.lacks;
        }
    }
    completion.completed = None;
    Ok(completion)
}

/// Python, run in `root`: the one that uv finds for the project's floor.
pub(crate) fn by_uv(root: &Path) -> Command {
    let mut uv = Command::new("uv");
    uv.args(["run", "--quiet", "--no-project", "--python", ">=3.11"]);
    uv.arg("python").current_dir(root);
    uv
}

/// What [`CHECK`], run by `python`, says of `texts`.
fn said(mut python: Command, texts: [&str; 3]) -> Result<String, BuildError> {
    let failed = |ext_err_txt: String| BuildError::Uv { ext_err_txt };
    python.args(["-I", "-c", CHECK]).stdin(Stdio::piped());
    python.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = python.spawn().map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => BuildError::NotInstalled {
            program: "uv".to_string(),
        },
        _ => failed(e.to_string()),
    })?;
    // All of it is read before a word is said, so neither waits for the other.
    let sent = child.stdin.take().map_or(Ok(()), |mut stdin| {
        texts
            .iter()
            .try_for_each(|text| write!(stdin, "{}\n{text}", text.len()))
    });
    let output = child
        .wait_with_output()
        .map_err(|e| failed(e.to_string()))?;
    if !output.status.success() {
        return Err(failed(
            String::from_utf8_lossy(&output.stderr).trim().to_string(),
        ));
    }
    sent.map_err(|e| failed(e.to_string()))?;
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[cfg(test)]
#[path = "completed.test.rs"]
mod tests;
