//! The program without its process: a line in, an exit and what was written
//! out.

use file_system::Rooted;

use super::*;

/// `line` run on an empty filesystem, its answer to `out`: the exit and what
/// went to stderr.
fn run_into(line: &str, tty: bool, out: &mut dyn Write) -> (Exit, String) {
    let fs = Rooted::temp().unwrap();
    let world = World {
        fs: &fs,
        scratch: PathBuf::from("/scratch"),
        protoc: PathBuf::from("protoc"),
        probe: &|_| panic!("nothing here is probed"),
    };
    let line: Vec<OsString> = line.split(' ').map(OsString::from).collect();
    let mut err = Vec::new();
    let exit = run(&line, &world, tty, out, &mut err);
    (exit, String::from_utf8(err).unwrap())
}

fn ran(line: &str, tty: bool) -> (Exit, String, String) {
    let mut out = Vec::new();
    let (exit, err) = run_into(line, tty, &mut out);
    (exit, String::from_utf8(out).unwrap(), err)
}

/// Help and the version are answers, on stdout, and no failure.
#[test]
fn help_and_the_version_are_answers() {
    let (exit, out, err) = ran("angzarr --help", false);
    assert_eq!((exit, err.as_str()), (Exit::OK, ""));
    assert!(out.contains("scaffold") && out.contains("lint") && out.contains("probe"));
    let (exit, out, _) = ran("angzarr --version", false);
    let version = concat!("angzarr ", env!("CARGO_PKG_VERSION"), "\n");
    assert_eq!((exit, out.as_str()), (Exit::OK, version));
}

/// A person at a terminal reads words on stderr; a program reading the pipe
/// gets one document on stdout, a refused line included.
#[test]
fn a_line_that_does_not_parse_is_refused_in_the_format_its_reader_takes() {
    let (exit, out, err) = ran("angzarr probe", true);
    assert_eq!((exit, out.as_str()), (Exit::REFUSED, ""));
    assert!(err.contains("<COMPONENT>"), "{err}");
    let (exit, out, err) = ran("angzarr probe", false);
    assert_eq!((exit, err.as_str()), (Exit::REFUSED, ""));
    let document: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(document["error"]["ext"]["exit"], 48);
    let (_, out, err) = ran("angzarr probe --format text", false);
    assert_eq!(out, "");
    assert!(err.contains("<COMPONENT>"), "{err}");
}

/// A writer whose reader has gone.
struct Closed;

impl Write for Closed {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::Error::from(io::ErrorKind::BrokenPipe))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// An answer that nobody got is a failure, and no panic.
#[test]
fn an_answer_that_cannot_be_written_fails_the_command() {
    let (exit, err) = run_into("angzarr --help", true, &mut Closed);
    assert_eq!(exit, Exit::FAILED);
    assert!(err.contains("the answer could not be written"), "{err}");
}
