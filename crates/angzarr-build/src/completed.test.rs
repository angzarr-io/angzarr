//! Why: `--missing` writes into an author's file. However he laid it out, it is to hold all
//! of his and the new functions in his class afterwards, or to be as it was.

use angzarr_codegen::Owner;

use super::*;

const FRESH: &str = "\
from ._gen.domain import (
    Marked,
    Renew,
)
from ._gen.logic import Card


class DefaultCard(Card):
    def lend(self, cmd: Lend, state: State) -> Lent:
        raise NotImplementedError

    def renew(
        self, cmd: Renew, state: State
    ) -> list[Marked]:
        \"\"\"Once more.\"\"\"
        raise NotImplementedError
";

fn fresh() -> ScaffoldFile {
    ScaffoldFile {
        component: "p.v1.Card".to_string(),
        path: "src/shop/card.py".to_string(),
        source: FRESH.to_string(),
        owner: Owner::User,
    }
}

/// `mine` after `--missing`.
fn completed(mine: &str) -> Completion {
    let fresh = fresh();
    let composed = angzarr_codegen::complete(&fresh, mine, Existing::Complete).unwrap();
    checked(Command::new("python3"), (&fresh, mine), composed).unwrap()
}

/// The function of the author's, `indent` in.
fn lend(indent: &str) -> String {
    format!(
        "{indent}def lend(self, cmd: Lend, state: State) -> Lent:\n{indent}{indent}return Lent()\n"
    )
}

/// Why: each of these is a file that runs, and that one reader of lines or another took for
/// something else. All of it is there afterwards, in its order, and the function that it
/// lacked once more, in its class.
#[test]
fn a_file_is_his_own_and_what_it_lacked_however_it_is_laid_out() {
    let copy = "class DefaultCard(Card):\n    def renew(self, cmd: Renew): ...\n";
    let four = lend("    ");
    for mine in [
        format!("class DefaultCard(Card):\n{four}"),
        format!("class DefaultCard(Card):\n{}", lend("\t")),
        format!("class DefaultCard(Card):\n{}", lend("  ")),
        format!("class DefaultCard(Card):\n{}", four.trim_end()),
        format!("class DefaultCard(Card):\n{four}").replace('\n', "\r\n"),
        format!("\"\"\"Mine.\n\n{copy}\"\"\"\nclass DefaultCard(Card):\n{four}"),
        format!(
            "X = '''\n{copy}'''\n\n\n@final\nclass DefaultCard(  # mine\n    Card,\n):\n{four}"
        ),
        format!("class DefaultCard(Card):\n    '''Mine:\n{copy}    '''\n\n{four}"),
        format!("class DefaultCard(Card):\n    # A card.\n{four}    # end\n\n# next\nX = 1\n"),
        format!("class DefaultCard(Card):\n{four}# between\n    at = 1\n\n\ndef renew(): ...\n"),
        format!("class DefaultCard(Card):\n{four}    TEXT = '''\nto here\n'''\n\nY = 2\n"),
        format!("class DefaultCard(Card):\n{four}    at = [\n1,\n]\n"),
        format!("class DefaultCard(Card):\n    if True:\n        def other(self): ...\n{four}"),
        format!("from a import \\\n    Lend\nclass DefaultCard(Card):\n{four}"),
    ] {
        let done = completed(&mine);
        let made = done
            .completed
            .unwrap_or_else(|| panic!("{mine}\n{:?}", done.notes));
        assert!(mine.lines().all(|line| made.contains(line)), "{made}");
        assert_eq!(made.matches("Once more.").count(), 1, "{made}");
        assert!(done.notes.lacks.is_empty(), "{made}");
    }
}

/// Why: what is there in another way than a function of the class's own is there, and a
/// second one would take its place. Where it is not certain that only what is lacking is
/// added, the file is as it was, and its author has the lines to add.
#[test]
fn a_file_that_cannot_be_surely_completed_is_told_what_it_lacks() {
    let four = lend("    ");
    let all = [
        "renew",
        "from ._gen.domain import Marked",
        "from ._gen.domain import Renew",
    ];
    let unplaced = format!("import re; import os\nclass DefaultCard(Card):\n{four}");
    for (mine, lacks) in [
        (
            format!("class DefaultCard(Card):\n{four}    renew = lend\n"),
            &all[..0],
        ),
        (
            format!("class DefaultCard(Card):\n{four}    if X:\n        def renew(self): ...\n"),
            &all[..0],
        ),
        (
            "class DefaultCard(Card): lend = renew = None\n".to_string(),
            &all[..0],
        ),
        (
            "class DefaultCard(Card): lend = None\n".to_string(),
            &all[..],
        ),
        (
            format!(
                "class DefaultCard(Card):\n{four}\n\nclass DefaultCard(DefaultCard):\n    pass\n"
            ),
            &["lend", all[0], all[1], all[2]][..],
        ),
        (unplaced, &all[..]),
        (
            format!("class DefaultCard(Card):\n{four}    x = = 1\n"),
            &all[..1],
        ),
    ] {
        let done = completed(&mine);
        assert_eq!(done.completed, None, "{mine}");
        assert_eq!(done.notes.lacks, lacks, "{mine}");
    }
}

/// Why: a Python that says nothing has found nothing right.
#[test]
fn a_python_that_does_not_run_is_an_error() {
    let fresh = fresh();
    let made = || Completion {
        completed: Some(FRESH.to_string()),
        ..Completion::default()
    };
    let run = |python: Command| checked(python, (&fresh, FRESH), made()).unwrap_err();
    let mut failing = Command::new("sh");
    failing.args(["-c", "cat >/dev/null; echo broken >&2; exit 3", "--"]);
    let broken = BuildError::Uv {
        ext_err_txt: "broken".to_string(),
    };
    assert_eq!(run(failing), broken);
    let missing = BuildError::NotInstalled {
        program: "uv".to_string(),
    };
    assert_eq!(run(Command::new("/no/python")), missing);
}
