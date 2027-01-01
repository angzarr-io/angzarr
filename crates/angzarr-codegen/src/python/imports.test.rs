//! Why: `--missing` writes into an author's file, which has to run as it did whatever way
//! he laid out its imports.

use super::{Imports, imports};

const FRESH: &str = "\
from uuid import UUID as PythonUUID

from ._gen.domain import (
    Marked,
    Renew,
    UUID,
)
from ._gen.logic import Card


class DefaultCard(Card):
";

/// Why: a function that is added and names what the file has not imported has an editor
/// and a type checker complain of each name. What is there is left, however the author
/// wrote it, and a name that he gave another is not there.
#[test]
fn what_added_functions_name_is_imported_after_the_authors_imports() {
    let mine = "\
\"\"\"My card: taken
from the box import and all.
\"\"\"

import re
from ._gen.domain import (  # (all of it)
    Lent, Marked as M,
)  # to here
from ._gen.logic import Card

TOP = 1


class DefaultCard(Card):
    from ._gen.domain import Renew
";
    let added = "def renew(self, cmd: Renew, to: PythonUUID) -> list[Marked]:";
    let after = mine.find("\nTOP").expect("there");
    assert_eq!(
        imports(FRESH, mine, added),
        Imports::At(
            after,
            "from uuid import (\n    UUID as PythonUUID,\n)\n\
             from ._gen.domain import (\n    Marked,\n    Renew,\n)\n"
                .to_string()
        )
    );
    let has = "from ._gen.domain import Marked, Renew\n";
    let added = "def renew(self, cmd: Renew) -> list[Marked]:";
    assert_eq!(
        imports(FRESH, has, added),
        Imports::At(has.len(), String::new())
    );
}

/// Why: an import that goes on after a backslash ends on a later line; lines put between
/// the two would leave a file that no longer runs. A name that only a comment has, or a
/// text in quotes, is not imported, and one that an import gives under another is.
#[test]
fn an_import_ends_where_python_ends_it() {
    let added = "def renew(self, cmd: Renew) -> list[Marked]:";
    let all = "from ._gen.domain import (\n    Marked,\n    Renew,\n)\n";
    for (mine, lacks) in [
        ("from ._gen.logic import \\\n    Card\n", all),
        ("from ._gen.logic import Card, \\\r\n    More\r\n", all),
        ("from ._gen.logic import Card  # Marked, Renew\n", all),
        (
            "from x import (\n    Card,  # ) Renew\n    More,  # Marked\n)\n",
            all,
        ),
        (
            "import Renew.more, a.Marked\n",
            "from ._gen.domain import (\n    Marked,\n)\n",
        ),
        ("import a.b as Marked, Renew\n", ""),
        ("from a import b as Renew, \\\n    Marked\n", ""),
        ("from a import(Renew, Marked)\n", ""),
    ] {
        let class = format!("{mine}X = 'import' \\\n    '# no'\n\nclass DefaultCard(Card):\n");
        let expected = Imports::At(mine.len(), lacks.to_string());
        assert_eq!(imports(FRESH, &class, added), expected, "{mine}");
    }
    let quoted = "'''It's\nfrom ._gen.domain import Renew \\''' \n'''\nimport re\n";
    assert_eq!(
        imports(FRESH, quoted, added),
        Imports::At(quoted.len(), all.to_string())
    );
}

/// Why: where it is not certain which statement ends where, the file is left as it is, and
/// its author is given the lines: a wrong guess ends a file that ran.
#[test]
fn a_layout_that_is_not_understood_is_told_the_lines() {
    let added = "def renew(self, cmd: Renew) -> list[Marked]:";
    let lines = [
        "from ._gen.domain import Marked",
        "from ._gen.domain import Renew",
    ];
    for mine in [
        "import re; from a import (\n    b)\n",
        "from a import (\n    b\n",
        "from a import b)\n",
        "X = 'a\nimport re\n",
        "X = \"\"\"a\nimport re\n",
        "import re \\ \nX = 1\n",
    ] {
        let told = Imports::Unplaced(lines.map(String::from).to_vec());
        assert_eq!(imports(FRESH, mine, added), told, "{mine}");
    }
}
