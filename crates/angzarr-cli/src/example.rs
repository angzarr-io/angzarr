//! The example that `angzarr scaffold app <name> --lang python` starts from: the orders of
//! a shop, in one component of each kind, with their logic and their tests. It is a proto
//! and files of an author's, as somebody would write them: the command writes the
//! application of that proto as it does of any other, and these files where the functions
//! without a body would be.

use angzarr_build::{Owner, PROTO_DIR, ScaffoldFile};

/// The example's protos, each by the name that another would import it by, and its text.
pub(crate) const PROTOS: &[(&str, &str)] =
    &[("shop/v1/order.proto", include_str!("example/order.proto"))];

/// The modules of the example's package.
const MODULES: &[(&str, &str)] = &[
    ("__main__", include_str!("example/main.py")),
    ("order", include_str!("example/order.py")),
    ("order_deadline", include_str!("example/order_deadline.py")),
    ("order_list", include_str!("example/order_list.py")),
    ("order_receipt", include_str!("example/order_receipt.py")),
];

/// The example's tests.
const TESTS: &[(&str, &str)] = &[
    ("test_order", include_str!("example/test_order.py")),
    (
        "test_order_deadline",
        include_str!("example/test_order_deadline.py"),
    ),
    (
        "test_order_list",
        include_str!("example/test_order_list.py"),
    ),
    (
        "test_order_receipt",
        include_str!("example/test_order_receipt.py"),
    ),
    ("test_rules", include_str!("example/test_rules.py")),
];

/// What the files of every application have of the example in this one: a file, the line of
/// it that the piece stands after, or its end, and the piece.
const PIECES: &[(&str, &str, &str)] = &[
    (
        "README.md",
        " application in Python.",
        include_str!("example/about.md"),
    ),
    (
        "README.md",
        "# the application; Ctrl-C stops it\n",
        include_str!("example/try.md"),
    ),
    ("README.md", "", include_str!("example/own.md")),
    (".gitignore", "", include_str!("example/gitignore")),
];

/// `files`, the application of [`PROTOS`], with the example's own in their places, its
/// protos among them.
pub(crate) fn begun(mut files: Vec<ScaffoldFile>) -> Vec<ScaffoldFile> {
    let main = files.iter().find_map(|file| {
        let path = file.path.strip_prefix("src/")?;
        path.strip_suffix("/__main__.py").map(str::to_string)
    });
    let package = main.unwrap_or_default();
    let fill = |text: &str| {
        text.replace("{package}", &package)
            .replace("{PACKAGE}", &package.to_uppercase())
    };
    for (path, after, piece) in PIECES {
        for file in files.iter_mut().filter(|file| file.path == *path) {
            let at = file.source.find(after).map(|at| at + after.len());
            let at = at.filter(|_| !after.is_empty());
            file.source
                .insert_str(at.unwrap_or(file.source.len()), &fill(piece));
        }
    }
    let of = |its: &[(&str, &str)], folder: &str| -> Vec<(String, String)> {
        (its.iter())
            .map(|(name, text)| (format!("{folder}/{name}.py"), fill(text)))
            .collect()
    };
    let mut own = of(MODULES, &format!("src/{package}"));
    own.extend(of(TESTS, "tests"));
    // The last that are written: until they are, the same command begins it again.
    let protos = PROTOS.iter();
    own.extend(protos.map(|(name, text)| (format!("{PROTO_DIR}/{name}"), text.to_string())));
    files.retain(|file| own.iter().all(|(path, _)| *path != file.path));
    files.extend(own.into_iter().map(|(path, source)| ScaffoldFile {
        component: String::new(),
        path,
        source,
        owner: Owner::User,
    }));
    files
}
