//! The example that `angzarr scaffold app <name> --lang python` starts from: the orders of
//! a shop, in one component of each kind, with their logic and their tests. Its files take
//! the places of those that [`super::python_app`] writes of its protos.

use crate::app::AppSeed;
use crate::error::CodegenError;
use crate::scaffold::{Owner, ScaffoldFile};

use super::app::{fill, package, project};

/// The example's protos, each by the name that another would import it by, and its text.
pub const PYTHON_EXAMPLE_PROTOS: &[(&str, &str)] =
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

/// What the files of every application say of the example in this one.
const SAID: &[(&str, &str)] = &[
    ("{about}", ABOUT),
    ("{try}", include_str!("example/try.md")),
    ("{own}", include_str!("example/own.md")),
    ("{data_said}", ", and what its components write"),
    ("{data_env}", "\n        \"{PACKAGE}_DATA\": str(folder),"),
    ("{written}", "orders.db*\nreceipts.txt\n"),
];
const ABOUT: &str = " It is an example to start from: the\n\
     orders of a shop, each paid in time or lapsed. Change it, or put your own in its place.";

/// The files of [`super::python_app`] for the application `seed` of the example's protos,
/// whose descriptor set is `descriptor_set`, with the example's own in their places, its
/// protos among them.
pub fn python_example(
    descriptor_set: &[u8],
    seed: &AppSeed,
    program_version: &str,
) -> Result<Vec<ScaffoldFile>, CodegenError> {
    let protos: Vec<&str> = PYTHON_EXAMPLE_PROTOS
        .iter()
        .map(|(name, _)| *name)
        .collect();
    let mut files = project(
        (descriptor_set, &protos),
        seed,
        (program_version, None),
        SAID,
    )?;
    let package = package(&seed.name);
    let of = |files: &[(&str, &str)], folder: &str| -> Vec<(String, String)> {
        (files.iter())
            .map(|(name, text)| (format!("{folder}/{name}.py"), fill(text, &package)))
            .collect()
    };
    let mut own = of(MODULES, &format!("src/{package}"));
    own.extend(of(TESTS, "tests"));
    for (name, text) in PYTHON_EXAMPLE_PROTOS {
        own.push((format!("{}/{name}", crate::PROTO_DIR), text.to_string()));
    }
    files.retain(|file| own.iter().all(|(path, _)| *path != file.path));
    files.extend(crate::headed_files(
        (own.into_iter())
            .map(|(path, source)| ScaffoldFile::new(String::new(), path, source, Owner::User))
            .collect(),
    ));
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(files)
}
