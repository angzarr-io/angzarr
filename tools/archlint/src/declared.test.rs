use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::*;
use crate::model::Scope;
use crate::scan::Scanner;

/// Scans library crates, each `(lib name, [(path, text)])`, under `/ws`.
fn scan(crates: &[(&str, &[(&str, &str)])]) -> Model {
    let files: BTreeMap<PathBuf, String> = (crates.iter())
        .flat_map(|(name, entries)| {
            entries
                .iter()
                .map(move |(p, t)| (Path::new("/ws").join(name).join(p), t.to_string()))
        })
        .collect();
    let mut s = Scanner::in_memory(PathBuf::from("/ws"), files);
    for (name, _) in crates {
        s.add_workspace_crate(name);
        let src = Path::new("/ws").join(name).join("src/lib.rs");
        let known = [(name.to_string(), name.to_string())].into();
        s.add_target(name, &src, Scope::Lib, &known).unwrap();
    }
    s.finish().0
}

fn names(declared: &[Declared]) -> Vec<String> {
    declared
        .iter()
        .map(|d| format!("{}@{}:{}", d.name, d.file.display(), d.line))
        .collect()
}

/// WHY: a host-given capability has one trait: the same `pub trait` name
/// in two crates is two ports for one thing, whichever modules hold them.
#[test]
fn a_pub_trait_name_two_crates_declare_is_a_duplicate() {
    let m = scan(&[
        (
            "a",
            &[
                ("src/lib.rs", "pub mod clock;\npub trait Fs {}"),
                ("src/clock.rs", "pub trait Clock {}"),
            ],
        ),
        (
            "b",
            &[("src/lib.rs", "pub trait Clock {}\npub trait Other {}")],
        ),
    ]);
    let dups = duplicate_traits(&m);
    assert_eq!(dups.keys().copied().collect::<Vec<_>>(), ["Clock"]);
    assert_eq!(
        names(
            &dups["Clock"]
                .iter()
                .map(|d| (*d).clone())
                .collect::<Vec<_>>()
        ),
        ["Clock@a/src/clock.rs:1", "Clock@b/src/lib.rs:1"]
    );
}

/// WHY: only a public trait is a port a host sees: a crate-private trait,
/// a trait twice in one crate, and a trait of test-only code are no
/// duplicate across crates.
#[test]
fn private_same_crate_and_test_only_traits_are_not_duplicates() {
    let m = scan(&[
        (
            "a",
            &[(
                "src/lib.rs",
                "pub(crate) trait Clock {}\npub mod x { pub trait Seam {} }\npub trait Seam {}",
            )],
        ),
        (
            "b",
            &[(
                "src/lib.rs",
                "trait Clock {}\n#[cfg(test)]\nmod tests { pub trait Seam {} }",
            )],
        ),
    ]);
    assert!(duplicate_traits(&m).is_empty(), "{:?}", m.pub_traits);
}

/// WHY: a test seam is a production port, never a field only a test build
/// has: every `#[cfg(test)]` field of library code is reported, named and
/// placed, and a `#[cfg(not(test))]` field or a test-only struct is not.
#[test]
fn cfg_test_fields_of_library_structs_are_reported() {
    let m = scan(&[(
        "a",
        &[(
            "src/lib.rs",
            "pub struct S {\n    a: u8,\n    #[cfg(test)]\n    seam: u8,\n    #[cfg(not(test))]\n    real: u8,\n}\n\
             struct T(u8, #[cfg(test)] u16);\n\
             #[cfg(test)]\nstruct Fake { #[cfg(test)] x: u8 }",
        )],
    )]);
    assert_eq!(
        names(&m.cfg_test_fields),
        ["S.seam@a/src/lib.rs:4", "T.1@a/src/lib.rs:8"]
    );
}
