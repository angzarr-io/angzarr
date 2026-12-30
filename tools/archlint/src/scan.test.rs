use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use super::*;
use crate::model::{Model, Scope};

const WS: &str = "/ws";

fn files(entries: &[(&str, &str)]) -> BTreeMap<PathBuf, String> {
    entries
        .iter()
        .map(|(p, t)| (Path::new(WS).join(p), t.to_string()))
        .collect()
}

fn known(names: &[&str]) -> BTreeMap<String, String> {
    let own = |name: &&str| (name.to_string(), name.to_string());
    names.iter().map(own).collect()
}

/// Scans one library crate `app` (src/lib.rs) whose code may name `deps`.
fn scan_lib(entries: &[(&str, &str)], deps: &[&str]) -> (Model, Vec<String>) {
    scan_crate("app", entries, deps, Scope::Lib)
}

/// The same of a crate `name`, its code the library's or a test's.
fn scan_crate(
    name: &str,
    entries: &[(&str, &str)],
    deps: &[&str],
    scope: Scope,
) -> (Model, Vec<String>) {
    let mut s = Scanner::in_memory(PathBuf::from(WS), files(entries));
    s.add_workspace_crate(name);
    let mut k = known(deps);
    k.extend(known(&[name]));
    s.add_target(name, &Path::new(WS).join("src/lib.rs"), scope, &k)
        .unwrap();
    s.finish()
}

fn edges(model: &Model) -> Vec<(String, String, Scope)> {
    let set: BTreeSet<_> = model
        .edges
        .iter()
        .map(|e| (e.from.clone(), e.to.clone(), e.scope))
        .collect();
    set.into_iter().collect()
}

fn has(model: &Model, from: &str, to: &str, scope: Scope) -> bool {
    edges(model).contains(&(from.into(), to.into(), scope))
}

#[test]
fn follows_flat_nested_and_path_attr_modules() {
    let (m, warnings) = scan_lib(
        &[
            ("src/lib.rs", "pub mod a; mod b; #[path = \"c.impl.rs\"] mod c; pub mod inline { pub mod deep {} }"),
            ("src/a.rs", "mod sub;"),
            ("src/a/sub.rs", ""),
            ("src/b/mod.rs", "mod x;"),
            ("src/b/x.rs", ""),
            ("src/c.impl.rs", ""),
        ],
        &[],
    );
    assert!(warnings.is_empty(), "{warnings:?}");
    let mods: Vec<&str> = m.modules.keys().map(String::as_str).collect();
    assert_eq!(
        mods,
        vec![
            "app",
            "app::a",
            "app::a::sub",
            "app::b",
            "app::b::x",
            "app::c",
            "app::inline",
            "app::inline::deep"
        ]
    );
    assert_eq!(m.modules["app::c"], PathBuf::from("src/c.impl.rs"));
    assert_eq!(m.modules["app::b::x"], PathBuf::from("src/b/x.rs"));
    assert_eq!(m.modules["app::inline::deep"], PathBuf::from("src/lib.rs"));
}

#[test]
fn missing_module_file_is_a_warning() {
    let (m, warnings) = scan_lib(&[("src/lib.rs", "mod gone;")], &[]);
    assert_eq!(
        warnings,
        vec!["src/lib.rs: module `gone` has no source file".to_string()]
    );
    assert!(!m.modules.contains_key("app::gone"));
}

#[test]
fn unreadable_or_unparsable_root_is_an_error() {
    let mut s = Scanner::in_memory(PathBuf::from(WS), files(&[("src/bad.rs", "fn (")]));
    let err = s
        .add_target(
            "app",
            Path::new("/ws/src/missing.rs"),
            Scope::Lib,
            &known(&[]),
        )
        .unwrap_err();
    assert!(err.contains("cannot read"), "{err}");
    let err = s
        .add_target("app", Path::new("/ws/src/bad.rs"), Scope::Lib, &known(&[]))
        .unwrap_err();
    assert!(err.starts_with("/ws/src/bad.rs:"), "{err}");
}

#[test]
fn resolves_crate_self_super_and_child_paths() {
    let (m, _) = scan_lib(
        &[
            ("src/lib.rs", "pub mod error; pub mod saga; pub mod kernel; pub fn root_fn() {}"),
            ("src/error.rs", "pub mod codes { pub const X: u8 = 1; }"),
            (
                "src/saga.rs",
                "use crate::error::codes; fn f() { let _ = super::kernel::g(); let _ = self::h(); crate::root_fn(); }\nfn h() {}",
            ),
            ("src/kernel.rs", "pub fn g() {} fn k() { let _ = crate::error::codes::X; }"),
        ],
        &[],
    );
    assert!(has(&m, "app::saga", "app::error::codes", Scope::Lib));
    assert!(has(&m, "app::saga", "app::kernel", Scope::Lib));
    assert!(has(&m, "app::saga", "app", Scope::Lib));
    assert!(has(&m, "app::kernel", "app::error::codes", Scope::Lib));
    assert!(
        !edges(&m).iter().any(|(f, t, _)| f == t),
        "self edges dropped"
    );
}

#[test]
fn records_the_line_and_written_path_of_each_reference() {
    let (m, _) = scan_lib(
        &[
            ("src/lib.rs", "pub mod a;\npub mod b;"),
            ("src/a.rs", "\n\nuse crate::b::thing;"),
            ("src/b.rs", ""),
        ],
        &[],
    );
    let e = m.edges.iter().find(|e| e.from == "app::a").unwrap();
    assert_eq!(e.to, "app::b");
    assert_eq!(e.line, 3);
    assert_eq!(e.file, PathBuf::from("src/a.rs"));
    assert_eq!(e.via, "crate::b::thing");
}

#[test]
fn resolves_through_reexport_aliases() {
    let (m, _) = scan_lib(
        &[
            (
                "src/lib.rs",
                "pub mod proto; pub mod saga; pub use proto::v1 as pb;",
            ),
            ("src/proto.rs", "pub mod v1 { pub struct Book; }"),
            ("src/saga.rs", "use crate::pb; fn f(_: pb::Book) {}"),
        ],
        &[],
    );
    assert!(has(&m, "app::saga", "app::proto::v1", Scope::Lib));
    assert!(has(&m, "app", "app::proto::v1", Scope::Lib));
    assert!(
        !has(&m, "app::saga", "app", Scope::Lib),
        "alias resolves past the root"
    );
}

#[test]
fn resolves_alias_chains_into_external_crates() {
    let (m, _) = scan_lib(
        &[
            ("src/lib.rs", "pub mod a; pub use prost as wire;"),
            (
                "src/a.rs",
                "fn f() { let _ = crate::wire::Message::decode; }",
            ),
        ],
        &["prost"],
    );
    assert!(has(&m, "app::a", "prost::Message::decode", Scope::Lib));
}

#[test]
fn external_paths_need_a_known_crate_name() {
    let (m, _) = scan_lib(
        &[("src/lib.rs", "use std::ffi::c_void; use prost::Message; fn f() { let _ = HashMap::new(); let _ = Local::X; }")],
        &["prost"],
    );
    let targets: Vec<String> = edges(&m).into_iter().map(|(_, t, _)| t).collect();
    assert!(targets.contains(&"prost::Message".to_string()));
    assert!(!targets
        .iter()
        .any(|t| t.starts_with("HashMap") || t.starts_with("Local")));
    let (m, _) = scan_lib(&[("src/lib.rs", "use std::ffi::c_void;")], &["std"]);
    assert!(has(&m, "app", "std::ffi::c_void", Scope::Lib));
}

#[test]
fn leading_colon_paths_are_crate_paths() {
    let (m, _) = scan_lib(
        &[("src/lib.rs", "fn f() { let _ = ::unknown_crate::x(); }")],
        &[],
    );
    assert!(has(&m, "app", "unknown_crate::x", Scope::Lib));
}

#[test]
fn flattens_use_groups_globs_self_and_renames() {
    let (m, _) = scan_lib(
        &[
            ("src/lib.rs", "pub mod a; pub mod b; pub mod c; pub mod d; mod user;"),
            ("src/a.rs", ""),
            ("src/b.rs", "pub mod inner {}"),
            ("src/c.rs", ""),
            ("src/d.rs", ""),
            (
                "src/user.rs",
                "use crate::{a::{self}, b::inner as renamed, c::*}; use crate::d::Thing as _; fn f() { let _ = renamed::X; }",
            ),
        ],
        &[],
    );
    for to in ["app::a", "app::b::inner", "app::c", "app::d"] {
        assert!(
            has(&m, "app::user", to, Scope::Lib),
            "missing {to}: {:?}",
            edges(&m)
        );
    }
}

#[test]
fn cfg_test_items_and_modules_are_test_scope() {
    let (m, _) = scan_lib(
        &[
            (
                "src/lib.rs",
                "pub mod a; pub mod b; pub mod c;\n#[cfg(test)] mod tests { use crate::a::X; }\n#[cfg(test)] fn helper() { crate::b::y(); }\n#[cfg(not(test))] fn real() { crate::c::z(); }\nstruct S; impl S { #[cfg(test)] fn t() { crate::c::w(); } }",
            ),
            ("src/a.rs", ""),
            ("src/b.rs", ""),
            ("src/c.rs", ""),
        ],
        &[],
    );
    assert!(has(&m, "app::tests", "app::a", Scope::Test));
    assert!(has(&m, "app", "app::b", Scope::Test));
    assert!(has(&m, "app", "app::c", Scope::Lib));
    assert!(has(&m, "app", "app::c", Scope::Test));
    assert!(!has(&m, "app", "app::b", Scope::Lib));
}

#[test]
fn cfg_test_module_files_inherit_test_scope() {
    let (m, _) = scan_lib(
        &[
            (
                "src/lib.rs",
                "pub mod a;\n#[cfg(test)]\n#[path = \"lib.test.rs\"]\nmod lib_tests;",
            ),
            ("src/a.rs", ""),
            ("src/lib.test.rs", "use crate::a::X;"),
        ],
        &[],
    );
    assert!(has(&m, "app::lib_tests", "app::a", Scope::Test));
    assert!(!has(&m, "app::lib_tests", "app::a", Scope::Lib));
}

#[test]
fn paths_inside_macro_arguments_are_references() {
    let (m, _) = scan_lib(
        &[
            (
                "src/lib.rs",
                "pub mod a; fn f() { assert_eq!(crate::a::x(), 1); let _ = vec![crate::a::y()]; }",
            ),
            ("src/a.rs", ""),
        ],
        &[],
    );
    assert!(has(&m, "app", "app::a", Scope::Lib));
}

/// Why: `tokio::select!` holds arms, not expressions, and a wait on tokio's own
/// timer stood in one unseen.
#[test]
fn paths_inside_a_macro_of_another_syntax_are_references() {
    let (m, _) = scan_lib(
        &[(
            "src/lib.rs",
            "use std::thread as t; async fn f() { m! { _ = g() => {} _ = tokio::time::sleep(s) => { t::sleep(s) } } }",
        )],
        &["std", "tokio"],
    );
    assert!(has(&m, "app", "tokio::time::sleep", Scope::Lib));
    assert!(has(&m, "app", "std::thread::sleep", Scope::Lib));
}

#[test]
fn cross_crate_paths_walk_into_workspace_crates() {
    let mut s = Scanner::in_memory(
        PathBuf::from(WS),
        files(&[
            ("core/src/lib.rs", "pub mod error; pub use error::Coded;"),
            ("core/src/error.rs", "pub struct Coded;"),
            (
                "ffi/src/lib.rs",
                "use core_crate::error::Coded; fn f(_: core_crate::Coded) {}",
            ),
        ]),
    );
    s.add_workspace_crate("core_crate");
    s.add_workspace_crate("ffi");
    s.add_target(
        "core_crate",
        Path::new("/ws/core/src/lib.rs"),
        Scope::Lib,
        &known(&["core_crate"]),
    )
    .unwrap();
    s.add_target(
        "ffi",
        Path::new("/ws/ffi/src/lib.rs"),
        Scope::Lib,
        &known(&["ffi", "core_crate"]),
    )
    .unwrap();
    let (m, _) = s.finish();
    assert!(has(&m, "ffi", "core_crate::error", Scope::Lib));
    assert!(
        has(&m, "ffi", "core_crate", Scope::Lib),
        "re-export ends at the re-exporting module"
    );
    assert_eq!(
        edges(&m).iter().filter(|(f, _, _)| f == "ffi").count(),
        2,
        "{:?}",
        edges(&m)
    );
    assert!(m.workspace_crates.contains("ffi"));
}

#[test]
fn manifest_edges_are_kept_with_relative_manifest_paths() {
    let mut s = Scanner::in_memory(PathBuf::from(WS), BTreeMap::new());
    s.add_manifest_edge(
        "app",
        "dep",
        Scope::Test,
        Path::new("/ws/crates/app/Cargo.toml"),
        "[dependencies] dep",
    );
    let (m, _) = s.finish();
    assert_eq!(m.edges.len(), 1);
    assert_eq!(m.edges[0].file, PathBuf::from("crates/app/Cargo.toml"));
    assert_eq!(m.edges[0].scope, Scope::Test);
    assert_eq!(m.edges[0].via, "[dependencies] dep");
}

#[test]
fn relative_normalises_dot_segments() {
    let fs = std::sync::Arc::new(file_system::Rooted::temp().unwrap());
    let s = Scanner::new(fs, PathBuf::from("/ws"));
    assert_eq!(
        s.relative(Path::new("/ws/crates/a/../b/./c")),
        PathBuf::from("crates/b/c")
    );
    assert_eq!(
        s.relative(Path::new("/elsewhere/x")),
        PathBuf::from("/elsewhere/x")
    );
}

#[test]
fn super_at_the_root_stays_at_the_root() {
    assert_eq!(parent_of("app", "app"), "app");
    assert_eq!(parent_of("app::a::b", "app"), "app::a");
}

#[test]
fn is_cfg_test_recognises_test_gates_only() {
    let attrs = |src: &str| -> Vec<Attribute> {
        let item: syn::ItemFn = syn::parse_str(&format!("{src} fn f() {{}}")).unwrap();
        item.attrs
    };
    assert!(is_cfg_test(&attrs("#[cfg(test)]")));
    assert!(is_cfg_test(&attrs("#[cfg(all(test, feature = \"x\"))]")));
    assert!(!is_cfg_test(&attrs("#[cfg(not(test))]")));
    assert!(!is_cfg_test(&attrs("#[cfg(feature = \"testing\")]")));
    assert!(!is_cfg_test(&attrs("#[test]")));
    assert!(!is_cfg_test(&attrs("#[doc = \"test\"]")));
}

#[test]
fn workspace_crate_names_resolve_without_a_declared_dependency() {
    let mut s = Scanner::in_memory(
        PathBuf::from(WS),
        files(&[
            ("core/src/lib.rs", "use ffi::Buf;"),
            ("ffi/src/lib.rs", "pub struct Buf;"),
        ]),
    );
    s.add_workspace_crate("core_crate");
    s.add_workspace_crate("ffi");
    s.add_target(
        "core_crate",
        Path::new("/ws/core/src/lib.rs"),
        Scope::Lib,
        &known(&["core_crate"]),
    )
    .unwrap();
    s.add_target(
        "ffi",
        Path::new("/ws/ffi/src/lib.rs"),
        Scope::Lib,
        &known(&["ffi"]),
    )
    .unwrap();
    let (m, _) = s.finish();
    assert!(has(&m, "core_crate", "ffi", Scope::Lib), "{:?}", edges(&m));
}

#[test]
fn path_attr_module_children_resolve_beside_its_file() {
    let (m, warnings) = scan_lib(
        &[
            ("src/lib.rs", "#[path = \"impl/c.rs\"] mod c;"),
            ("src/impl/c.rs", "mod d;"),
            ("src/impl/d.rs", ""),
        ],
        &[],
    );
    assert!(warnings.is_empty(), "{warnings:?}");
    assert_eq!(m.modules["app::c::d"], PathBuf::from("src/impl/d.rs"));
}

#[test]
fn self_paths_descend_into_child_modules() {
    let (m, _) = scan_lib(
        &[
            ("src/lib.rs", "pub mod a; fn f() { self::a::x(); }"),
            ("src/a.rs", ""),
        ],
        &[],
    );
    assert!(has(&m, "app", "app::a", Scope::Lib), "{:?}", edges(&m));
}

#[test]
fn imported_module_names_resolve_in_later_paths() {
    let (m, _) = scan_lib(
        &[
            ("src/lib.rs", "pub mod b; pub mod user;"),
            ("src/b.rs", "pub mod inner {}"),
            ("src/user.rs", "use crate::b;\nfn f() { b::inner::x(); }"),
        ],
        &[],
    );
    let e = m
        .edges
        .iter()
        .find(|e| e.from == "app::user" && e.to == "app::b::inner")
        .expect("alias-resolved edge");
    assert_eq!(e.line, 2);
}

#[test]
fn use_self_imports_the_parent_name() {
    let (m, _) = scan_lib(
        &[
            ("src/lib.rs", "pub mod b; pub mod user;"),
            ("src/b.rs", "pub mod inner {}"),
            (
                "src/user.rs",
                "use crate::b::{self};\nfn f() { b::inner::x(); }",
            ),
        ],
        &[],
    );
    assert!(
        has(&m, "app::user", "app::b::inner", Scope::Lib),
        "{:?}",
        edges(&m)
    );
}

#[test]
fn cyclic_aliases_terminate() {
    let (m, _) = scan_lib(
        &[(
            "src/lib.rs",
            "pub mod m { pub use self::b as a; pub use self::a as b; }\nfn f() { crate::m::a::x(); m::b::y(); }",
        )],
        &[],
    );
    assert!(has(&m, "app", "app::m", Scope::Lib), "{:?}", edges(&m));
}

#[test]
fn bare_identifiers_are_not_module_references() {
    let (m, _) = scan_lib(
        &[
            ("src/lib.rs", "pub mod saga; fn f(saga: u8) -> u8 { saga }"),
            ("src/saga.rs", ""),
        ],
        &[],
    );
    assert!(edges(&m).is_empty(), "{:?}", edges(&m));
}

#[test]
fn unscanned_workspace_crates_keep_the_written_path() {
    let mut s = Scanner::in_memory(
        PathBuf::from(WS),
        files(&[("src/lib.rs", "use tool::a::b;")]),
    );
    s.add_workspace_crate("app");
    s.add_workspace_crate("tool");
    s.add_target(
        "app",
        Path::new("/ws/src/lib.rs"),
        Scope::Lib,
        &known(&["app"]),
    )
    .unwrap();
    let (m, _) = s.finish();
    assert!(has(&m, "app", "tool::a::b", Scope::Lib), "{:?}", edges(&m));
}

#[test]
fn nested_uses_inside_bodies_are_references() {
    let (m, _) = scan_lib(
        &[
            ("src/lib.rs", "pub mod a; fn f() { use crate::a::X; }"),
            ("src/a.rs", ""),
        ],
        &[],
    );
    assert!(has(&m, "app", "app::a", Scope::Lib), "{:?}", edges(&m));
}

#[test]
fn cfg_test_on_any_item_kind_is_test_scope() {
    let (m, _) = scan_lib(
        &[
            (
                "src/lib.rs",
                "pub mod a;
                 #[cfg(test)] const C: crate::a::T1 = 0;
                 #[cfg(test)] enum E { V(crate::a::T2) }
                 #[cfg(test)] extern \"C\" { fn g(x: crate::a::T3); }
                 #[cfg(test)] impl crate::a::T4 {}
                 #[cfg(test)] m!(crate::a::t5());
                 #[cfg(test)] static S: crate::a::T6 = 0;
                 #[cfg(test)] struct St(crate::a::T7);
                 #[cfg(test)] trait Tr: crate::a::T8 {}
                 #[cfg(test)] type Ty = crate::a::T9;
                 #[cfg(test)] union U { f: crate::a::T10 }
                 #[cfg(test)] use crate::a::T11;
                 #[cfg(test)] fn h() { crate::a::t12(); }
                 struct I; impl Tr for I {
                     #[cfg(test)] const K: crate::a::T13 = 0;
                     #[cfg(test)] type A = crate::a::T14;
                 }",
            ),
            ("src/a.rs", ""),
        ],
        &[],
    );
    let lib: Vec<_> = m
        .edges
        .iter()
        .filter(|e| e.scope == Scope::Lib && e.to == "app::a")
        .map(|e| e.via.clone())
        .collect();
    assert!(lib.is_empty(), "lib-scope edges: {lib:?}");
    let test = m
        .edges
        .iter()
        .filter(|e| e.scope == Scope::Test && e.to == "app::a")
        .count();
    assert_eq!(test, 14, "{:?}", m.edges);
}

#[test]
fn self_referential_use_aliases_terminate() {
    let (m, _) = scan_lib(
        &[(
            "src/lib.rs",
            "pub mod m { use a as b; use b as a; fn f() { a::x(); } }",
        )],
        &[],
    );
    assert!(m.modules.contains_key("app::m"));
}

/// A module whose `fn f` (line 1) reaches `crate::t` through a chain of
/// `hops` aliases, declared one per following line.
fn alias_chain(hops: usize) -> Model {
    let mut src = String::from("pub mod t {}\npub mod m { fn f() { a0::x(); }\n");
    for i in 0..hops - 1 {
        src.push_str(&format!("use a{} as a{i};\n", i + 1));
    }
    src.push_str(&format!("use crate::t as a{};\n}}", hops - 1));
    scan_lib(&[("src/lib.rs", src.as_str())], &[]).0
}

#[test]
fn alias_chains_resolve_up_to_the_depth_bound() {
    let reaches = |m: &Model| m.edges.iter().any(|e| e.line == 2 && e.to == "app::t");
    assert!(
        reaches(&alias_chain(ALIAS_DEPTH)),
        "{:?}",
        alias_chain(ALIAS_DEPTH).edges
    );
    assert!(!reaches(&alias_chain(ALIAS_DEPTH + 1)));
}

/// Like [`alias_chain`], but the last of `hops` first-segment aliases names
/// a path whose later segments are aliases too (`self::b::c`, with `b` an
/// alias of the child module `n` and `c` an alias in `n` of `crate::t`): a
/// chain of `hops + 2` aliases, the last two followed mid-path.
fn mid_path_alias_chain(hops: usize) -> Model {
    let mut src = String::from(
        "pub mod t {}\npub mod m { fn f() { a0::x(); }\npub mod n { use crate::t as c; }\nuse self::n as b;\n",
    );
    for i in 0..hops - 1 {
        src.push_str(&format!("use a{} as a{i};\n", i + 1));
    }
    src.push_str(&format!("use self::b::c as a{};\n}}", hops - 1));
    scan_lib(&[("src/lib.rs", src.as_str())], &[]).0
}

// An alias followed mid-path counts toward the same bound as one in first
// position, and so does each alias after it.
#[test]
fn mid_path_aliases_count_toward_the_depth_bound() {
    let reaches = |m: &Model| m.edges.iter().any(|e| e.line == 2 && e.to == "app::t");
    assert!(
        reaches(&mid_path_alias_chain(ALIAS_DEPTH - 2)),
        "{:?}",
        mid_path_alias_chain(ALIAS_DEPTH - 2).edges
    );
    assert!(!reaches(&mid_path_alias_chain(ALIAS_DEPTH - 1)));
}

/// Library code that reads a clock or waits by itself, in each spelling that
/// Rust has for it.
const TIMES_ITSELF: &[&str] = &[
    "fn f() { std::time::Instant::now(); }",
    "use std::time; fn f() { time::SystemTime::now(); }",
    "use std::time::*; fn f() { Instant::now(); }",
    "use std::*; fn f() { time::Instant::now(); }",
    "fn f() { use std::time::SystemTime; SystemTime::now(); }",
    "type Clock = std::time::SystemTime; fn f() { Clock::now(); }",
    "use std::time::SystemTime; fn f() { <SystemTime>::now(); }",
    "use std::time::UNIX_EPOCH; fn f() { UNIX_EPOCH.elapsed(); }",
    "fn f() { std::thread::sleep(SPAN); }",
    "use std::thread; fn f() { thread::sleep(SPAN); }",
    "use std::thread::*; fn f() { sleep(SPAN); }",
    "use std::thread::sleep as nap; fn f() { nap(SPAN); }",
    "fn f() { use std::thread as t; t::sleep(SPAN); }",
    "fn f() { std::thread::park_timeout(SPAN); }",
    "use std::sync::Condvar; fn f(c: &Condvar) { c.wait_timeout(HELD, SPAN); }",
    "use std::sync::*; fn f(c: &Condvar) { c.wait_timeout(HELD, SPAN); }",
    "fn f(r: &std::sync::mpsc::Receiver<()>) { r.recv_timeout(SPAN); }",
    "async fn f() { tokio::time::sleep(SPAN).await; }",
    "async fn f() { tokio::select! { _ = tokio::time::sleep(SPAN) => {} } }",
    "fn f() { uuid::Uuid::now_v7(); }",
    "use uuid::Uuid as Id; fn f() { Id::now_v1(NODE); }",
    "use uuid::Uuid; fn f() { <Uuid>::now_v6(NODE); }",
    "fn f() { <uuid::Uuid>::now_v7(); }",
    "type Id = uuid::Uuid; fn f() { Id::now_v7(); }",
    "fn f() { type Id = uuid::Uuid; Id::now_v7(); }",
    "use uuid as u; fn f() { u::Uuid::now_v7(); }",
    "fn f() { use uuid as u; u::Uuid::now_v7(); }",
    "extern crate uuid as u; fn f() { u::Uuid::now_v7(); }",
    "fn f() { extern crate uuid as u; u::Uuid::now_v7(); }",
    "use uuid::Timestamp; fn f() { Timestamp::now(CONTEXT); }",
    "fn f() { uuid::timestamp::Timestamp::now(CONTEXT); }",
    "use uuid::timestamp::*; fn f() { Timestamp::now(CONTEXT); }",
    "use uuid::v1::Timestamp; fn f() { Timestamp::now(CONTEXT); }",
    "extern crate std as s; fn f() { s::time::Instant::now(); }",
    "fn f() { extern crate std as s; s::thread::sleep(SPAN); }",
    "fn f() { uuid::Timestamp::now(CONTEXT); }",
    "fn f() { uuid::v1::Timestamp::now(CONTEXT); }",
    "use uuid::v1::*; fn f() { Timestamp::now(CONTEXT); }",
    "use uuid::NonNilUuid; fn f() { NonNilUuid::now_v7(); }",
    "use uuid::Uuid; mod a { use super::*; fn f() { Uuid::now_v7(); } }",
    "mod a { pub use uuid::Uuid; } mod b { use crate::a::*; fn f() { Uuid::now_v7(); } }",
    "mod a { pub use uuid::Uuid as Id; } mod b { pub use crate::a::*; } use b::*; fn f() { Id::now_v7(); }",
];

/// Library code that waits for nothing: spans, threads, channels, and an id made
/// from a time that it was given.
const TIMES_NOTHING: &[&str] = &[
    "use std::time::Duration; const SPAN: Duration = Duration::from_secs(1);",
    "fn f() { std::thread::spawn(f); }",
    "use std::sync::{Arc, Mutex}; fn f(m: &Mutex<()>) { m.lock(); }",
    "use tokio::sync::mpsc; async fn f(r: &mut mpsc::Receiver<()>) { r.recv().await; }",
    "use uuid::Uuid; fn f() { Uuid::new_v5(&SPACE, NAME); }",
    "use uuid::{NoContext, Timestamp, Uuid}; fn f(s: u64) { Uuid::new_v7(Timestamp::from_unix(NoContext, s, 0)); }",
    "fn f(at: uuid::Timestamp) -> uuid::Uuid { uuid::Uuid::new_v7(at) }",
    "use uuid::timestamp::Timestamp; fn f(at: Timestamp) { at.to_unix(); }",
];

/// The rules of the workspace's own `archlint-time.toml`, without the modules
/// that they except, which no planted source holds.
fn time_rules() -> crate::rules::RulesFile {
    let mut file = crate::rules::parse(include_str!("../../../archlint-time.toml")).unwrap();
    for rule in &mut file.rules {
        rule.except.clear();
    }
    file
}

/// Why (rulings 494 and 495): one clock of angzarr's own is time that no host
/// can move, and a check that a glob or an alias gets past does not hold.
#[test]
fn code_that_times_itself_is_refused_however_it_is_spelled() {
    let rules = time_rules();
    let broken = |line: &str| {
        let (model, _) = scan_lib(&[("src/lib.rs", line)], &["std", "tokio", "uuid"]);
        crate::rules::check(&rules, &model).len()
    };
    let past: Vec<&&str> = (TIMES_ITSELF.iter())
        .filter(|line| broken(line) == 0)
        .collect();
    assert!(past.is_empty(), "let through: {past:#?}");
    for line in TIMES_NOTHING {
        assert_eq!(broken(line), 0, "{line}");
    }
}

/// Why (ruling 493): an application adds the scheduler, or leaves it out. A crate
/// of angzarr's that named it, by a path or in its manifest alone, would bring it
/// to every application.
#[test]
fn a_crate_that_names_the_scheduler_is_refused() {
    let rules = include_str!("../../../archlint-scheduler.toml");
    let rules = crate::rules::parse(rules).unwrap();
    let broken = |line: &str| {
        let (model, _) = scan_lib(
            &[("src/lib.rs", line)],
            &["std", "angzarr_scheduler", "angzarr_scheduler_pod"],
        );
        crate::rules::check(&rules, &model).len()
    };
    assert_eq!(broken("use angzarr_scheduler::register;"), 1);
    assert_eq!(broken("fn f() { angzarr_scheduler::scheduler_of(&t); }"), 1);
    assert_eq!(broken("mod angzarr_scheduler {} use std::fmt;"), 0);
    assert_eq!(broken("use angzarr_scheduler_pod::program;"), 1);
}

/// A breach for each name that `archlint-layers.toml` denies: the rule, the crate it is
/// planted in, and what that names.
const LAYERS_BROKEN: &[(&str, &str, &str)] = &[
    ("embedded-is-a-leaf", "angzarr_scheduler", "angzarr_app::App"),
    ("the-conformance-tier-is-no-application", "angzarr_embedded_conformance", "angzarr_app::App"),
    ("the-sidecar-is-a-leaf", "angzarr_embedded_host", "angzarr_coordinator_app::run"),
    ("the-core-knows-no-pod", "angzarr_embedded_serve", "angzarr_component_serve::serve"),
    ("the-core-names-no-database", "angzarr_scheduler", "angzarr_store_postgres::PostgresTables"),
    ("the-core-names-no-database", "angzarr_embedded_host", "angzarr_store_sqlite::SqliteStore"),
    ("the-core-names-no-database", "angzarr_embedded_host", "sqlite_store_opener::open"),
    ("the-core-names-no-database", "angzarr_embedded", "sqlx::query"),
    ("sql-is-the-stores-and-the-alarm-list-s", "angzarr_embedded", "angzarr_store_sql::Session"),
    ("sql-is-the-stores-and-the-alarm-list-s", "angzarr_reads", "sea_query::Query"),
    ("a-broker-is-its-adapter-s", "angzarr_bus", "async_nats::Client"),
    ("a-broker-is-its-adapter-s", "angzarr_embedded_host", "lapin::Connection"),
    ("the-kernel-knows-no-transport", "angzarr_reads", "angzarr_coordinator_grpc::Listener"),
    ("the-kernel-knows-no-transport", "angzarr_embedded", "angzarr_embedded_host::App"),
    ("the-kernel-knows-no-transport", "angzarr_embedded", "angzarr_embedded_serve::Serve"),
    (
        "the-kernel-knows-no-transport",
        "angzarr_embedded",
        "angzarr_proto_transport_distributed::v1::event_stream_service_client::EventStreamServiceClient",
    ),
    (
        "the-kernel-knows-no-transport",
        "angzarr_coordinator",
        "angzarr_proto_transport_distributed::v1::event_stream_service_server::EventStreamService",
    ),
    ("the-kernel-knows-no-transport", "angzarr_router", "angzarr_proto_transport_embedded::v1"),
    ("the-kernel-knows-no-transport", "angzarr_embedded", "angzarr_store_remote::RemoteStore"),
    ("the-kernel-knows-no-transport", "angzarr_bus", "hyper::Request"),
    ("the-kernel-knows-no-transport", "angzarr_ports", "tonic::Status"),
    ("the-sidecar-wires-and-decides-nothing", "angzarr_component_serve", "angzarr_coordinator_base::rules"),
    ("the-sidecar-wires-and-decides-nothing", "angzarr_coordinator_app", "angzarr_router::Router"),
    ("the-sidecar-wires-and-decides-nothing", "angzarr_coordinator_app", "angzarr_store_sqlite::SqliteStore"),
    ("an-adapter-knows-its-port-alone", "angzarr_bus_nats", "angzarr_embedded::Kernel"),
    ("an-adapter-knows-its-port-alone", "angzarr_store_postgres", "angzarr_embedded_host::App"),
    ("an-adapter-knows-its-port-alone", "angzarr_otel", "angzarr_embedded_serve::Serve"),
    ("an-adapter-knows-its-port-alone", "angzarr_store_sql", "angzarr_router::Router"),
];

/// The rules of the workspace's own `archlint-layers.toml` that a `line` in the library,
/// or a test, of `planted_in` breaks.
fn layers_broken(planted_in: &str, line: &str, scope: Scope) -> BTreeSet<String> {
    let rules = include_str!("../../../archlint-layers.toml");
    let rules = crate::rules::parse(rules).unwrap();
    let named: Vec<&str> = LAYERS_BROKEN
        .iter()
        .map(|(_, _, path)| crate_of(path))
        .collect();
    let (model, _) = scan_crate(planted_in, &[("src/lib.rs", line)], &named, scope);
    let broken = crate::rules::check(&rules, &model);
    broken.iter().map(|one| one.rule.name.clone()).collect()
}

fn crate_of(path: &str) -> &str {
    path.split("::").next().unwrap()
}

/// Why (rulings 756 to 758): what is done a second way for a pod is right in one form and
/// wrong in the other, and a core that opened a database would be one application's. Each
/// name that the layers deny is shown to be refused, so that one misspelled is found.
#[test]
fn a_crate_that_reaches_over_its_layer_is_refused() {
    for (rule, planted_in, path) in LAYERS_BROKEN {
        let broken = layers_broken(planted_in, &format!("use {path};"), Scope::Lib);
        assert!(
            broken.contains(*rule),
            "{planted_in} names {path}: {broken:?}"
        );
    }
    let rules = include_str!("../../../archlint-layers.toml");
    for rule in crate::rules::parse(rules).unwrap().rules {
        for denied in &rule.deny {
            let refuses = |(of, _, path): &(&str, &str, &str)| {
                *of == rule.name && crate::rules::matches(denied, path)
            };
            assert!(LAYERS_BROKEN.iter().any(refuses), "{}: {denied}", rule.name);
        }
    }
}

/// Why: a rule that refused what its layer is for would be excepted away. A leaf opens its
/// database, a test opens the one that it runs over, and the kernel answers in the
/// messages of the distributed transport. No test reaches up to a leaf.
#[test]
fn what_a_layer_is_for_is_let_through() {
    let broken = |planted_in: &str, path: &str, scope: Scope| {
        layers_broken(planted_in, &format!("use {path};"), scope).len()
    };
    let messages = "angzarr_proto_transport_distributed::v1::CatchUpRequest";
    assert_eq!(
        broken(
            "angzarr_app",
            "angzarr_store_sqlite::SqliteStore",
            Scope::Lib
        ),
        0
    );
    assert_eq!(
        broken("angzarr_coordinator_app", "lapin::Connection", Scope::Lib),
        0
    );
    assert_eq!(broken("angzarr_embedded", messages, Scope::Lib), 0);
    assert_eq!(broken("angzarr_scheduler", "sqlx::query", Scope::Test), 0);
    assert_eq!(
        broken("angzarr_embedded", "angzarr_app::App", Scope::Test),
        1
    );
}

/// Why: an alias made inside a function holds in that function alone. Taken for
/// the module's, it would lay one item's path on another's, and refuse code for
/// what stands elsewhere.
#[test]
fn an_alias_made_inside_an_item_is_that_items_own() {
    let lib = "fn f() { use uuid as u; u::Uuid::nil(); } fn g() { u::elsewhere(); }";
    let (model, _) = scan_lib(&[("src/lib.rs", lib)], &["uuid"]);
    assert!(has(&model, "app", "uuid::Uuid::nil", Scope::Lib));
    let laid = |edge: &crate::model::Edge| edge.to.contains("elsewhere");
    assert!(!model.edges.iter().any(laid), "{:?}", model.edges);
}

/// Why: modules that import each other's names whole are ordinary (a prelude, a
/// test beside its module), as are several enums' variants, and the scan of them
/// must end: at the name if one of them has it, and at nothing if none has.
#[test]
fn modules_that_glob_each_other_are_looked_through_once() {
    let lib = "mod a { pub use super::*; } mod b { pub use super::*; pub use uuid::Uuid; } \
               mod c { use {super::*, A::*, B::*, C::*, D::*, E::*}; fn f() { Uuid::nil(); Gone::x(); } } pub use a::*; pub use b::*;";
    let (model, _) = scan_lib(&[("src/lib.rs", lib)], &["uuid"]);
    assert!(has(&model, "app::c", "uuid::Uuid::nil", Scope::Lib));
    let gone = |edge: &crate::model::Edge| edge.via.starts_with("Gone");
    assert!(!model.edges.iter().any(gone), "{:?}", model.edges);
}

/// Why: archlint knows no crate's contents, so a name misspelled in the rules
/// would deny nothing and say nothing. Every name denied is shown to refuse one
/// of the lines above.
#[test]
fn every_name_that_the_time_rules_deny_refuses_something() {
    let scanned = TIMES_ITSELF.iter().flat_map(|line| {
        let (model, _) = scan_lib(&[("src/lib.rs", line)], &["std", "tokio", "uuid"]);
        model.edges
    });
    let edges: Vec<_> = scanned.collect();
    for denied in time_rules().rules.iter().flat_map(|rule| &rule.deny) {
        let refuses = |edge: &crate::model::Edge| crate::rules::matches(denied, &edge.to);
        assert!(edges.iter().any(refuses), "{denied}");
    }
}
