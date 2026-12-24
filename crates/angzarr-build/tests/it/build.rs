//! What a build script gets: angzarr's prost types for a wire crate, the
//! domain layer, and the descriptors, each written into the output
//! directory, and the failures it reports.

use std::path::Path;

use angzarr_build::{
    BuildError, Existing, Includes, LayerPaths, Out, Protoc, Scaffolded, adapters_into,
    adapters_with_into, json_into, markup_domain_into, markup_domain_with_into, register_with_into,
    scaffold_with_into, wire_into, wire_with_into,
};

use test_dir::TestDir;

/// The real filesystem the tests' paths are on, a relative one resolved
/// against the crate's directory (Cargo's working directory for a test).
fn real_fs() -> file_system::Os {
    file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap()
}

/// What a generation into `dir` on `fs` is handed: protoc as
/// `std::process::Command` finds it on `PATH`.
fn into<'a>(fs: &'a dyn file_system::Fs, dir: &'a Path) -> Out<'a> {
    Out {
        fs,
        dir,
        protoc: Path::new("protoc"),
    }
}

const SHOP: &str = "shop/v1/shop.proto";

fn fixtures() -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../angzarr-codegen/tests/fixtures")
        .display()
        .to_string()
}

/// A fresh, empty output directory.
fn out_dir() -> TestDir {
    TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-test"))
}

#[test]
fn test_wire_into_writes_prost_types_by_package() {
    let out = out_dir();
    wire_into(
        &into(&real_fs(), &out),
        &[SHOP],
        &Includes::embedded(&[&fixtures()]),
    )
    .unwrap();
    let source = crate::disk::read_to_string(out.join("shop.v1.rs")).expect("shop.v1.rs");
    let file = syn::parse_file(&source).unwrap();
    assert!(
        file.items
            .iter()
            .any(|i| matches!(i, syn::Item::Struct(s) if s.ident == "CartState")),
        "prost's CartState"
    );
}

/// Why: prost writes a proto's comments as its types' docs, from the
/// source info protoc includes only when asked. The build hands prost a
/// descriptor set protoc wrote with it, so a message's comment still
/// reaches its type, as when prost ran protoc itself.
#[test]
fn test_wire_into_keeps_a_messages_comment_as_its_doc() {
    let out = out_dir();
    wire_into(
        &into(&real_fs(), &out),
        &["kinds/v1/kinds.proto"],
        &Includes::embedded(&[&fixtures()]),
    )
    .unwrap();
    let source = crate::disk::read_to_string(out.join("kinds.v1.rs")).expect("kinds.v1.rs");
    assert!(
        source.contains("/// Two emits types (every handling a list, decision 14.75)."),
        "{source}"
    );
}

/// The shapes fixtures, which import the codegen options: importable
/// without an include of their own, as angzarr's protos are.
const SHAPES: &[&str] = &[
    "shapes/common/v1/common.proto",
    "shapes/catalog/v1/catalog.proto",
    "shapes/order/v1/order.proto",
];

#[test]
fn test_markup_domain_with_into_writes_a_layer_per_package_each_at_its_path() {
    let out = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-domain-with"));
    let packages = ["shapes.common.v1", "shapes.catalog.v1", "shapes.order.v1"];
    let wire: Vec<(&str, &str)> = packages.iter().map(|p| (*p, "crate::wire")).collect();
    let domain = [
        ("shapes.common.v1", "crate::common"),
        ("shapes.catalog.v1", "crate::catalog"),
        ("shapes.order.v1", "crate::order"),
    ];
    markup_domain_with_into(
        &into(&real_fs(), &out),
        SHAPES,
        &Includes::embedded(&[&fixtures()]),
        &wire,
        &domain,
    )
    .unwrap();
    for package in packages {
        assert!(
            crate::disk::exists(out.join(format!("{package}.domain.rs"))),
            "{package}"
        );
    }
    let order = crate::disk::read_to_string(out.join("shapes.order.v1.domain.rs")).unwrap();
    assert!(order.contains("Vec<crate::catalog::Item>"), "{order}");
}

/// The adapters, each package's reading its own layer at its path, and
/// with none given the one `crate::domain`.
#[test]
fn test_adapters_with_into_reads_each_packages_layer_at_its_path() {
    let out = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-adapters-with"));
    let domain = [
        ("shapes.catalog.v1", "crate::catalog"),
        ("shapes.order.v1", "crate::order"),
    ];
    let read = || crate::disk::read_to_string(out.join("angzarr-adapters.rs")).unwrap();
    adapters_with_into(
        &into(&real_fs(), &out),
        SHAPES,
        &Includes::embedded(&[&fixtures()]),
        &[],
        &domain,
    )
    .unwrap();
    let source = read();
    assert!(source.contains("use crate::order::*;"), "{source}");
    assert!(
        source.contains("crate::catalog::Catalog::list_item"),
        "{source}"
    );
    adapters_into(
        &into(&real_fs(), &out),
        SHAPES,
        &Includes::embedded(&[&fixtures()]),
        &[],
    )
    .unwrap();
    let source = read();
    assert!(source.contains("use crate::domain::*;"), "{source}");
    assert!(!source.contains("crate::order::"), "{source}");
}

/// The registration of an application whose layers are placed apart: each
/// component's function takes an implementation of its interface where its
/// package's layer is, as the adapters read it, or the registration would
/// not compile beside them.
#[test]
fn test_register_with_into_reads_each_packages_interface_at_its_path() {
    let out = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-register-with"));
    let domain = [
        ("shapes.catalog.v1", "crate::catalog"),
        ("shapes.order.v1", "crate::order"),
    ];
    register_with_into(
        &into(&real_fs(), &out),
        SHAPES,
        &Includes::embedded(&[&fixtures()]),
        &[],
        "1.0.0",
        &domain,
    )
    .unwrap();
    let source = crate::disk::read_to_string(out.join("angzarr-register.rs")).unwrap();
    assert!(
        source.contains("pub fn register_order<I: crate::order::Order>("),
        "{source}"
    );
    assert!(
        source.contains("pub fn register_catalog<I: crate::catalog::Catalog>("),
        "{source}"
    );
}

/// The scaffold, each component's implementation importing its package's
/// layer at its path.
#[test]
fn test_scaffold_with_into_imports_each_packages_layer_at_its_path() {
    let src = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-scaffold-with"));
    let domain = [
        ("shapes.catalog.v1", "crate::catalog"),
        ("shapes.order.v1", "crate::order"),
    ];
    let done = scaffold_with_into(
        &real_fs(),
        &src,
        SHAPES,
        &Protoc {
            includes: Includes::embedded(&[&fixtures()]),
            scratch: &out_dir(),
            program: Path::new("protoc"),
        },
        Existing::Keep,
        &LayerPaths {
            wire: &[],
            domain: &domain,
        },
    )
    .unwrap();
    assert!(
        done.contains(&Scaffolded::Created(src.join("default_order.rs"))),
        "{done:?}"
    );
    let order = crate::disk::read_to_string(src.join("default_order.rs")).unwrap();
    assert!(order.contains("use crate::order::*;\n"), "{order}");
}

/// The JSON of the wire types is written only when asked for, as
/// `angzarr-json.rs`.
#[test]
fn test_json_into_writes_the_json_of_the_wire_types() {
    let out = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-json"));
    wire_into(
        &into(&real_fs(), &out),
        &["json/v1/json.proto"],
        &Includes::embedded(&[&fixtures()]),
    )
    .unwrap();
    assert!(
        !crate::disk::exists(out.join("angzarr-json.rs")),
        "wire alone writes no JSON"
    );
    json_into(
        &into(&real_fs(), &out),
        &["json/v1/json.proto"],
        &Includes::embedded(&[&fixtures()]),
        &[("json.v1", "crate::wire")],
    )
    .unwrap();
    let source = crate::disk::read_to_string(out.join("angzarr-json.rs")).unwrap();
    assert!(
        source.contains("impl JsonMessage for crate::wire::Plain"),
        "{source}"
    );
}

#[test]
fn test_markup_domain_into_reports_the_generators_refusal() {
    let out = out_dir();
    let error = markup_domain_into(
        &into(&real_fs(), &out),
        &[SHOP],
        &Includes::embedded(&[&fixtures()]),
        &[],
    )
    .expect_err("no wire path");
    assert!(matches!(error, BuildError::Codegen(_)), "{error:?}");
}

#[test]
fn test_markup_domain_into_reports_a_proto_protoc_cannot_find() {
    let out = out_dir();
    let error = markup_domain_into(
        &into(&real_fs(), &out),
        &["shop/v1/absent.proto"],
        &Includes::embedded(&[&fixtures()]),
        &[],
    )
    .expect_err("no such proto");
    assert!(matches!(error, BuildError::Protoc { .. }), "{error:?}");
}

#[test]
fn test_every_error_has_a_catalog_message_with_its_args() {
    let ftl = angzarr_build::EN_US.1;
    let samples = angzarr_build::diagnostic_samples();
    let problems = coded_diagnostic::catalog::check(angzarr_build::EN_US.0, ftl, &samples);
    assert!(problems.is_empty(), "{problems:#?}");
    // Fluent's own parser and formatter agree: every message formats with
    // exactly its error's args.
    let fluent = presentation::Catalog::en_us(&[angzarr_build::EN_US]).expect("the catalog loads");
    for sample in &samples {
        fluent
            .render(&**sample)
            .unwrap_or_else(|e| panic!("{}: {e:?}", sample.code()));
    }
    // A sample of every message the catalog has.
    let mut codes: Vec<&str> = samples.iter().map(|d| d.code()).collect();
    codes.sort_unstable();
    let mut messages: Vec<&str> = ftl
        .lines()
        .filter_map(|l| l.split_once(" = ").map(|(id, _)| id))
        .collect();
    messages.sort_unstable();
    assert_eq!(codes, messages);
}

/// A build script's `main` returning the error prints its `Debug`: that is
/// where a person reads it, so it is the English, the generator's refusal
/// as its own.
#[test]
fn test_a_failing_build_script_prints_the_errors_english() {
    let s = || "x y".to_string();
    let cases = [
        (
            BuildError::NoOutDir,
            "OUT_DIR is unset: run this from a build script",
        ),
        (
            BuildError::Io {
                path: "a/b".to_string(),
                ext_err_txt: s(),
            },
            "a/b: x y",
        ),
        (
            BuildError::Protoc { ext_err_txt: s() },
            "protoc failed: x y",
        ),
        (
            BuildError::Prost { ext_err_txt: s() },
            "prost-build failed: x y",
        ),
        (
            BuildError::Buf { ext_err_txt: s() },
            "buf generate failed: x y",
        ),
        (BuildError::Uv { ext_err_txt: s() }, "uv failed: x y"),
        (
            BuildError::Codegen(angzarr_codegen::CodegenError::Use(
                angzarr_codegen::UseError::NoWirePath {
                    package: "shop.v1".to_string(),
                },
            )),
            "no Rust path is given for the prost types of package shop.v1",
        ),
    ];
    for (error, english) in cases {
        assert_eq!(format!("{error:?}"), english);
    }
}

/// Why: the text protoc, prost-build, buf, uv or the OS gives is a third
/// party's, carried verbatim under the platform's one arg for it,
/// `ext_err_txt`, so a catalog renders every such text alike and none is
/// mistaken for angzarr's own words.
#[test]
fn test_a_third_partys_text_is_its_ext_err_txt() {
    let s = || "x y".to_string();
    for error in [
        BuildError::Io {
            path: "a/b".to_string(),
            ext_err_txt: s(),
        },
        BuildError::Protoc { ext_err_txt: s() },
        BuildError::Prost { ext_err_txt: s() },
        BuildError::Buf { ext_err_txt: s() },
        BuildError::Uv { ext_err_txt: s() },
    ] {
        assert!(
            error.to_string().ends_with(" ext_err_txt=\"x y\""),
            "{error}"
        );
    }
}

/// Every error displays as its code and args, never English (decision
/// 14.37), and core's catalog check agrees with the catalog.
#[test]
fn test_every_error_displays_as_its_code_and_args() {
    let (krate, ftl) = angzarr_build::EN_US;
    let problems =
        coded_diagnostic::catalog::check(krate, ftl, &angzarr_build::diagnostic_samples());
    assert_eq!(problems, Vec::new());
}

/// The directory protoc works in is the host's: the crate picks none of
/// its own (no temporary directory read from the environment). A scratch
/// the host names that cannot hold a directory fails naming it, so the run
/// went there and nowhere else.
#[test]
fn test_protoc_works_in_the_scratch_directory_the_host_gives() {
    let dir = out_dir();
    let not_a_dir = dir.join("a-file");
    crate::disk::write(&not_a_dir, "").unwrap();
    let error = angzarr_build::component_names_in(
        &real_fs(),
        &["buyin/v1/wallet.proto"],
        &Protoc {
            includes: Includes::embedded(&[&fixtures()]),
            scratch: &not_a_dir,
            program: Path::new("protoc"),
        },
    )
    .unwrap_err();
    let BuildError::Io { path, .. } = error else {
        panic!("an I/O failure on the scratch directory, not {error:?}");
    };
    assert_eq!(path, not_a_dir.display().to_string());
}

/// Each component is listed with its name in an application, and the run
/// leaves the host's scratch directory as it found it: its own directory
/// in it is removed once protoc's output is read.
#[test]
fn test_component_names_are_the_protos_with_their_application_names() {
    let scratch = out_dir();
    let names: Vec<(String, String)> = angzarr_build::component_names_in(
        &real_fs(),
        &[
            "buyin/v1/wallet.proto",
            "buyin/v1/buy_in.proto",
            "buyin/v1/policies.proto",
        ],
        &Protoc {
            includes: Includes::embedded(&[&fixtures()]),
            scratch: &scratch,
            program: Path::new("protoc"),
        },
    )
    .unwrap()
    .into_iter()
    .map(|c| (c.component, c.name))
    .collect();
    let s = |a: &str, b: &str| (a.to_string(), b.to_string());
    assert_eq!(
        names,
        [
            s("buyin.v1.WalletState", "wallet"),
            s("buyin.v1.BuyInState", "buyin"),
            s("buyin.v1.TableState", "table"),
            s("buyin.v1.TableBuyInPolicy", "policy-table-buyin"),
            s("buyin.v1.WalletBuyInPolicy", "policy-wallet-buyin"),
            s("buyin.v1.BuyInWalletPolicy", "policy-buyin-wallet"),
            s("buyin.v1.WalletTablePolicy", "policy-wallet-table"),
        ]
    );
    assert_eq!(crate::disk::entries(&scratch).unwrap().len(), 0);
}

#[test]
fn test_descriptors_into_writes_each_components_descriptor_with_the_version() {
    let out = out_dir();
    angzarr_build::descriptors_into(
        &into(&real_fs(), &out),
        &["orders/v1/orders.proto"],
        &Includes::embedded(&[&fixtures()]),
        &[],
        "2.0.0",
    )
    .unwrap();
    let source = crate::disk::read_to_string(out.join("angzarr-descriptors.rs"))
        .expect("angzarr-descriptors.rs");
    let file = syn::parse_file(&source).unwrap();
    assert!(
        file.items
            .iter()
            .any(|i| matches!(i, syn::Item::Const(c) if c.ident == "DESCRIPTORS")),
        "const DESCRIPTORS"
    );
    // The version is in the encoded descriptors.
    assert!(source.contains("2.0.0"), "{source}");
}

/// A child-served aggregate's stand-in, generated from its proto into the
/// output directory, for a crate that hand-writes the policies naming it.
#[test]
fn test_stand_ins_into_writes_the_remote_aggregates_stand_in() {
    let out = out_dir();
    angzarr_build::stand_ins_into(
        &into(&real_fs(), &out),
        &["buyin/v1/wallet.proto"],
        &Includes::embedded(&[&fixtures()]),
    )
    .unwrap();
    let source = crate::disk::read_to_string(out.join("angzarr-stand-ins.rs")).unwrap();
    assert!(source.contains("impl CommandTarget for Wallet"), "{source}");
    assert!(source.contains("impl Decides<Hold> for Wallet"), "{source}");
}

/// The import name of angzarr's options, and where a build writes
/// angzarr-proto's embedded copy of it under the output directory.
const OPTIONS: &str = "io/angzarr/v1/options.proto";
const EMBEDDED_OPTIONS: &str = "angzarr-proto/io/angzarr/v1/options.proto";

/// A message only a consumer's own copy of the options declares, to tell
/// which copy protoc read.
const CONSUMER_MARK: &str = "ConsumerVendoredMark";

/// A consumer's proto root holding its own copy of angzarr's options: the
/// embedded file, plus a message of the consumer's own.
fn consumer_root(dir: &Path) -> String {
    let embedded = angzarr_proto::protos::FILES
        .iter()
        .find(|f| f.path == OPTIONS)
        .expect("angzarr-proto embeds the options");
    let path = dir.join(OPTIONS);
    crate::disk::create_dir_all(path.parent().unwrap()).unwrap();
    crate::disk::write(
        &path,
        format!("{}\nmessage {CONSUMER_MARK} {{}}\n", embedded.contents),
    )
    .unwrap();
    dir.display().to_string()
}

#[test]
fn test_wire_into_embedded_writes_the_embedded_options() {
    let out = out_dir();
    wire_into(
        &into(&real_fs(), &out),
        &[SHOP],
        &Includes::embedded(&[&fixtures()]),
    )
    .unwrap();
    assert!(crate::disk::exists(out.join(EMBEDDED_OPTIONS)));
}

#[test]
fn test_an_own_root_holding_angzarrs_options_is_refused_embedded() {
    let out = out_dir();
    let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-undeclared-root"));
    let root = consumer_root(&root);
    let error = wire_into(
        &into(&real_fs(), &out),
        &[SHOP],
        &Includes::embedded(&[&root, &fixtures()]),
    )
    .expect_err("an own root would shadow the declared copy");
    assert_eq!(error, BuildError::OwnRootHoldsAngzarrOptions { root });
}

#[test]
fn test_an_own_root_holding_angzarrs_options_is_refused_vendored() {
    let out = out_dir();
    let own = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-shadow-own"));
    let own = consumer_root(&own);
    let vendored = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-shadow-vendored"));
    let vendored = consumer_root(&vendored);
    let error = wire_into(
        &into(&real_fs(), &out),
        &[SHOP],
        &Includes::vendored(&[&own, &fixtures()], &vendored),
    )
    .expect_err("an own root would shadow the declared copy");
    assert_eq!(error, BuildError::OwnRootHoldsAngzarrOptions { root: own });
}

/// An earlier Embedded build leaves angzarr's protos in the output directory
/// (cargo keeps it across build script changes); a Vendored build must not
/// resolve an import against them.
#[test]
fn test_wire_into_vendored_does_not_resolve_a_stale_embedded_copy() {
    let out = out_dir();
    let stale = out.join("angzarr-proto/io/angzarr/v1/stale.proto");
    crate::disk::create_dir_all(stale.parent().unwrap()).unwrap();
    crate::disk::write(
        &stale,
        "syntax = \"proto3\";\npackage io.angzarr.v1;\nmessage Stale {}\n",
    )
    .unwrap();
    let own = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-stale-own"));
    let probe = Path::new(&*own.display().to_string()).join("probe/v1/probe.proto");
    crate::disk::create_dir_all(probe.parent().unwrap()).unwrap();
    crate::disk::write(
        &probe,
        "syntax = \"proto3\";\npackage probe.v1;\n\
         import \"io/angzarr/v1/stale.proto\";\nmessage Probe {}\n",
    )
    .unwrap();
    let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-stale-root"));
    let root = consumer_root(&root);
    let error = wire_into(
        &into(&real_fs(), &out),
        &["probe/v1/probe.proto"],
        &Includes::vendored(&[&own.display().to_string()], &root),
    )
    .expect_err("stale.proto is not in the declared copy");
    assert!(matches!(error, BuildError::Protoc { .. }), "{error:?}");
}

#[test]
fn test_wire_into_vendored_reads_the_consumer_copy_and_writes_no_second_copy() {
    let out = out_dir();
    let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-consumer-root"));
    let root = consumer_root(&root);
    wire_into(
        &into(&real_fs(), &out),
        &[SHOP],
        &Includes::vendored(&[&fixtures()], &root),
    )
    .unwrap();
    let set = crate::disk::read(out.join("angzarr.descriptors")).unwrap();
    assert!(
        String::from_utf8_lossy(&set).contains(CONSUMER_MARK),
        "the consumer's copy is the one protoc read"
    );
    assert!(
        !crate::disk::exists(out.join(EMBEDDED_OPTIONS)),
        "angzarr-proto's embedded options are not written beside the consumer's"
    );
}

#[test]
fn test_wire_into_vendored_without_options_is_refused_naming_the_root() {
    let out = out_dir();
    let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-empty-root"));
    let root = root.display().to_string();
    let error = wire_into(
        &into(&real_fs(), &out),
        &[SHOP],
        &Includes::vendored(&[&fixtures()], &root),
    )
    .expect_err("a root without options.proto");
    assert_eq!(error, BuildError::NoVendoredOptions { root: root.clone() });
    assert!(format!("{error:?}").contains(&root), "{error:?}");
}

#[test]
fn test_markup_domain_into_vendored_still_imports_the_codegen_options() {
    let out = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-consumer-codegen"));
    let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-consumer-codegen-root"));
    let root = consumer_root(&root);
    let probe = Path::new(&root).join("probe/v1/probe.proto");
    crate::disk::create_dir_all(probe.parent().unwrap()).unwrap();
    crate::disk::write(
        &probe,
        "syntax = \"proto3\";\npackage probe.v1;\n\
         import \"io/angzarr/v1/options.proto\";\n\
         import \"io/angzarr/codegen/v1/codegen.proto\";\n\
         message Probe {}\n",
    )
    .unwrap();
    markup_domain_into(
        &into(&real_fs(), &out),
        &["probe/v1/probe.proto"],
        &Includes::vendored(&[], &root),
        &[],
    )
    .unwrap();
    let set = crate::disk::read(out.join("angzarr.descriptors")).unwrap();
    assert!(String::from_utf8_lossy(&set).contains("io/angzarr/codegen/v1/codegen.proto"));
}

/// A consumer root holding `alpha/v1/alpha.proto` (package `alpha.v1`),
/// whose message holds one of `beta/v1/beta.proto` (package `beta.v1`):
/// a package importing another whose Rust types some other crate holds.
fn importing_root(dir: &Path) -> String {
    let write = |name: &str, source: &str| {
        let path = dir.join(name);
        crate::disk::create_dir_all(path.parent().unwrap()).unwrap();
        crate::disk::write(&path, source).unwrap();
    };
    write(
        BETA,
        "syntax = \"proto3\";\npackage beta.v1;\nmessage Shared { string id = 1; }\n",
    );
    write(
        ALPHA,
        "syntax = \"proto3\";\npackage alpha.v1;\n\
         import \"beta/v1/beta.proto\";\n\
         message Local { beta.v1.Shared shared = 1; }\n",
    );
    dir.display().to_string()
}

const ALPHA: &str = "alpha/v1/alpha.proto";
const BETA: &str = "beta/v1/beta.proto";

/// A crate whose protos import a package another crate already generated
/// maps that package to the other crate's Rust path: its own types
/// reference the other crate's, and no second copy of the imported
/// package is written or nested, which would be a distinct, incompatible
/// type (and `angzarr-wire.rs` nests no module to hold it).
#[test]
fn test_wire_with_into_takes_an_imported_package_from_its_extern_path() {
    let out = out_dir();
    let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-extern-root"));
    let root = importing_root(&root);
    wire_with_into(
        &into(&real_fs(), &out),
        &[ALPHA],
        &Includes::embedded(&[&root]),
        &[("beta.v1", "::some_crate::b")],
    )
    .unwrap();
    let alpha = crate::disk::read_to_string(out.join("alpha.v1.rs")).expect("alpha.v1.rs");
    assert!(alpha.contains("::some_crate::b::Shared"), "{alpha}");
    assert!(
        !crate::disk::exists(out.join("beta.v1.rs")),
        "no copy of the mapped package"
    );
    let wire = crate::disk::read_to_string(out.join("angzarr-wire.rs")).unwrap();
    assert!(!wire.contains("beta"), "{wire}");
    assert!(wire.contains("alpha.v1.rs"), "{wire}");
}

/// A package both mapped elsewhere and listed to generate is refused: prost
/// would generate none of its types while `angzarr-wire.rs` still nested a
/// module including them, so the consumer's build would break later, at
/// `include!`, far from the cause.
#[test]
fn test_wire_with_into_refuses_a_mapped_package_it_is_asked_to_generate() {
    let out = out_dir();
    let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-extern-listed-root"));
    let root = importing_root(&root);
    let error = wire_with_into(
        &into(&real_fs(), &out),
        &[ALPHA, BETA],
        &Includes::embedded(&[&root]),
        &[("beta.v1", "::some_crate::b")],
    )
    .expect_err("beta.v1 is both mapped and listed");
    assert_eq!(
        error,
        BuildError::ExternPackageListed {
            package: "beta.v1".to_string(),
            proto: BETA.to_string(),
        }
    );
    assert!(
        !crate::disk::exists(out.join("angzarr-wire.rs")),
        "nothing is generated"
    );
}
