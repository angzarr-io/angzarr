//! What the scaffold and register tests share: protoc's descriptor set for
//! the fixtures, and reading generated source back as Rust items.

use std::path::{Path, PathBuf};
use std::process::Command;

use quote::ToTokens;

use test_dir::TestDir;

use file_system::{Fs, Perms};
use os::Mode;

/// The real filesystem the tests' files are reached through
/// (rust-support's seam, CLAUDE.md, Layout): a TestDir's, the fixtures and
/// what protoc writes are on the disk. A relative path is the crate's, as
/// cargo runs a test in it.
pub fn real() -> file_system::Os {
    file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR")))
        .expect("the manifest directory is absolute")
}

/// `bytes` written whole at `path` ([`real`]).
pub fn write(path: impl AsRef<Path>, bytes: impl AsRef<[u8]>) -> std::io::Result<()> {
    real().write_atomic(path.as_ref(), bytes.as_ref(), Perms::Exact(Mode::FILE))
}

/// The text at `path` ([`real`]).
pub fn read_to_string(path: impl AsRef<Path>) -> std::io::Result<String> {
    real().read_to_string(path.as_ref())
}

/// The bytes at `path` ([`real`]).
pub fn read(path: impl AsRef<Path>) -> std::io::Result<Vec<u8>> {
    real().read(path.as_ref())
}

/// The directory `path` and its missing parents ([`real`]).
pub fn create_dir_all(path: impl AsRef<Path>) -> std::io::Result<()> {
    real().create_dir_all(path.as_ref(), Mode::DIR)
}

/// The toy buy-in project: a table, a wallet and the buy-in that joins
/// them, an integration aggregate fed and followed by policies.
pub const BUYIN: &[&str] = &[
    "buyin/v1/wallet.proto",
    "buyin/v1/buy_in.proto",
    "buyin/v1/policies.proto",
];
pub const BUYIN_WIRE: &[(&str, &str)] = &[("buyin.v1", "::buyin_proto::v1")];

/// The spec's protos: the `angzarr-project` package's `proto`, which holds
/// the blackjack example's (`io/angzarr/examples/v1`).
pub fn spec() -> PathBuf {
    angzarr_project::proto_dir().to_path_buf()
}

/// protoc's descriptor set for `files` under `tests/fixtures` or the spec's
/// protos ([`spec`]), with angzarr's protos importable: the spec's own
/// first, so its options (the ones the generator reads) are the spec's,
/// then angzarr-proto's for what the spec does not hold.
pub fn descriptors(files: &[&str]) -> Vec<u8> {
    descriptors_of(&[], files)
}

/// [`descriptors`], reading each of `sources`, a file's name and its text, in
/// place of a fixture.
pub fn descriptors_of(sources: &[(&str, &str)], files: &[&str]) -> Vec<u8> {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-descriptors"));
    let out = dir.join("set.bin");
    let set = format!("--descriptor_set_out={}", out.display());
    protoc(sources, files, &["--include_imports", &set]);
    read(&out).unwrap()
}

/// protoc run with `args` over `files`, which it finds as [`descriptors_of`] does.
pub fn protoc(sources: &[(&str, &str)], files: &[&str], args: &[&str]) {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-scaffold-test"));
    // The real filesystem over the test's directory: protoc reads it.
    let fs = file_system::Os::new(os::host(), &dir).expect("the real filesystem");
    let angzarr = angzarr_proto::protos::write_include_dir(&fs, &dir.join("angzarr"))
        .expect("angzarr's protos");
    let (codegen, source) = angzarr_codegen::CODEGEN_PROTO;
    create_dir_all(angzarr.join(codegen).parent().unwrap()).unwrap();
    write(angzarr.join(codegen), source).unwrap();
    let own = dir.join("own");
    create_dir_all(&own).unwrap();
    for (file, source) in sources {
        create_dir_all(own.join(file).parent().unwrap()).unwrap();
        write(own.join(file), source).unwrap();
    }
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let protoc = std::env::var("PROTOC").unwrap_or_else(|_| "protoc".to_string());
    let status = Command::new(protoc)
        .args(args)
        .arg(format!("-I{}", own.display()))
        .arg(format!("-I{}", fixtures.display()))
        .arg(format!("-I{}", spec().display()))
        .arg(format!("-I{}", angzarr.display()))
        .args(files)
        .status()
        .expect("protoc on PATH");
    assert!(status.success(), "protoc failed on {files:?}");
}

/// The generated `ComponentDescriptor` of the component named `name` in
/// `files`, decoded: where a component's declarations live (ruling R9),
/// never its adapter.
pub fn described(files: &[&str], name: &str) -> angzarr_proto::v1::ComponentDescriptor {
    described_in(files, files, name)
}

/// [`described`], of a component of `files` in the descriptor set of
/// `set`, which holds what `files` reads.
pub fn described_in(
    set: &[&str],
    files: &[&str],
    name: &str,
) -> angzarr_proto::v1::ComponentDescriptor {
    use prost::Message;
    let all = angzarr_codegen::descriptors(&descriptors(set), files, "1.0.0").unwrap();
    let found = all
        .iter()
        .find(|d| d.name == name)
        .unwrap_or_else(|| panic!("no descriptor of {name}"));
    angzarr_proto::v1::ComponentDescriptor::decode(found.encoded.as_slice()).unwrap()
}

/// What an adapter must not say of itself: a declaration is the proto's,
/// carried by the generated descriptor (ruling R9).
pub const DECLARATIONS: &[&str] = &[
    "const NAME: &'static str = \"policy",
    "const NAME: &'static str = \"projector",
    "PROGRAM_VERSION",
    "fn commands()",
    "fn events()",
    "fn facts()",
    "const STARTS",
    "const EVENTS",
    "const SENDS",
    "const SOURCES",
    "const PROJECTS",
    "CommandDescriptor",
];

/// Tokens as text without spacing.
pub fn text(tokens: impl ToTokens) -> String {
    tokens.to_token_stream().to_string().replace(' ', "")
}

/// The adapters' source as a file of their module's items: the generated
/// file is the module `adapters`, carrying its allowances.
pub fn parse_adapters(source: &str) -> syn::File {
    let file = syn::parse_file(source).expect("the adapters parse");
    let content = file.items.iter().find_map(|i| match i {
        syn::Item::Mod(m) if m.ident == "adapters" => {
            m.content.as_ref().map(|(_, items)| items.clone())
        }
        _ => None,
    });
    let mut file = syn::parse_file("").expect("an empty file parses");
    file.items = content.expect("the adapters module");
    file
}

/// `source` without whitespace or a trailing comma before a closing
/// bracket: generated code compared however it is formatted.
pub fn squash(source: &str) -> String {
    let flat: String = source.split_whitespace().collect();
    [",)", ",]", ",}", ",>"]
        .into_iter()
        .fold(flat, |flat, trailing| {
            flat.replace(trailing, &trailing[1..])
        })
}

/// The inherent impl of the adapter `ty`, over its implementation `I`, in
/// `file`.
pub fn inherent_impl<'a>(file: &'a syn::File, ty: &str) -> &'a syn::ItemImpl {
    let generic = format!("{ty}<I>");
    file.items
        .iter()
        .find_map(|i| match i {
            syn::Item::Impl(imp) if imp.trait_.is_none() && text(&imp.self_ty) == generic => {
                Some(imp)
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no impl {ty}"))
}

/// The impl's methods.
pub fn methods(imp: &syn::ItemImpl) -> Vec<&syn::ImplItemFn> {
    imp.items
        .iter()
        .filter_map(|i| match i {
            syn::ImplItem::Fn(f) => Some(f),
            _ => None,
        })
        .collect()
}

/// Each method's name, in order.
pub fn method_names(imp: &syn::ItemImpl) -> Vec<String> {
    methods(imp)
        .iter()
        .map(|f| f.sig.ident.to_string())
        .collect()
}

/// Each method's signature, without spacing.
pub fn signatures(imp: &syn::ItemImpl) -> Vec<String> {
    methods(imp).iter().map(|f| text(&f.sig)).collect()
}

pub fn s(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect()
}

/// The blackjack example of spec decision 14.38, the spec's protos
/// ([`spec`]).
pub const BLACKJACK: &[&str] = &[
    "io/angzarr/examples/v1/buy_in.proto",
    "io/angzarr/examples/v1/cards.proto",
    "io/angzarr/examples/v1/ledger.proto",
    "io/angzarr/examples/v1/player.proto",
    "io/angzarr/examples/v1/policies.proto",
    "io/angzarr/examples/v1/table.proto",
    "io/angzarr/examples/v1/wallet.proto",
];
pub const PLAYER: &str = "io/angzarr/examples/v1/player.proto";
