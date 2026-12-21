//! The generated `register(&mut Registry)`: every component the protos
//! declare, its adapter registered with angzarr-embedded, so an application
//! calls one function; an aggregate served by a child process is left to the
//! host. Pinned by a golden file; the
//! end-to-end test (angzarr-build's `tests/it/local.rs`) runs it.

use crate::common;

use angzarr_codegen::{register, register_with};
use common::*;

use test_dir::TestDir;

const GOLDEN: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/golden/buyin.register.rs"
);

fn buyin_register() -> String {
    register(&descriptors(BUYIN), BUYIN, &[], "1.0.0").unwrap()
}

#[test]
fn test_register_matches_the_golden_file() {
    let actual = buyin_register();
    // `ANGZARR_BLESS=1` rewrites the golden file; review the diff.
    if std::env::var_os("ANGZARR_BLESS").is_some() {
        crate::common::write(GOLDEN, &actual).unwrap();
        return;
    }
    assert_eq!(actual, crate::common::read_to_string(GOLDEN).unwrap());
}

/// `function`'s signature and statements in `source`, each as text
/// without spacing or trailing commas.
fn function(source: &str, function: &str) -> (String, Vec<String>) {
    let file = syn::parse_file(source).expect("register parses");
    let found = file
        .items
        .iter()
        .find_map(|i| match i {
            syn::Item::Fn(f) if f.sig.ident == function => Some(f),
            _ => None,
        })
        .unwrap_or_else(|| panic!("fn {function} in {source}"));
    let flat = |s: String| s.replace(",)", ")").replace(",>", ">");
    // syn keeps `pub` in `vis`, apart from the signature.
    let signature = flat(format!("{}{}", text(&found.vis), text(&found.sig)));
    let mut stmts: Vec<String> = found.block.stmts.iter().map(|s| flat(text(s))).collect();
    assert_eq!(
        stmts.pop().as_deref(),
        Some("::core::result::Result::Ok(())"),
        "every registration refused is the caller's: it ends Ok"
    );
    (signature, stmts)
}

/// Each call in `register`'s body: one per component, over its first
/// implementation, after the registry is handed the application's codec.
fn registrations(source: &str) -> Vec<String> {
    let (signature, mut stmts) = function(source, "register");
    assert_eq!(
        signature,
        "pubfnregister(registry:&mut::angzarr_embedded::Registry)->::core::result::Result<(),::angzarr_embedded::Misconfigured>"
    );
    assert_eq!(
        stmts.first().map(String::as_str),
        Some("registry.codec(codec());"),
        "the registry reads the store back through the application's codec"
    );
    stmts.remove(0);
    stmts
}

/// `register` registers each component once, over its first
/// implementation built by its `Default` (a factory for an aggregate or a
/// process manager, a value for a policy), through the component's own
/// function, so the two never disagree.
#[test]
fn test_register_registers_every_component_once_over_its_first_implementation() {
    assert_eq!(
        registrations(&buyin_register()),
        [
            "register_wallet(registry,<crate::default_wallet::DefaultWallet>::default)?;",
            "register_buy_in(registry,<crate::default_buy_in::DefaultBuyIn>::default)?;",
            "register_table(registry,<crate::default_table::DefaultTable>::default)?;",
            "register_buy_in_wallet_policy::<crate::default_buy_in_wallet_policy::DefaultBuyInWalletPolicy>(registry,::core::default::Default::default())?;",
            "register_wallet_table_policy::<crate::default_wallet_table_policy::DefaultWalletTablePolicy>(registry,::core::default::Default::default())?;",
        ]
    );
}

/// IoC audit F23: a host hands each component the implementation it
/// built, with whatever that depends on, rather than taking `Default`. An
/// aggregate's (and a process manager's) is a factory, since the kernel
/// builds a fresh state per stream; any implementation of the interface
/// will do, registered through the generic adapter with the generated
/// descriptor.
#[test]
fn test_an_aggregates_function_takes_a_factory_of_any_implementation() {
    let (signature, stmts) = function(&buyin_register(), "register_wallet");
    assert_eq!(
        signature,
        "pubfnregister_wallet<I:crate::domain::Wallet>(registry:&mut::angzarr_embedded::Registry,implementation:implFn()->I+::core::marker::Send+::core::marker::Sync+'static)->::core::result::Result<(),::angzarr_embedded::Misconfigured>"
    );
    assert_eq!(
        stmts,
        [
            "registry.aggregate::<crate::adapters::Wallet<I>>(::angzarr_embedded::GeneratedDescriptors::descriptor(REGISTER_DESCRIPTORS,\"wallet\")?,move||crate::adapters::Wallet(implementation()))?;"
        ]
    );
    let (signature, _) = function(&buyin_register(), "register_buy_in");
    assert!(
        signature.contains("implementation:implFn()->I+"),
        "a process manager's is a factory too: {signature}"
    );
}

/// IoC audit F23: a policy is handed the one instance that serves every
/// event, built by the host.
#[test]
fn test_a_policys_function_takes_its_implementation() {
    let (signature, stmts) = function(&buyin_register(), "register_buy_in_wallet_policy");
    assert_eq!(
        signature,
        "pubfnregister_buy_in_wallet_policy<I:crate::domain::BuyInWalletPolicy>(registry:&mut::angzarr_embedded::Registry,implementation:I)->::core::result::Result<(),::angzarr_embedded::Misconfigured>"
    );
    assert_eq!(
        stmts,
        [
            "registry.policy(::angzarr_embedded::GeneratedDescriptors::descriptor(REGISTER_DESCRIPTORS,\"policy-buyin-wallet\")?,crate::adapters::BuyInWalletPolicy(implementation))?;"
        ]
    );
}

/// IoC audit F23: a projector, which writes to an outside sink, is handed
/// its implementation, the sink's client with it.
#[test]
fn test_a_projectors_function_takes_its_implementation() {
    const KINDS: &[&str] = &["kinds/v1/kinds.proto"];
    let source = register(&descriptors(KINDS), KINDS, &[], "1.0.0").unwrap();
    let (signature, stmts) = function(&source, "register_ledger_view");
    assert_eq!(
        signature,
        "pubfnregister_ledger_view<I:crate::domain::LedgerView>(registry:&mut::angzarr_embedded::Registry,implementation:I)->::core::result::Result<(),::angzarr_embedded::Misconfigured>"
    );
    assert_eq!(
        stmts,
        [
            "registry.projector(::angzarr_embedded::GeneratedDescriptors::descriptor(REGISTER_DESCRIPTORS,\"projector-ledger-view\")?,crate::adapters::LedgerView(implementation))?;"
        ]
    );
}

/// Over domain layers placed elsewhere (`adapters_with`), each function's
/// interface is read where its package's layer is, as the adapters read it.
#[test]
fn test_register_with_reads_each_interface_in_its_packages_layer() {
    let source = register_with(
        &descriptors(BUYIN),
        BUYIN,
        &[],
        "1.0.0",
        &[("buyin.v1", "crate::layers::buyin")],
    )
    .unwrap();
    let (signature, _) = function(&source, "register_wallet");
    assert!(
        signature.starts_with("pubfnregister_wallet<I:crate::layers::buyin::Wallet>("),
        "{signature}"
    );
}

#[test]
fn test_register_of_one_aggregate_registers_it_alone() {
    const SHOP: &str = "shop/v1/shop.proto";
    let source = register(&descriptors(&[SHOP]), &[SHOP], &[], "1.0.0").unwrap();
    assert_eq!(
        registrations(&source),
        ["register_cart(registry,<crate::default_cart::DefaultCart>::default)?;"]
    );
}

#[test]
fn test_register_leaves_a_remote_aggregate_to_the_host_and_keeps_its_policies() {
    let source = register(&descriptors(BUYIN), BUYIN, &["table"], "1.0.0").unwrap();
    assert_eq!(
        registrations(&source),
        [
            "register_wallet(registry,<crate::default_wallet::DefaultWallet>::default)?;",
            "register_buy_in(registry,<crate::default_buy_in::DefaultBuyIn>::default)?;",
            "register_buy_in_wallet_policy::<crate::default_buy_in_wallet_policy::DefaultBuyInWalletPolicy>(registry,::core::default::Default::default())?;",
            "register_wallet_table_policy::<crate::default_wallet_table_policy::DefaultWalletTablePolicy>(registry,::core::default::Default::default())?;",
        ]
    );
    assert!(
        !source.contains("fn register_table<"),
        "a remote aggregate has no function: {source}"
    );
}

#[test]
fn test_register_leaves_out_a_policy_whose_aggregate_is_not_in_the_files() {
    // The blackjack table and its policies, without the wallet:
    // TableWalletPolicy has no target here, TablePlayerPolicy and
    // PlayerTablePolicy have the remote player.
    const FILES: &[&str] = &[
        "io/angzarr/examples/v1/table.proto",
        "io/angzarr/examples/v1/player.proto",
        "io/angzarr/examples/v1/policies.proto",
    ];
    let source = register(&descriptors(BLACKJACK), FILES, &["player"], "1.0.0").unwrap();
    assert_eq!(
        registrations(&source),
        [
            "register_table(registry,<crate::default_table::DefaultTable>::default)?;",
            "register_table_player_policy::<crate::default_table_player_policy::DefaultTablePlayerPolicy>(registry,::core::default::Default::default())?;",
            "register_player_table_policy::<crate::default_player_table_policy::DefaultPlayerTablePolicy>(registry,::core::default::Default::default())?;",
        ]
    );
}

/// A process manager handling an event of an aggregate no component of
/// the files owns has no adapter to register (its adapter names each
/// source by its type): it is left out, as a policy missing an end is,
/// and the build warns of it.
#[test]
fn test_register_leaves_out_a_process_manager_whose_source_is_not_in_the_files() {
    const FULFILLMENT: &[&str] = &["fulfillment/fulfillment.proto"];
    let source = register(&descriptors(FULFILLMENT), FULFILLMENT, &[], "1.0.0").unwrap();
    // Nothing to register but the codec, which knows no message of it.
    assert_eq!(registrations(&source), Vec::<String>::new());
    assert!(!source.contains("pmg-fulfillment"), "{source}");
}

/// rustc with warnings denied on `source` as a library, `::angzarr_embedded`
/// a stub holding only the `Registry` and `Misconfigured` the signature
/// names: the
/// diagnostics, if rustc refused it.
fn compile_denying_warnings(source: &str) -> Result<(), String> {
    use std::process::Command;
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-register-test"));
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    let rustc = |args: &[&str]| {
        Command::new(&rustc)
            .current_dir(&dir)
            .args(["--edition=2021", "--crate-type=lib", "-Dwarnings"])
            .args(args)
            .output()
            .expect("rustc on PATH")
    };
    crate::common::write(
        dir.join("stub.rs"),
        "pub struct Registry; pub struct Misconfigured; pub struct MessageCodec; \
         impl MessageCodec { pub fn new() -> MessageCodec { MessageCodec } } \
         impl Registry { pub fn codec(&mut self, _: MessageCodec) -> &mut Registry { self } }",
    )
    .unwrap();
    let stub = rustc(&["--crate-name=angzarr_embedded", "stub.rs"]);
    assert!(
        stub.status.success(),
        "{}",
        String::from_utf8_lossy(&stub.stderr)
    );
    crate::common::write(dir.join("register.rs"), source).unwrap();
    let out = rustc(&[
        "--crate-name=generated",
        "--extern=angzarr_embedded=libangzarr_embedded.rlib",
        "register.rs",
    ]);
    if out.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&out.stderr).into_owned())
    }
}

#[test]
fn test_register_with_every_aggregate_remote_compiles_with_warnings_denied() {
    // The one aggregate, carts, is remote: nothing is registered in-process.
    const SHOP: &str = "shop/v1/shop.proto";
    let source = register(&descriptors(&[SHOP]), &[SHOP], &["carts"], "1.0.0").unwrap();
    if let Err(diagnostics) = compile_denying_warnings(&source) {
        panic!("{source}\n{diagnostics}");
    }
}
