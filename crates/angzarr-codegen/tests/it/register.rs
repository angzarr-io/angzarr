//! The generated `Components`: a value for every component the protos
//! declare, each registered with angzarr-embedded through its adapter; an
//! aggregate served by a child process is left to the host. Pinned by a golden file; the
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

/// The fields of the generated `Components`, `name: type` each, as text
/// without spacing.
fn components(source: &str) -> Vec<String> {
    let file = syn::parse_file(source).expect("register parses");
    let found = file.items.iter().find_map(|item| match item {
        syn::Item::Struct(item) if item.ident == "Components" => Some(item),
        _ => None,
    });
    let found = found.unwrap_or_else(|| panic!("Components in {source}"));
    assert!(found.attrs.iter().all(|attr| attr.path().is_ident("doc")));
    let field = |field: &syn::Field| {
        let name = field.ident.as_ref().expect("a named field");
        format!("{}{name}:{}", text(&field.vis), text(&field.ty))
    };
    found.fields.iter().map(field).collect()
}

/// The body of `for_type`'s `method`, as text without spacing or trailing
/// commas; none where no implementation has it.
fn method(source: &str, for_type: &str, method: &str) -> Option<String> {
    let file = syn::parse_file(source).expect("register parses");
    let impls = file.items.iter().filter_map(|item| match item {
        syn::Item::Impl(item) if text(&item.self_ty) == for_type => Some(item),
        _ => None,
    });
    let mut found = impls
        .flat_map(|item| &item.items)
        .filter_map(|item| match item {
            syn::ImplItem::Fn(item) if item.sig.ident == method => Some(text(&item.block)),
            _ => None,
        });
    let found = found.next()?;
    Some(
        found
            .replace(",)", ")")
            .replace(",>", ">")
            .replace(",}", "}"),
    )
}

/// Why: what a host serves stands in its `main`, one value for each component
/// that it built itself, with whatever that depends on; a component more in the
/// proto is a field missing there, which the compiler shows.
#[test]
fn test_components_has_a_field_for_each_component() {
    assert_eq!(
        components(&buyin_register()),
        [
            "pubwallet:crate::default_wallet::DefaultWallet",
            "pubbuy_in:crate::default_buy_in::DefaultBuyIn",
            "pubtable:crate::default_table::DefaultTable",
            "pubtable_buy_in_policy:crate::default_table_buy_in_policy::DefaultTableBuyInPolicy",
            "pubwallet_buy_in_policy:crate::default_wallet_buy_in_policy::DefaultWalletBuyInPolicy",
            "pubbuy_in_wallet_policy:crate::default_buy_in_wallet_policy::DefaultBuyInWalletPolicy",
            "pubwallet_table_policy:crate::default_wallet_table_policy::DefaultWalletTablePolicy",
        ]
    );
}

/// Why: each goes through its adapter's own registration, so the struct and a
/// component given alone never disagree.
#[test]
fn test_components_registers_each_through_its_adapter() {
    const SHOP: &str = "shop/v1/shop.proto";
    let source = register(&descriptors(&[SHOP]), &[SHOP], &[], "1.0.0").unwrap();
    assert_eq!(
        components(&source),
        ["pubcart:crate::default_cart::DefaultCart"]
    );
    assert_eq!(
        method(&source, "Components", "register").unwrap(),
        "{registry.with(crate::adapters::Cart(self.cart))?;::core::result::Result::Ok(())}"
    );
}

/// Why: an aggregate has a state for each stream, so each stream starts from a
/// copy of the value that the host gave. An aggregate has no second name: its name
/// is where its streams are.
#[test]
fn test_each_stream_starts_from_a_copy_of_the_aggregates_value() {
    let source = buyin_register();
    assert_eq!(
        method(&source, "crate::adapters::Wallet<I>", "register").unwrap(),
        "{registry.aggregate(::angzarr_embedded::GeneratedDescriptors::descriptor(REGISTER_DESCRIPTORS,\"wallet\")?,move||self.clone())?;::core::result::Result::Ok(())}"
    );
    let named = method(&source, "crate::adapters::Wallet<I>", "register_as");
    assert_eq!(named, None);
}

/// Why (ruling 676): a policy, a reactor or a projector may be registered several
/// times, each with a name and a value of its own; the declared name is the default.
/// Each kind goes into the registry by its own call.
#[test]
fn test_a_component_is_registered_under_its_own_name_or_the_declared_one() {
    for (files, component, declared, call) in [
        (
            BUYIN.to_vec(),
            "BuyInWalletPolicy",
            "policy-buyin-wallet",
            "policy",
        ),
        (
            vec!["kinds/v1/kinds.proto"],
            "LedgerView",
            "projector-ledger-view",
            "projector",
        ),
        (
            vec!["booking/v1/booking.proto"],
            "ShipmentBooker",
            "shipment-booker",
            "reactor",
        ),
    ] {
        let source = register(&descriptors(&files), &files, &[], "1.0.0").unwrap();
        let adapter = format!("crate::adapters::{component}<I>");
        let plain = method(&source, &adapter, "register").unwrap_or_else(|| panic!("{source}"));
        assert!(
            plain.starts_with("{::angzarr_embedded::RegisterAs::register_as(self,\""),
            "{plain}"
        );
        assert!(plain.contains(declared), "{plain}");
        let named = method(&source, &adapter, "register_as").expect("its own name");
        assert!(named.contains("name:name.to_string()"), "{named}");
        let call = format!("registry.{call}(descriptor,self)?;");
        assert!(named.contains(&call), "{named}");
    }
}

/// Over domain layers placed elsewhere (`adapters_with`), each adapter's
/// interface is read where its package's layer is, as the adapters read it.
#[test]
fn test_register_with_reads_each_interface_in_its_packages_layer() {
    let layers = [("buyin.v1", "crate::layers::buyin")];
    let source = register_with(&descriptors(BUYIN), BUYIN, &[], "1.0.0", &layers).unwrap();
    let source = squash(&source);
    let read = "impl<I:crate::layers::buyin::Wallet>::angzarr_embedded::Registerforcrate::adapters::Wallet<I>";
    assert!(source.contains(read), "{source}");
}

#[test]
fn test_register_leaves_a_remote_aggregate_to_the_host_and_keeps_its_policies() {
    let source = register(&descriptors(BUYIN), BUYIN, &["table"], "1.0.0").unwrap();
    let named = components(&source);
    assert_eq!(named.len(), 6, "{named:?}");
    assert!(!source.contains("DefaultTable,"), "{source}");
    assert!(!source.contains("adapters::Table<"), "{source}");
}

#[test]
fn test_register_leaves_out_a_policy_with_an_end_not_in_the_files() {
    // The blackjack table, the player and the policies, without the wallet
    // and the buy-in: what follows them, or sends to them, is left out.
    const FILES: &[&str] = &[
        "io/angzarr/examples/v1/table.proto",
        "io/angzarr/examples/v1/player.proto",
        "io/angzarr/examples/v1/policies.proto",
    ];
    let source = register(&descriptors(BLACKJACK), FILES, &[], "1.0.0").unwrap();
    assert_eq!(
        components(&source),
        [
            "pubtable_aggregate:crate::default_table_aggregate::DefaultTableAggregate",
            "pubplayer_aggregate:crate::default_player_aggregate::DefaultPlayerAggregate",
            "pubtable_player_policy:crate::default_table_player_policy::DefaultTablePlayerPolicy",
            "pubplayer_table_policy:crate::default_player_table_policy::DefaultPlayerTablePolicy",
        ]
    );
}

/// rustc with warnings denied on `source` as a library, `::angzarr_embedded`
/// a stub holding only what `Components` names where it is empty: the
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
        "pub struct Registry; pub struct Misconfigured;\n\
         pub trait Register { fn register(self, registry: &mut Registry) -> Result<(), Misconfigured>; }",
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
