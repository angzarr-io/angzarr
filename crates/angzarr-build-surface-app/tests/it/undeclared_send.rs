//! A policy's reaction compiles only for what its proto's `sends`
//! declares: sending anything else is refused by the compiler with the
//! runtime's `on_unimplemented` message, naming the proto. So is a policy
//! or a reactor whose commands can be refused, without its refusal callback,
//! and a reactor without a verdict that is asked of it. Proved by
//! compiling against this crate, as an application's own code would be, with
//! rustc and the libraries cargo built for this test.

use std::path::Path;

use file_system::Fs;
use test_dir::TestDir;

use crate::compiled::{compile, real};

/// The reaction of `body`, sending through the buy-in policy's marker.
fn reaction(body: &str) -> String {
    format!(
        "use angzarr_build_surface_app::domain::surface::v1::*;\n\
         pub fn react(wallet: WalletRoot) -> Outputs<BuyInWalletPolicySends> {{\n    \
             {body}\n\
         }}\n"
    )
}

/// The proof is sound: what the proto declares (Hold, sent by its root
/// field) compiles, so a
/// refusal of anything else is the undeclared send's, not the harness's.
#[test]
fn a_declared_send_compiles() {
    let declared = compile(&reaction(
        "Outputs::new().send(Hold { cents: 1, wallet: wallet.uuid().clone() })",
    ));
    assert_eq!(declared, None);
}

/// A type marking a (root) field is sent with no root (decision 14.150;
/// C-1100): its root is its field's, so handing it one, even its own
/// aggregate's, does not compile.
#[test]
fn a_rooted_send_takes_no_root() {
    let rooted = compile(&reaction(
        "Outputs::new().send_to(wallet.clone(), Hold { cents: 1, wallet: wallet.uuid().clone() })",
    ))
    .expect("a root handed to a rooted send is refused");
    assert!(
        rooted.contains("Unrooted") && rooted.contains("Hold"),
        "{rooted}"
    );
}

/// A send the proto does not declare (Payout, a fact of the wallet's the
/// policy's `sends` does not list) does not compile, and the compiler
/// says why: `Sends`' on_unimplemented message and its note pointing at
/// the .proto.
#[test]
fn an_undeclared_send_does_not_compile() {
    let undeclared = compile(&reaction(
        "Outputs::new().send_to(wallet, Payout { cents: 1 })",
    ))
    .expect("an undeclared send is refused");
    assert!(
        undeclared.contains(
            "`angzarr_build_surface_app::domain::surface::v1::BuyInWalletPolicySends` does not list \
             `angzarr_build_surface_app::domain::surface::v1::Payout` in its `sends`"
        ),
        "{undeclared}"
    );
    assert!(
        undeclared.contains(
            "add `angzarr_build_surface_app::domain::surface::v1::Payout` to its `sends` in its .proto"
        ),
        "{undeclared}"
    );
}

/// The buy-in's policy, whose Hold can be refused, with `callback` beside its
/// reaction.
fn policy(callback: &str) -> String {
    format!(
        "use angzarr_build_surface_app::domain::surface::v1::*;\n\
         pub struct Mine;\n\
         impl BuyInWalletPolicy for Mine {{\n    \
             fn buy_in_started(&self, _: &BuyInStarted, _: &PolicyContext)\n        \
                 -> Result<Outputs<BuyInWalletPolicySends>, Bug> {{ Ok(Outputs::new()) }}\n    \
             {callback}\n\
         }}\n"
    )
}

/// Why (C-1042, C-2141): who sends a command that can be refused has to say
/// what a refusal leads to. Found any later than at the build, the first
/// refusal would find it, and be a dead letter. With the callback the same
/// policy compiles, so nothing else is wrong with it.
#[test]
fn a_policy_whose_command_can_be_refused_does_not_compile_without_its_callback() {
    let missing = compile(&policy("")).expect("its refusal callback is required");
    assert!(
        missing.contains("missing: `refused`") && missing.contains("impl BuyInWalletPolicy"),
        "{missing}"
    );
    let callback = "fn refused(&self, _: BuyInWalletPolicyCommand, \
                    _: BuyInWalletPolicyRefusal, _: &Refused) \
                    -> Result<Option<HoldLost>, Bug> { Ok(None) }";
    assert_eq!(compile(&policy(callback)), None);
}

/// A reactor of `interface` with `functions`.
fn reactor(interface: &str, functions: &[&str]) -> String {
    let functions = functions.join("\n    ");
    format!(
        "use angzarr_build_surface_app::domain::surface::v1::*;\n\
         pub struct Mine;\n\
         impl {interface} for Mine {{\n    \
             {functions}\n\
         }}\n"
    )
}

/// Every function that ShipmentBooker's author must write, by its name.
const BOOKER: [(&str, &str); 4] = [
    (
        "order_placed_verdict",
        "async fn order_placed_verdict(&self, _: &OrderPlaced, _: &ReactorContext) \
         -> Result<Verdict<Outputs<ShipmentBookerSends>>, Bug> { Ok(Verdict::Deliver) }",
    ),
    (
        "order_placed",
        "async fn order_placed(&self, _: &OrderPlaced, _: &ReactorContext) \
         -> Result<Outputs<ShipmentBookerSends>, Bug> { Ok(Outputs::new()) }",
    ),
    (
        "refused_verdict",
        "async fn refused_verdict(&self, _: ShipmentBookerCommand, _: ShipmentBookerRefusal, \
         _: &ReactorContext) -> Result<Verdict<Option<ShipmentBookerCompensation>>, Bug> \
         { Ok(Verdict::Skip(None)) }",
    ),
    (
        "refused",
        "async fn refused(&self, _: ShipmentBookerCommand, _: ShipmentBookerRefusal, \
         _: &ReactorContext) -> Result<Option<ShipmentBookerCompensation>, Bug> { Ok(None) }",
    ),
];

/// Why (C-2141, C-1042; tests 3 and 5 of ruling 477): a reactor's act is done
/// outside, where only its author can say whether it was done already. Left out,
/// the verdict would be missed at the first crash, by an order shipped twice.
/// So each function missing fails the build, which names the reactor and it.
#[test]
fn a_reactor_does_not_compile_without_each_act_and_its_verdict() {
    let whole = BOOKER.map(|(_, function)| function);
    assert_eq!(compile(&reactor("ShipmentBooker", &whole)), None);
    for (missing, _) in BOOKER {
        let others = (BOOKER.iter()).filter(|(name, _)| *name != missing);
        let others: Vec<&str> = others.map(|(_, function)| *function).collect();
        let error = compile(&reactor("ShipmentBooker", &others)).expect(missing);
        assert!(
            error.contains(&format!("missing: `{missing}`"))
                && error.contains("impl ShipmentBooker"),
            "{missing}: {error}"
        );
    }
}

/// Why (C-2142, C-0861; tests 4 and 5 of ruling 477): of a reactor whose act may
/// run again, and none of whose messages can be refused, nothing is asked but
/// the act: any more would be code that nobody calls.
#[test]
fn an_idempotent_reactor_that_nobody_refuses_compiles_with_its_act_alone() {
    let act = "async fn order_placed(&self, _: &OrderPlaced, _: &ReactorContext) \
               -> Result<Outputs<LabelPrinterSends>, Bug> { Ok(Outputs::new()) }";
    assert_eq!(compile(&reactor("LabelPrinter", &[act])), None);
}

/// Why (C-1301): what an ingester's proto does not list, its coordinator refuses once it
/// runs, a record at a time. The compiler says it first; what is listed compiles, so
/// nothing else is wrong with the rest.
#[test]
fn an_ingester_hands_in_only_what_its_proto_lists() {
    let handing_in = |fact: &str| {
        compile(&format!(
            "use angzarr_build_surface_app::domain::surface::v1::*;\n\
             pub async fn hand_in(feeds: &Feeds<BankFeedSends>, order: OrderRoot) \
             -> Result<(), IngestError> {{\n    \
                 Ok(feeds.hand_in({fact}.to(order).id(\"t-1\")).await?)\n\
             }}\n"
        ))
    };
    assert_eq!(handing_in("RecordPaid { cents: 1 }"), None);
    let undeclared = handing_in("RecordLabel {}").expect("an undeclared fact is refused");
    assert!(
        undeclared.contains("BankFeedSends` does not list")
            && undeclared.contains("::RecordLabel` to its `sends` in its .proto"),
        "{undeclared}"
    );
}

/// What `angzarr scaffold rust` writes of `protos`, found under `own` with
/// angzarr's of the spec, its layers at `domain`: each file's name and source.
fn scaffolded(own: &Path, protos: &[&str], domain: &[(&str, &str)]) -> Vec<(String, String)> {
    let scratch = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-scaffold"));
    let own = own.display().to_string();
    let spec = angzarr_project::proto_dir().display().to_string();
    let fs = real(&scratch);
    let src = scratch.join("src");
    let written = angzarr_build::scaffold_with_into(
        &fs,
        &src,
        protos,
        &angzarr_build::Protoc {
            includes: angzarr_build::Includes::vendored(&[&own], &spec),
            scratch: &scratch.join("protoc"),
            program: Path::new("protoc"),
        },
        angzarr_build::Existing::Keep,
        &angzarr_build::LayerPaths { wire: &[], domain },
    );
    written.expect("it is scaffolded");
    let files = fs.read_dir(&src).expect("it is written").into_iter();
    let mut files: Vec<(String, String)> = files
        .map(|entry| {
            let source = fs.read(&src.join(&entry.name)).expect("a file");
            let source = String::from_utf8(source).expect("a text");
            (entry.name.to_string_lossy().into_owned(), source)
        })
        .collect();
    files.sort();
    files
}

/// Why (test 8 of ruling 477): the scaffold is what an author starts from. One
/// that does not build would have them mend code that they did not write.
#[test]
fn a_reactors_and_an_ingesters_scaffold_compiles() {
    let protos = Path::new(env!("CARGO_MANIFEST_DIR")).join("proto");
    // One proto of a crate of two packages does not show where its own is.
    let domain = &[("surface.v1", "crate::domain::surface::v1")];
    let files = scaffolded(&protos, &["surface/v1/shipping.proto"], domain);
    for file in [
        "default_shipment_booker.rs",
        "default_label_printer.rs",
        "default_bank_feed.rs",
    ] {
        let (_, source) = files.iter().find(|(name, _)| name == file).expect(file);
        let source = source.replace("crate::domain", "angzarr_build_surface_app::domain");
        assert_eq!(compile(&source), None, "{file}");
    }
}

/// Why: the same, of an aggregate, whose commands that can be refused, and whose facts,
/// fail each in their own type.
#[test]
fn an_aggregates_scaffold_compiles() {
    let protos = Path::new(env!("CARGO_MANIFEST_DIR")).join("proto");
    let domain = &[("surface.v1", "crate::domain::surface::v1")];
    let files = scaffolded(&protos, &["surface/v1/wallet.proto"], domain);
    let (_, source) = (files.iter().find(|(name, _)| name == "default_wallet.rs")).unwrap();
    let source = source.replace("crate::domain", "angzarr_build_surface_app::domain");
    assert_eq!(compile(&source), None);
}

/// Why: the same, of a wiring crate (decision 14.153). There the interfaces, the
/// outputs and the choices of refusals are the wiring crate's, whatever aggregates
/// its policies and reactors send to, and every message is another crate's.
#[test]
fn a_wiring_crates_scaffold_compiles() {
    let protos = Path::new(env!("CARGO_MANIFEST_DIR")).join("../angzarr-codegen/tests/fixtures");
    let wired = [
        "wiring/policies/v1/policies.proto",
        "wiring/reactors/v1/reactors.proto",
    ];
    let approvals = "::angzarr_build_wiring_approvals_app::domain";
    let scheduler = "::angzarr_build_wiring_scheduler_app::domain";
    let aggregates = [
        ("wiring.approvals.v1", approvals),
        ("wiring.scheduler.v1", scheduler),
    ];
    let files = scaffolded(&protos, &wired, &aggregates);
    let names: Vec<&str> = files.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        names,
        [
            "default_approvals_scheduler_policy.rs",
            "default_scheduler_approvals_policy.rs",
            "default_slot_renewer.rs",
        ]
    );
    for (file, source) in &files {
        let source = source.replace("crate::domain", "angzarr_build_wiring_app::domain");
        assert_eq!(compile(&source), None, "{file}");
    }
}
