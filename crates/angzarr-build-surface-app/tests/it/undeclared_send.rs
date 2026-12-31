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
/// aggregate's, does not compile, and the compiler says which function it is.
#[test]
fn a_rooted_send_takes_no_root() {
    let rooted = compile(&reaction(
        "Outputs::new().send_to(wallet.clone(), Hold { cents: 1, wallet: wallet.uuid().clone() })",
    ))
    .expect("a root handed to a rooted send is refused");
    let said =
        "`angzarr_build_surface_app::domain::surface::v1::Hold` takes no root of its aggregate";
    for said in [
        said,
        "if a field of it names its stream, `send(..)`, with no root",
    ] {
        assert!(rooted.contains(said), "{said}: {rooted}");
    }
}

/// Why (C-1100): without a root such a message has no stream. An author who forgot it has to
/// read what to write, not which types have a trait that he never heard of.
#[test]
fn a_send_of_a_message_that_marks_no_stream_says_to_name_its_root() {
    let unrooted = "Outputs::new().send(ReserveStock { booking: booking.to_string() })";
    let unrooted = compile(&booking(unrooted)).expect("it has no stream");
    let said = "`angzarr_build_surface_app::domain::surface::v1::ReserveStock` marks no stream: \
                name its root, `send_to(root, ..)`";
    assert!(unrooted.contains(said), "{unrooted}");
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

/// `body`, sending through the shipment booker's marker, which its proto lets send two
/// messages that name no stream.
fn booking(body: &str) -> String {
    format!(
        "use angzarr_build_surface_app::domain::surface::v1::*;\n\
         pub fn told(\n    \
             order: OrderRoot, stock: StockRoot, booking: &str,\n\
         ) -> Outputs<ShipmentBookerSends> {{\n    \
             {body}\n\
         }}\n"
    )
}

/// Why (rulings 786 and 787): an outbound message is written as a client's call is, a step
/// for each field and then `send`, here with no id, which angzarr makes. The root comes
/// first where the type marks none, and several messages are one chain.
#[test]
fn a_message_is_built_as_a_clients_call_is() {
    let rooted = "Outputs::new().hold().cents(1).wallet(wallet.uuid().clone()).send()";
    assert_eq!(compile(&reaction(rooted)), None);
    let chain = "Outputs::new()\n        \
                     .reserve_stock(stock).booking(booking).send()\n        \
                     .record_booking(order).booking(booking).send()";
    assert_eq!(compile(&booking(chain)), None);
}

/// Why (the owner's "allow the struct too"): a policy that has a message whole sends it as
/// before, and may do so beside one that it builds.
#[test]
fn a_whole_message_and_a_built_one_are_one_chain() {
    let both = "Outputs::new()\n        \
                    .send_to(stock, ReserveStock { booking: booking.to_string() })\n        \
                    .record_booking(order).booking(booking).send()\n        \
                    .send_to(OrderRoot::of(angzarr_build_surface_app::angzarr_embedded::v1::Uuid::default()), \
                             RecordBooking { booking: booking.to_string() })";
    assert_eq!(compile(&booking(both)), None);
}

const ALARM: &str = "angzarr_build_surface_app::domain::surface::alarms::v1::RecordAlarm";

/// Why (C-2146): only the sender knows whom a fact that any aggregate may take is for, and
/// its root says it.
#[test]
fn a_fact_that_any_aggregate_may_take_is_built_with_the_root_of_one() {
    let alarm = |names: &str| {
        compile(&format!(
            "use angzarr_build_surface_app::domain::surface::alarms::v1::RecordAlarmOutputs as _;\n\
             use angzarr_build_surface_app::domain::surface::v1::*;\n\
             pub fn told(pot: PotRoot, stock: StockRoot) -> Outputs<AlarmPolicySends> {{\n    \
                 let _ = (&pot, &stock);\n    \
                 Outputs::new().{names}\n\
             }}\n"
        ))
    };
    let two = "record_alarm(pot).note(\"a\").send().record_alarm(stock).note(\"b\").send()";
    assert_eq!(alarm(two), None);
    // Whole, it has a function of its own, which whoever takes another is told of.
    let whole = "RecordAlarm { note: String::new() }";
    let imported = |sent: &str| alarm(&sent.replace("RecordAlarm", ALARM));
    assert_eq!(imported(&format!("send_to_any(pot, {whole})")), None);
    for sent in [format!("send({whole})"), format!("send_to(pot, {whole})")] {
        let refused = imported(&sent).expect("neither is for it");
        let said = "a fact that any aggregate may take: `send_to_any(root, ..)`";
        assert!(refused.contains(said), "{sent}: {refused}");
    }
    let nobody = alarm("record_alarm().note(\"a\").send()").expect("it is for nobody");
    assert!(nobody.contains("argument"), "{nobody}");
}

/// Why: what the build refuses of a whole message it refuses of a built one, in the same
/// words: else the usual form would be the one that hides the mistake.
#[test]
fn a_built_message_that_the_proto_does_not_declare_does_not_compile() {
    let undeclared = compile(&reaction("Outputs::new().payout(wallet).cents(1).send()"))
        .expect("an undeclared message is refused");
    let of = "angzarr_build_surface_app::domain::surface::v1::";
    for said in [
        format!("`{of}BuyInWalletPolicySends` does not list `{of}Payout` in its `sends`"),
        format!("add `{of}Payout` to its `sends` in its .proto"),
    ] {
        assert!(undeclared.contains(&said), "{said}: {undeclared}");
    }
}

/// Why (C-1100): a root of another aggregate would put the message on no stream of its own,
/// and one given beside the field that names it could say another.
#[test]
fn a_built_message_takes_the_root_that_its_type_asks_for() {
    let other = "Outputs::new().reserve_stock(order).booking(booking).send()";
    let other = compile(&booking(other)).expect("an order's root");
    assert!(
        other.contains("expected `StockRoot`, found `OrderRoot`"),
        "{other}"
    );
    let twice = compile(&reaction("Outputs::new().hold(wallet).cents(1).send()"));
    let twice = twice.expect("Hold names its wallet");
    assert!(twice.contains("argument"), "{twice}");
}

/// Why: a chain that is not sent would lose its message without a word.
#[test]
fn a_built_message_that_is_not_sent_does_not_compile() {
    let last = "Outputs::new().reserve_stock(stock).booking(booking)";
    let last = compile(&booking(last)).expect("nothing is sent");
    assert!(
        last.contains("expected `Outputs<ShipmentBookerSends>`")
            && last.contains("ReserveStockCall"),
        "{last}"
    );
    let first = "Outputs::new().reserve_stock(stock).booking(booking)\n        \
                     .record_booking(order).booking(booking).send()";
    let first = compile(&booking(first)).expect("the first is not sent");
    assert!(
        first.contains("no method named `record_booking`") && first.contains("ReserveStockCall"),
        "{first}"
    );
}

/// Why: a chain ends in `send()`, which reads like an act. Outputs that nobody answers with
/// send nothing, and the message would be lost without a word.
#[test]
fn outputs_that_nobody_answers_with_are_told_of() {
    let dropped = "let first: Outputs<ShipmentBookerSends> = Outputs::new();\n    \
                   first.reserve_stock(stock).booking(booking).send();\n    \
                   Outputs::new().record_booking(order).booking(booking).send()";
    let dropped = format!("#![deny(unused_must_use)]\n{}", booking(dropped));
    let dropped = compile(&dropped).expect("the first is lost");
    assert!(dropped.contains("nothing is sent of"), "{dropped}");
}

/// Why: the difference between the two forms, which the generated text and the page tell the
/// author: the compiler finds a field that a whole message lacks, and not one that nobody
/// gave to a built one. That one is found as it is sent (`built.test.rs`).
#[test]
fn only_a_whole_message_has_its_fields_counted_by_the_compiler() {
    let whole = compile(&booking("Outputs::new().send_to(stock, ReserveStock {})"));
    let whole = whole.expect("a field is missing");
    assert!(whole.contains("missing field `booking`"), "{whole}");
    let built = "Outputs::new().reserve_stock(stock).send()";
    assert_eq!(compile(&booking(built)), None);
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

/// Why (518 and the owner's "one interface"): a compensation is built as any other message
/// is, one fact or none, and `refused` keeps its answer, so that a whole one stays valid. A
/// fact that `sends` does not list fails the build, and so does one that is not sent.
#[test]
fn a_compensation_is_built_or_whole() {
    let refused = |answer: &str| {
        compile(&policy(&format!(
            "fn refused(&self, _: BuyInWalletPolicyCommand, _: BuyInWalletPolicyRefusal, \
             _: &Refused) -> Result<Option<HoldLost>, Bug> {{ {answer} }}"
        )))
    };
    for valid in [
        "Ok(Compensation::new().hold_lost().short(1).send()?)",
        "Ok(Some(HoldLost { short: 1 }))",
    ] {
        assert_eq!(refused(valid), None, "{valid}");
    }
    let other = refused("Ok(Compensation::new().payout().cents(1).send()?)");
    let other = other.expect("a payout is no compensation of it");
    assert!(
        other.contains("HoldLost") && other.contains("Payout"),
        "{other}"
    );
    let unsent = refused("Ok(Compensation::new().hold_lost().short(1))");
    assert!(unsent.expect("it is not sent").contains("HoldLostCall"));
}

/// Why: a reactor that may compensate with one of several facts, in its act or in the
/// verdict before it, builds each of them the same way.
#[test]
fn a_reactors_compensation_is_built_in_its_verdict_too() {
    let verdict = "async fn refused_verdict(&self, _: ShipmentBookerCommand, \
                   _: ShipmentBookerRefusal, _: &ReactorContext) \
                   -> Result<Verdict<Option<ShipmentBookerCompensation>>, Bug> \
                   { Ok(Verdict::Skip(Compensation::new().record_stock_short().booking(\"b\").send()?)) }";
    let functions = BOOKER.map(|(name, function)| match name {
        "refused_verdict" => verdict,
        _ => function,
    });
    assert_eq!(compile(&reactor("ShipmentBooker", &functions)), None);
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

/// A function of an ingester's program: `body`, given its client and a root.
fn ingesting(body: &str) -> Option<String> {
    compile(&format!(
        "use angzarr_build_surface_app::domain::surface::v1::*;\n\
         use angzarr_build_surface_app::angzarr_embedded::KernelError;\n\
         fn spawned(_: impl Send + 'static) {{}}\n\
         pub async fn ingest(bank: BankFeedClient, order: OrderRoot) -> Result<(), KernelError> {{\n    \
             {body}\n\
         }}\n"
    ))
}

/// Why (C-1301): what an ingester's proto does not list, its coordinator refuses once it
/// runs, a record at a time. The compiler says it first: its client has no function for
/// it. What is listed compiles, so nothing else is wrong with the rest.
#[test]
fn an_ingester_hands_in_only_what_its_proto_lists() {
    let listed = "bank.record_paid(order).cents(1).send(\"t-1\").await?;\n    Ok(())";
    assert_eq!(ingesting(listed), None);
    let unlisted = ingesting("bank.record_label(order).send(\"t-1\").await");
    let unlisted = unlisted.expect("an undeclared fact is refused");
    assert!(
        unlisted.contains("no method named `record_label`")
            && unlisted.contains("::BankFeedClient`"),
        "{unlisted}"
    );
}

/// Why (the owner's "struct there too"): a fact is handed in whole by the same words as from a
/// policy, beside a feed's place and without one. What is not listed, an id that is none and
/// another aggregate's root fail the build as they do of a built one.
#[test]
fn a_whole_fact_is_handed_in_as_a_built_one_is() {
    let whole = "bank.send_to(order.clone(), RecordPaid { cents: 1 }, &format!(\"t-{}\", 1)).await?;\n    \
                 let mut statement = bank.feed(\"statement\").await?;\n    \
                 let _: angzarr_build_surface_app::angzarr_embedded::v1::DeliveryOutcome = \
                 statement.at(1_u64).send_to(order.clone(), RecordPaid { cents: 1 }, \"t-2\").await?;\n    \
                 spawned(async move { bank.send_to(order, RecordPaid { cents: 1 }, \"t-3\").await });\n    \
                 Ok(())";
    assert_eq!(ingesting(whole), None);
    let of = "angzarr_build_surface_app::domain::surface::v1::";
    let unlisted = format!("`{of}BankFeedClient` does not list `{of}RecordLabel` in its `sends`");
    for (call, said) in [
        ("send_to(order, RecordLabel {}, \"t-1\")", unlisted.as_str()),
        ("send(RecordPaid { cents: 1 }, \"t-1\")", "Rooted"),
        (
            "send_to(order, RecordPaid { cents: 1 }, None)",
            "no id that this message is sent under",
        ),
        (
            "send_to(StockRoot::of(order.uuid().clone()), RecordPaid { cents: 1 }, \"t-1\")",
            "OrderRoot",
        ),
    ] {
        for by in ["bank", "bank.feed(\"statement\").await?.at(1_u64)"] {
            let error = ingesting(&format!("{by}.{call}.await?;\n    Ok(())"));
            let error = error.unwrap_or_else(|| panic!("{by}.{call} compiles"));
            assert!(error.contains(said), "{by}.{call}: {error}");
        }
    }
}

/// Why (decision 308): a payment sent without the bank's id for it could not be told from
/// its repeat, and its author would learn that from the coordinator, in production.
#[test]
fn a_fact_whose_type_marks_no_parts_of_its_id_does_not_compile_without_one() {
    for none in ["", "None"] {
        let body = format!("bank.record_paid(order).cents(1).send({none}).await?;\n    Ok(())");
        let error = ingesting(&body).expect("an id is required");
        assert!(error.contains("&str"), "{error}");
    }
}

/// Why (ruling 784): two tasks that moved one feed on would each say where it stands. The
/// client may go to any number of tasks, and so may a feed, to one.
#[test]
fn one_feed_in_two_tasks_does_not_compile() {
    let one = "let mut feed = bank.feed::<u64>(\"statement\").await?;\n    \
               spawned(async move { feed.at(1).record_paid(order).cents(1).send(\"t-1\").await });\n    \
               spawned(async move { bank.clone() });\n    Ok(())";
    assert_eq!(ingesting(one), None);
    let two = "let mut feed = bank.feed::<u64>(\"statement\").await?;\n    \
               let first = feed.at(1);\n    let second = feed.at(2);\n    \
               first.record_paid(order.clone()).cents(1).send(\"t-1\").await?;\n    \
               second.record_paid(order).cents(1).send(\"t-2\").await?;\n    Ok(())";
    let error = ingesting(two).expect("it is borrowed");
    assert!(error.contains("E0499"), "{error}");
    let cloned = ingesting("let _ = bank.feed::<u64>(\"statement\").await?.clone();\n    Ok(())");
    let error = cloned.expect("a feed has no clone");
    assert!(error.contains("no method named `clone`"), "{error}");
}

/// What `angzarr scaffold components` writes of `protos`, found under `own` with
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
fn a_reactors_scaffold_compiles_and_an_ingester_has_none() {
    let protos = Path::new(env!("CARGO_MANIFEST_DIR")).join("proto");
    // One proto of a crate of two packages does not show where its own is.
    let domain = &[("surface.v1", "crate::domain::surface::v1")];
    let files = scaffolded(&protos, &["surface/v1/shipping.proto"], domain);
    let file = "default_bank_feed.rs";
    assert!(!files.iter().any(|(name, _)| name == file));
    for file in ["default_shipment_booker.rs", "default_label_printer.rs"] {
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
