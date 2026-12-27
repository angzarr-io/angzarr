//! An aggregate served by a child process, as a hand-written Rust policy names
//! it: its stand-in, generated from its proto among the adapters, its command
//! set and its event set. Blackjack's table crate hosts the table and its
//! two policies in process and the Python player as a child: the player's
//! stand-in is what those policies take as their target and source.

use crate::common;

use angzarr_codegen::adapters;
use common::*;
use test_dir::TestDir;

const PLAYER: &str = "io/angzarr/examples/v1/player.proto";
/// The buy-in's aggregates, its policies' proto left out.
const AGGREGATES: &[&str] = &["buyin/v1/wallet.proto", "buyin/v1/buy_in.proto"];

/// The adapters of `files`, every aggregate of theirs in another process.
fn stand_ins(set: &[u8], files: &[&str]) -> Result<String, angzarr_codegen::CodegenError> {
    let names = angzarr_codegen::component_names(set, files)?;
    let remote: Vec<&str> = names.iter().map(|c| c.aggregate.as_str()).collect();
    adapters(set, files, &remote)
}

/// Every impl of `ty` in `source`, as `(trait, body)` without spacing.
fn impls(source: &str, ty: &str) -> Vec<(String, String)> {
    let file = syn::parse_file(source).unwrap_or_else(|e| panic!("{e}:\n{source}"));
    let adapters = file.items.iter().find_map(|i| match i {
        syn::Item::Mod(module) if module.ident == "adapters" => module.content.as_ref(),
        _ => None,
    });
    adapters
        .expect("the module of the adapters")
        .1
        .iter()
        .filter_map(|i| match i {
            syn::Item::Impl(imp) if text(&imp.self_ty) == ty => Some((
                imp.trait_.as_ref().map(|t| text(&t.0)).unwrap_or_default(),
                imp.items.iter().map(text).collect(),
            )),
            _ => None,
        })
        .collect()
}

#[test]
fn test_a_stand_in_is_its_aggregates_command_and_event_sets_from_its_proto() {
    let source = stand_ins(&descriptors(BLACKJACK), &[PLAYER]).unwrap();
    let found = impls(&source, "PlayerAggregate");
    let traits: Vec<&str> = found.iter().map(|(t, _)| t.as_str()).collect();
    assert_eq!(
        traits,
        [
            "CommandTarget",
            "Decides<DecideMove>",
            "EventSource",
            "Ingests<RecordMoveRefused>"
        ],
        "{source}"
    );
    let body = |name: &str| &found.iter().find(|(t, _)| t == name).unwrap().1;
    assert_eq!(
        body("CommandTarget"),
        "constAGGREGATE:&'staticstr=\"player\";fncommand_types()->Vec<String>{vec![\"io.angzarr.examples.v1.DecideMove\".to_string()]}"
    );
    assert_eq!(
        body("EventSource"),
        "constAGGREGATE:&'staticstr=\"player\";fnevent_types()->Vec<String>{vec![\"io.angzarr.examples.v1.MoveDecided\".to_string(),\"io.angzarr.examples.v1.MoveRefused\".to_string()]}"
    );
    assert!(
        source.starts_with(&format!("// {}", angzarr_codegen::LICENCE_HEADER)),
        "{source}"
    );
}

/// Each aggregate of the files gets one, its commands as `Decides` and its
/// facts as `Ingests`.
#[test]
fn test_every_aggregate_of_the_files_gets_a_stand_in() {
    let source = stand_ins(&descriptors(BUYIN), AGGREGATES).unwrap();
    let traits =
        |ty: &str| -> Vec<String> { impls(&source, ty).into_iter().map(|(t, _)| t).collect() };
    assert_eq!(
        traits("Table"),
        [
            "CommandTarget",
            "Decides<JoinTable>",
            "Decides<SeatPlayer>",
            "EventSource"
        ]
    );
    assert_eq!(
        traits("BuyIn"),
        [
            "CommandTarget",
            "EventSource",
            "Ingests<RecordSeatRequested>",
            "Ingests<RecordHeld>",
            "Ingests<RecordHoldRefused>"
        ]
    );
    assert!(!impls(&source, "Wallet").is_empty(), "{source}");
}

/// `app` (a crate root) compiles, warnings
/// denied, against the markup's traits (a stub of angzarr-embedded's, their
/// shapes as its `markup`'s).
fn assert_compiles(app: &str) {
    use std::process::Command;
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-stand-ins"));
    crate::common::write(
        dir.join("stub.rs"),
        "pub mod markup {\n\
         pub struct Context;\n\
         pub struct Emit;\n\
         pub trait DomainMessage: Clone + Send + Sync + Sized + 'static {}\n\
         pub trait CommandTarget: 'static { const AGGREGATE: &'static str; fn command_types() -> Vec<String>; }\n\
         pub trait EventSource: 'static { const AGGREGATE: &'static str; fn event_types() -> Vec<String>; }\n\
         pub trait Decides<C: DomainMessage>: CommandTarget {}\n\
         pub trait Ingests<F: DomainMessage>: EventSource {}\n\
         }\n",
    )
    .unwrap();
    crate::common::write(dir.join("app.rs"), app).unwrap();
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    let run = |args: &[&str]| {
        Command::new(&rustc)
            .current_dir(&dir)
            .args(["--edition=2021", "--crate-type=lib", "-Dwarnings"])
            .args(args)
            .output()
            .expect("rustc on PATH")
    };
    let stub = run(&["--crate-name=angzarr_embedded", "stub.rs"]);
    assert!(
        stub.status.success(),
        "{}",
        String::from_utf8_lossy(&stub.stderr)
    );
    let built = run(&[
        "--crate-name=app",
        "--extern=angzarr_embedded=libangzarr_embedded.rlib",
        "app.rs",
    ]);
    assert!(
        built.status.success(),
        "{app}\n{}",
        String::from_utf8_lossy(&built.stderr)
    );
}

/// The stand-in compiles and a policy's bounds take it: its command set
/// as a target, its event set as a source.
#[test]
fn test_a_stand_in_compiles_and_is_a_policys_target_and_source() {
    let source = stand_ins(&descriptors(BLACKJACK), &[PLAYER]).unwrap();
    assert_compiles(&format!(
        "pub mod domain {{\n\
         #[derive(Clone)] pub struct DecideMove;\n\
         impl ::angzarr_embedded::markup::DomainMessage for DecideMove {{}}\n\
         #[derive(Clone)] pub struct RecordMoveRefused;\n\
         impl ::angzarr_embedded::markup::DomainMessage for RecordMoveRefused {{}}\n\
         }}\n\
         {source}\n\
         fn target<T: ::angzarr_embedded::markup::Decides<domain::DecideMove>>() -> &'static str {{\n\
         <T as ::angzarr_embedded::markup::CommandTarget>::AGGREGATE\n}}\n\
         fn source<T: ::angzarr_embedded::markup::EventSource>() -> Vec<String> {{ T::event_types() }}\n\
         pub fn check() -> (&'static str, Vec<String>) {{\n\
         (target::<adapters::PlayerAggregate>(), source::<adapters::PlayerAggregate>())\n}}\n"
    ));
}

/// A stand-in takes a policy's fact (angzarr decision 14.69): the bound
/// `Commands::fact` puts on its target, `Ingests` of the fact, whose
/// supertrait is the event set.
#[test]
fn test_a_stand_in_takes_a_policys_fact() {
    let source = stand_ins(&descriptors(BUYIN), AGGREGATES).unwrap();
    let messages = [
        "Deposit",
        "Hold",
        "RecordSeatRequested",
        "RecordHeld",
        "RecordHoldRefused",
        "CaptureHeld",
        "RefundCaptured",
        "JoinTable",
        "SeatPlayer",
    ];
    let domain: String = messages
        .iter()
        .map(|m| {
            format!(
                "#[derive(Clone)] pub struct {m};\n\
                 impl ::angzarr_embedded::markup::DomainMessage for {m} {{}}\n"
            )
        })
        .collect();
    assert_compiles(&format!(
        "#![allow(dead_code)]\n\
         pub mod domain {{\n{domain}}}\n\
         {source}\n\
         fn fact_target<T: ::angzarr_embedded::markup::Ingests<domain::RefundCaptured>>() -> &'static str {{\n\
         <T as ::angzarr_embedded::markup::EventSource>::AGGREGATE\n}}\n\
         pub fn check() -> &'static str {{ fact_target::<adapters::Wallet>() }}\n"
    ));
}
