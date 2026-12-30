//! What an author sees of starting and stopping an application.

use angzarr_app::{AppError, in_memory, on_file};
use angzarr_build_buyin_app::adapters;
use angzarr_build_buyin_app::default_buy_in_wallet_policy::DefaultBuyInWalletPolicy;
use angzarr_build_buyin_app::default_table::DefaultTable;
use angzarr_build_buyin_app::default_wallet::DefaultWallet;
use angzarr_embedded::{
    CommandBookExt as _, Scope,
    angzarr_proto::Any,
    v1::{CommandBook, Cover, Uuid},
};
use angzarr_embedded_host::HostError;
use test_dir::TestDir;

use crate::{balance, components, deposit, started};

fn folder() -> TestDir {
    TestDir::new("angzarr-app")
}

/// What an author reads where `main` returns the error.
fn told(refused: Result<angzarr_app::App, HostError>) -> String {
    match refused {
        Ok(_) => panic!("it started"),
        Err(error) => format!("{error:?}"),
    }
}

/// Why: this is what the crate is for. Events outlive the program that recorded them,
/// and a stop leaves the one file, whole: a copy of it alone is the whole store.
#[tokio::test]
async fn events_are_there_after_a_stop_and_a_new_start() {
    let folder = folder();
    let file = folder.join("angzarr.yaml");
    let app = started(on_file(&file)).await;
    deposit(&app, 1, 500).await.unwrap();
    app.stop().await.expect("closed");
    let left: Vec<_> = std::fs::read_dir(folder.path()).unwrap().collect();
    assert_eq!(left.len(), 1, "{left:?}");

    let app = started(on_file(&file)).await;
    assert_eq!(balance(&app).await, 500);
    app.stop().await.expect("closed");
}

/// Why: whoever still holds the application after its stop, a client above all, must be
/// told so, and not wait; and a stop asked for twice is one stop.
#[tokio::test]
async fn a_stopped_application_takes_nothing_more() {
    let app = started(in_memory()).await;
    let held = app.clone();
    app.stop().await.expect("closed");
    held.stop().await.expect("closed already");
    let late = deposit(&held, 1, 500).await.unwrap_err().to_string();
    assert!(late.contains("ANGZARR_REASON_COMPONENT_STOPPED"), "{late}");
}

/// Why: nothing prevents a second program on one database, so what it does is known: each
/// reads what the other recorded, and neither loses or repeats an event.
#[tokio::test]
async fn two_applications_on_one_database_lose_nothing() {
    let folder = folder();
    let file = folder.join("angzarr.yaml");
    let (one, two) = (started(on_file(&file)).await, started(on_file(&file)).await);
    deposit(&one, 1, 500).await.unwrap();
    deposit(&two, 2, 30).await.unwrap();
    deposit(&one, 3, 4).await.unwrap();
    // Sent again to the other: it is recorded already.
    deposit(&two, 3, 4).await.unwrap();
    assert_eq!((balance(&one).await, balance(&two).await), (534, 534));
    one.stop().await.expect("closed");
    deposit(&two, 4, 1).await.unwrap();
    assert_eq!(balance(&two).await, 535);
    two.stop().await.expect("closed");
}

/// Why: the first thing that goes wrong for an author is the file. He must read which
/// one, and what is the matter with it, and not that something failed.
#[tokio::test]
async fn a_file_that_cannot_be_opened_is_named_with_the_reason() {
    let folder = folder();
    std::fs::write(
        folder.join("notes.txt"),
        "no database, just my notes, but long enough",
    )
    .unwrap();
    for (file, why) in [
        ("nowhere/shop.db", "unable to open database file"),
        ("notes.txt", "file is not a database"),
    ] {
        let settings = folder.join("angzarr.yaml");
        std::fs::write(&settings, format!("store: {{path: {file}}}\n")).unwrap();
        let app = on_file(settings);
        let file = folder.join(file);
        let refused = app.with(components()).start().await;
        let told = told(refused);
        assert!(told.contains(why), "{told}");
        assert!(told.contains(&file.display().to_string()), "{told}");
    }
}

/// Why: a component taken twice, or a policy whose aggregate is missing, is a slip in
/// `main`. It is told at the start, by name, and no file is made for it.
#[tokio::test]
async fn a_component_that_does_not_fit_is_refused_by_name_and_no_file_is_made() {
    let folder = folder();
    let file = folder.join("angzarr.yaml");
    let wallet = || adapters::Wallet(DefaultWallet::default());
    let twice = on_file(&file).with(wallet()).with(wallet());
    let twice = told(twice.with(components()).start().await);
    assert!(twice.contains("wallet"), "{twice}");
    assert!(!folder.join("angzarr.db").exists());

    let alone = adapters::BuyInWalletPolicy(DefaultBuyInWalletPolicy);
    let alone = told(on_file(&file).with(wallet()).with(alone).start().await);
    assert!(alone.contains("policy-buyin-wallet"), "{alone}");
}

/// Why: an author takes a component out of `main`, or forgets it. Its events stay in the
/// file, and are there again once it is back; until then a message to it is refused by
/// name, not lost.
#[tokio::test]
async fn a_component_left_out_loses_nothing_and_is_missed_by_name() {
    let folder = folder();
    let file = folder.join("angzarr.yaml");
    let app = started(on_file(&file)).await;
    deposit(&app, 1, 500).await.unwrap();
    app.stop().await.expect("closed");

    let without = on_file(&file).with(adapters::Table(DefaultTable::default()));
    let without = without.start().await.expect("it starts");
    let missed = deposit(&without, 2, 1).await.unwrap_err().to_string();
    assert!(missed.contains("wallet"), "{missed}");
    without.stop().await.expect("closed");

    let app = started(on_file(&file)).await;
    assert_eq!(balance(&app).await, 500);
    app.stop().await.expect("closed");
}

/// Why: what goes wrong after the start ends in `main` as well, whichever call it came
/// from. An author reads a sentence there; and of an error of his own, what it says.
#[tokio::test]
async fn an_error_after_the_start_is_read_as_a_sentence() {
    let wallet = Cover {
        aggregate: "wallet".to_string(),
        root: Some(Uuid::from_bytes([1; 16])),
        edition: None,
    };
    let app = in_memory().start().await.expect("nothing is wrong yet");
    let told = |error: AppError| format!("{error:?}");
    let sent = told(deposit(&app, 1, 500).await.unwrap_err().into());
    let whole = CommandBook::command(wallet.clone(), Any::default()).with_id([1; 16].into());
    let handled = told(app.handle(whole).await.unwrap_err().into());
    let caught_up = app.catch_up("nobody", Scope::Stream(wallet)).await;
    let caught_up = told(caught_up.err().expect("no such handler").into());
    app.stop().await.expect("closed");
    let stopped = told(deposit(&app, 1, 500).await.unwrap_err().into());
    for told in [&sent, &handled, &caught_up, &stopped] {
        assert!(
            !told.contains("ANGZARR_REASON") && !told.contains("angzarr-"),
            "{told}"
        );
        assert!(told.contains(' ') && !told.contains("CodedError"), "{told}");
    }
    let own = std::io::Error::other("the printer is on fire");
    assert_eq!(told(own.into()), "the printer is on fire");
}
