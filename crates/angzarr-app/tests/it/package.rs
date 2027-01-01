//! A package that an application takes whole (`Starting::with_package`): what it registers
//! once it has its tables, and what it does beside the application.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_app::{HostError, SqliteTables, Work, in_memory, on_file};
use angzarr_build_alarms_app::adapters as alarms;
use angzarr_build_alarms_app::default_offer::DefaultOffer;
use angzarr_build_alarms_app::default_offer_deadline::DefaultOfferDeadline;
use angzarr_build_buyin_app::adapters;
use angzarr_build_buyin_app::default_wallet::DefaultWallet;
use angzarr_build_buyin_app::domain::WalletClient;
use angzarr_embedded::angzarr_bus::{Stop, StopHandle, stop};
use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded::markup::Client;
use angzarr_embedded::testing::ManualTime;
use angzarr_embedded::{BoxFuture, Misconfigured, Register as _, Registry, Time};
use test_dir::TestDir;

use crate::{alice, balance, components, deposit, started};

const TEN: Duration = Duration::from_secs(10);

/// Tells, as it is dropped, whether the application had been told to stop by then, which
/// asks `time` for the ten seconds that it may take.
struct Guard {
    time: Arc<ManualTime>,
    found: Arc<Mutex<Option<bool>>>,
    gone: StopHandle,
}

impl Drop for Guard {
    fn drop(&mut self) {
        *self.found.lock().unwrap() = Some(self.time.asked().contains(&TEN));
        self.gone.fire();
    }
}

/// A package whose work puts 500 into alice's wallet, as a client of the application's,
/// fires `did`, and goes on until it is dropped with `guard`.
fn depositor(
    did: StopHandle,
    guard: Guard,
) -> impl for<'a> FnOnce(&'a mut Registry, SqliteTables) -> BoxFuture<'a, Result<Work, Report>>
+ Send
+ 'static {
    move |_: &mut Registry, _: SqliteTables| {
        Box::pin(async move {
            let beside: Work = Box::new(move |client: Client, _: Arc<dyn Time>| {
                Box::pin(async move {
                    let _guard = guard;
                    let deposit = WalletClient::new(client).deposit(alice()).cents(500);
                    deposit.send([1; 16]).await.expect("taken");
                    did.fire();
                    std::future::pending::<()>().await;
                })
            });
            Ok(beside)
        })
    }
}

/// What a test sees of a [`depositor`].
struct Seen {
    did: Stop,
    gone: Stop,
    /// Whether the application had been told to stop when the work was dropped.
    found: Arc<Mutex<Option<bool>>>,
}

fn watched(time: &Arc<ManualTime>) -> (StopHandle, Guard, Seen) {
    let ((did, seen), (gone, gone_seen)) = (stop(), stop());
    let found = Arc::<Mutex<Option<bool>>>::default();
    let guard = Guard {
        time: Arc::clone(time),
        found: Arc::clone(&found),
        gone,
    };
    let seen = Seen {
        did: seen,
        gone: gone_seen,
        found,
    };
    (did, guard, seen)
}

/// Why: the clock of an application's alarms is such a work. It calls the application, so
/// it runs once that takes messages; and it ends first, or a stop would refuse what it
/// still sends, and report that as a failure.
#[tokio::test]
async fn a_package_s_work_runs_beside_the_application_and_ends_before_it() {
    let time = Arc::new(ManualTime::default());
    let (did, guard, seen) = watched(&time);
    let app = in_memory().time(Arc::clone(&time));
    let app = started(app.with_package(depositor(did, guard))).await;
    seen.did.fired().await;
    assert_eq!(balance(&app).await, 500);
    assert_eq!(*seen.found.lock().unwrap(), None, "it goes on");
    app.stop().await.unwrap();
    assert_eq!(*seen.found.lock().unwrap(), Some(false));
}

/// Why: a `main` that ends by a `?` drops the application without a stop. Work that went
/// on would hold the database open, for as long as the process lives.
#[tokio::test]
async fn work_ends_with_an_application_that_is_dropped() {
    let time = Arc::new(ManualTime::default());
    let (did, guard, seen) = watched(&time);
    let app = started(in_memory().with_package(depositor(did, guard))).await;
    seen.did.fired().await;
    drop(app.clone());
    assert!(!seen.gone.is_fired(), "one of its clones is still there");
    drop(app);
    seen.gone.fired().await;
}

/// A package of one aggregate, the wallet.
fn wallets(registry: &mut Registry, _: SqliteTables) -> BoxFuture<'_, Result<Work, Report>> {
    let wallet = adapters::Wallet(DefaultWallet::default());
    let taken = wallet.register(registry).map_err(|why| Report::of(&why));
    let beside: Work = Box::new(|_, _| Box::pin(std::future::ready(())));
    Box::pin(std::future::ready(taken.map(|()| beside)))
}

/// Every component of the buy-in but the wallet.
fn others(registry: &mut Registry) -> Result<(), Misconfigured> {
    let all = components();
    adapters::Table(all.table).register(registry)?;
    adapters::BuyIn(all.buy_in).register(registry)?;
    adapters::TableBuyInPolicy(all.table_buy_in_policy).register(registry)?;
    adapters::WalletBuyInPolicy(all.wallet_buy_in_policy).register(registry)?;
    adapters::BuyInWalletPolicy(all.buy_in_wallet_policy).register(registry)?;
    adapters::WalletTablePolicy(all.wallet_table_policy).register(registry)
}

const LISTED: &str = "
components:
  table: {}
  buyin: {}
  policy-table-buyin: {}
  policy-wallet-buyin: {}
  policy-buyin-wallet: {}
  policy-wallet-table: {}
";

/// Why: whoever lists his components in angzarr.yaml did not write those of a package,
/// and need not know their names; but he may, to see in one file all that runs. They are the
/// application's like any other.
#[tokio::test]
async fn a_package_s_components_need_not_be_listed_and_may_be() {
    let folder = TestDir::new("angzarr-app-package");
    let file = folder.join("angzarr.yaml");
    for list in [LISTED.to_string(), format!("{LISTED}  wallet: {{}}\n")] {
        std::fs::write(&file, list).unwrap();
        let app = on_file(&file).with(others).with_package(wallets);
        let app = app.start().await.expect("it starts");
        deposit(&app, 1, 500).await.unwrap();
        assert_eq!(balance(&app).await, 500);
        app.stop().await.unwrap();
        std::fs::remove_file(folder.join("angzarr.db")).unwrap();
    }
}

/// Why: `agg-scheduler: {}` without the package that brings it, and a misspelt name, are told
/// before the database is made; and so is an `expose` on what a package brings, which
/// nobody reaches from outside.
#[tokio::test]
async fn an_entry_that_names_nothing_is_told_before_the_database_is_made() {
    let told = async |entry: &str, package: bool| {
        let folder = TestDir::new("angzarr-app-package");
        let file = folder.join("angzarr.yaml");
        std::fs::write(&file, format!("{LISTED}  {entry}\n")).unwrap();
        let app = on_file(&file).with(others);
        let app = match package {
            true => app.with_package(wallets),
            false => app,
        };
        let told = app.start().await.err().expect("it does not start");
        assert!(!folder.join("angzarr.db").exists(), "{told}");
        told
    };
    let nowhere = |name: &str| HostError::NotRegistered {
        aggregate: name.to_string(),
    };
    assert_eq!(told("wallet: {}", false).await, nowhere("wallet"));
    assert_eq!(
        told("reactor-typo: {}", false).await,
        nowhere("reactor-typo")
    );
    let exposed = HostError::ExposedByPackage {
        aggregate: "wallet".to_string(),
    };
    assert_eq!(told("wallet: {expose: ip}", true).await, exposed);
}

/// Why: a package that does not fit is a slip in `main` as a component is, and is told by
/// the name of what does not. Nothing is left open: the next start finds the file free.
#[tokio::test]
async fn a_package_that_does_not_fit_ends_the_start_by_name() {
    let folder = TestDir::new("angzarr-app-package");
    let file = folder.join("angzarr.yaml");
    let twice = on_file(&file).with(components()).with_package(wallets);
    let told = twice.start().await.err().expect("the wallet twice");
    assert!(told.to_string().contains("wallet"), "{told}");
    let left: Vec<_> = std::fs::read_dir(folder.path()).unwrap().collect();
    assert_eq!(left.len(), 1, "no log beside the file: {left:?}");
}

/// Why: an alarm that is set where no scheduler is goes nowhere, and only much later does
/// somebody miss what it was to start. It is told at the start, before a database is made;
/// and an application that sets none is asked for nothing.
#[tokio::test]
async fn what_sets_alarms_does_not_start_without_the_scheduler() {
    let folder = TestDir::new("angzarr-app-package");
    let file = folder.join("angzarr.yaml");
    let sets = alarms::OfferDeadline(DefaultOfferDeadline);
    let starts = on_file(&file).with(alarms::Offer(DefaultOffer::default()));
    let refused = starts.with(sets).start().await.err();
    let component = "policy-offer-deadline".to_string();
    assert_eq!(refused, Some(HostError::NoScheduler { component }));
    let left = std::fs::read_dir(folder.path()).unwrap().count();
    assert_eq!(left, 0, "no database");
    let starts = on_file(&file).with(alarms::Offer(DefaultOffer::default()));
    let app = starts.start().await.expect("it sets none");
    app.stop().await.expect("stopped");
}
