//! The alarm that a policy sets goes off, with nothing written for it but the logic.

use std::sync::Arc;
use std::time::Duration;

use angzarr_app::{App, in_memory, on_file};
use angzarr_build_alarms_app::domain::{OfferClient, OfferEvent, OfferRoot};
use angzarr_embedded::Time as _;
use angzarr_embedded::markup::AggregateRoot as _;
use angzarr_embedded::testing::ManualTime;
use test_dir::TestDir;

use crate::with_alarms;

pub(crate) const MINUTE: Duration = Duration::from_secs(60);
/// How long a wait lasts before it fails the test: never the way it passes.
const SAFETY_NET: Duration = Duration::from_secs(20);

pub(crate) fn offer() -> OfferRoot {
    OfferRoot::natural("a bicycle").expect("a name")
}

/// The offer made, open for a minute.
async fn made(app: &App, time: &ManualTime) {
    let make = OfferClient::new(app).make_offer(offer());
    let made = make.open_until(time.now() + MINUTE).send([1; 16]).await;
    made.expect("taken");
}

/// Whether the offer lapsed, by its last event.
async fn lapsed(app: &App) -> bool {
    let events = app.read_stream(&offer()).await.expect("it reads");
    matches!(
        events.last().map(|last| last.event()),
        Some(OfferEvent::OfferLapsed(_))
    )
}

pub(crate) async fn until_it_lapsed(app: &App) {
    let lapses = async {
        while !lapsed(app).await {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let waited = tokio::time::timeout(SAFETY_NET, lapses).await;
    waited.expect("the alarm goes off");
}

/// Why: this is what the package is for. A policy sets an alarm, its time comes, and the
/// aggregate is told, with no clock, no table and no scheduler that the author wrote. An
/// offer that was accepted in time is not told.
#[tokio::test]
async fn an_alarm_goes_off_when_its_time_comes() {
    let time = Arc::new(ManualTime::default());
    let app = with_alarms(in_memory(), &time).start().await;
    let app = app.expect("it starts");
    made(&app, &time).await;
    app.quiet().await;
    assert!(!lapsed(&app).await, "its time has not come");
    time.pass(MINUTE);
    until_it_lapsed(&app).await;
    app.stop().await.expect("closed");
}

/// Why: the list of the alarms is in the application's one file, so one that was set before
/// a stop is there after the next start, and what came due in between goes off then. An
/// angzarr.yaml that lists the author's components says nothing of the scheduler's.
#[tokio::test]
async fn an_alarm_outlives_a_stop_in_the_applications_file() {
    let folder = TestDir::new("angzarr-build-alarms-app");
    let file = folder.join("angzarr.yaml");
    let listed = "component:
  - {name: offer, language: rust, kind: aggregate}
  - {name: policy-offer-deadline, language: rust, kind: policy}
";
    std::fs::write(&file, listed).expect("written");
    let time = Arc::new(ManualTime::default());
    let app = with_alarms(on_file(&file), &time).start().await;
    let app = app.expect("it starts");
    made(&app, &time).await;
    app.quiet().await;
    app.stop().await.expect("closed");
    time.pass(MINUTE);
    let app = with_alarms(on_file(&file), &time).start().await;
    let app = app.expect("it starts again");
    until_it_lapsed(&app).await;
    app.stop().await.expect("closed");
}
