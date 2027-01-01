//! An aggregate in Rust and its policy in Python: a deadline goes from one to the other and
//! comes back with the alarm.

use std::path::Path;
use std::time::Duration;

use angzarr_app::{App, TokioTime, on_file};
use angzarr_build_alarms_app::adapters;
use angzarr_build_alarms_app::default_offer::DefaultOffer;
use angzarr_build_alarms_app::domain::*;
use angzarr_embedded::{Time as _, Timestamp};
use test_dir::TestDir;

use crate::project::project;

/// How long a wait lasts before it fails the test: never the way it passes.
const SAFETY_NET: Duration = Duration::from_secs(60);
/// How long an offer is open: on the real clock, since the child is asked by it.
const OPEN_FOR: Duration = Duration::from_millis(200);
const POLICY: (&str, &str, &str) = (
    "policy-offer-deadline",
    "default_offer_deadline.py",
    include_str!("../python/default_offer_deadline.py"),
);

/// An offer whose end the aggregate works out from the time that angzarr gives it, and which
/// takes the alarm for that very time alone.
#[derive(Clone, Debug, Default)]
struct WorkedOut(DefaultOffer);

impl Offer for WorkedOut {
    fn make_offer(
        &self,
        _: &MakeOffer,
        ctx: &Context,
    ) -> Result<MakeOfferEmits<Self>, Failed<Unrefusable>> {
        let open_until = ctx.recorded_at() + OPEN_FOR;
        Ok(OfferMade { open_until }.into())
    }

    fn accept_offer(
        &self,
        _: &AcceptOffer,
        _: &Context,
    ) -> Result<AcceptOfferEmits<Self>, Failed<OfferNotOpen>> {
        Err(OfferNotOpen {}.into())
    }

    fn record_alarm(&self, fact: &RecordAlarm, _: &Context) -> Result<OfferRecordAlarmEmits, Bug> {
        Ok(match self.0.open_until == Some(fact.at) {
            true => OfferLapsed {}.into(),
            false => OfferRecordAlarmEmits::none(),
        })
    }

    fn apply_offer_made(state: &mut Self, event: &OfferMade, page: &PageContext<'_>) {
        DefaultOffer::apply_offer_made(&mut state.0, event, page);
    }

    fn apply_offer_accepted(state: &mut Self, event: &OfferAccepted, page: &PageContext<'_>) {
        DefaultOffer::apply_offer_accepted(&mut state.0, event, page);
    }

    fn apply_offer_lapsed(state: &mut Self, event: &OfferLapsed, page: &PageContext<'_>) {
        DefaultOffer::apply_offer_lapsed(&mut state.0, event, page);
    }
}

/// `offer`, started with its policy in Python, whose project is in `folder`.
async fn started(folder: &Path, offer: impl Offer) -> App {
    project(folder, "offer/v1/offer.proto", POLICY);
    let (file, name) = (folder.join("angzarr.yaml"), POLICY.0);
    let listed = format!(
        "components:\n  offer: {{}}\n  {name}:\n    launch: [uv, run, --locked, angzarr-{name}]\n    \
         dir: {}\n",
        folder.join(name).display()
    );
    std::fs::write(&file, listed).unwrap();
    let app = on_file(&file).with(adapters::Offer(offer));
    let app = app.with_package(angzarr_scheduler::package).start().await;
    app.expect("it starts")
}

/// An offer that `app` is sent, open until `end` if it leaves that to the sender, lapses.
async fn lapses(app: &App, end: Timestamp) {
    let root = OfferRoot::natural("a bicycle").expect("a name");
    let make = OfferClient::new(app).make_offer(root.clone());
    let made = make.open_until(end).send([1; 16]).await;
    made.expect("taken");
    let lapsed = async {
        loop {
            let events = app.read_stream(&root).await.expect("it reads");
            let last = events.last().expect("it was made");
            if matches!(last.event(), OfferEvent::OfferLapsed(_)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let waited = tokio::time::timeout(SAFETY_NET / 3, lapsed).await;
    waited.expect("the alarm is taken for the offer's");
}

/// Why: Python's times end at the microsecond. An aggregate in Rust worked its deadline out
/// from a time that was finer, its policy in Python passed it on cut, and the alarm was taken
/// for an old one: the offer stayed open for good, and nobody was told.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs uv and the network: the angzarr package from GitHub, the rest from PyPI"]
async fn a_deadline_worked_out_in_rust_comes_back_from_python_as_it_was() {
    let folder = TestDir::new("angzarr-app-program-mixed");
    let app = started(&folder, WorkedOut::default()).await;
    lapses(&app, Timestamp::UNIX_EPOCH).await;
    app.stop().await.expect("closed");
}

/// Why: a deadline that the sender gives may be finer than a microsecond, and angzarr keeps
/// it as it is. The comparison that the scheduler's design advises for it bears the cut.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs uv and the network: the angzarr package from GitHub, the rest from PyPI"]
async fn a_finer_deadline_of_the_senders_own_is_known_by_its_microsecond() {
    let folder = TestDir::new("angzarr-app-program-mixed");
    let app = started(&folder, DefaultOffer::default()).await;
    let end = TokioTime::new().now() + OPEN_FOR;
    let whole = Timestamp::from_microsecond(end.as_microsecond()).expect("in range");
    lapses(&app, whole + Duration::from_nanos(789)).await;
    app.stop().await.expect("closed");
}
