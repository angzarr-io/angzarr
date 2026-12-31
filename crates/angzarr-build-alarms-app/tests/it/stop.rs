//! A stop that a signal began, while a client waits for its answer.

use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_app::{TokioTime, in_memory};
use angzarr_build_alarms_app::adapters;
use angzarr_build_alarms_app::default_offer_deadline::DefaultOfferDeadline;
use angzarr_build_alarms_app::domain::*;
use angzarr_embedded::markup::Client;
use angzarr_embedded::testing::ManualTime;
use angzarr_embedded::{Register as _, Registry};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_grpc::Client as OverGrpc;

use crate::alarm::offer;
use crate::ports::channel;

/// An offer that is being made until the test says so.
#[derive(Clone, Debug, Default)]
struct Slow(Option<Arc<Gate>>);

#[derive(Debug)]
struct Gate {
    /// Told once an offer is being made.
    entered: SyncSender<()>,
    open: Mutex<Receiver<()>>,
}

impl Offer for Slow {
    fn make_offer(
        &self,
        cmd: &MakeOffer,
        _ctx: &Context,
    ) -> Result<MakeOfferEmits<Self>, Failed<Unrefusable>> {
        if let Some(gate) = &self.0 {
            gate.entered.send(()).expect("the test waits");
            let open = gate.open.lock().unwrap_or_else(PoisonError::into_inner);
            open.recv().expect("the test opens it");
        }
        let open_until = cmd.open_until;
        Ok(OfferMade { open_until }.into())
    }

    fn accept_offer(
        &self,
        _: &AcceptOffer,
        _: &Context,
    ) -> Result<AcceptOfferEmits<Self>, Failed<OfferNotOpen>> {
        Err(OfferNotOpen {}.into())
    }

    fn record_alarm(&self, _: &RecordAlarm, _: &Context) -> Result<OfferRecordAlarmEmits, Bug> {
        Ok(OfferRecordAlarmEmits::none())
    }

    fn apply_offer_made(_: &mut Self, _: &OfferMade, _: &PageContext<'_>) {}
    fn apply_offer_accepted(_: &mut Self, _: &OfferAccepted, _: &PageContext<'_>) {}
    fn apply_offer_lapsed(_: &mut Self, _: &OfferLapsed, _: &PageContext<'_>) {}
}

fn answers(at: SocketAddr) -> bool {
    TcpStream::connect(at).is_ok()
}

/// Why: a client whose command was taken is told what became of it, or he sends it again
/// to a program that has it already. So the port takes nobody new, and the program waits
/// for the one who is there.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_under_way_has_its_answer_before_the_program_ends() {
    let (entered, under_way) = sync_channel(1);
    let (open, opened) = sync_channel(1);
    let gate = Gate {
        entered,
        open: Mutex::new(opened),
    };
    let app = in_memory()
        .env([("ANGZARR_LISTEN", "127.0.0.1:0")])
        .time(Arc::new(ManualTime::default()))
        .with(|registry: &mut Registry| {
            let slow = Slow(Some(Arc::new(gate)));
            adapters::Offer(slow).register(registry)?;
            adapters::OfferDeadline(DefaultOfferDeadline).register(registry)
        })
        .with_package(angzarr_scheduler::package)
        .start()
        .await
        .expect("it starts");
    let terminated = angzarr_app::terminated().expect("it hears them");
    let at = app.listens_on().expect("a port is open");
    let service = CommandHandlerCoordinatorServiceClient::new(channel(app.listens_on()).await);
    let outside = OverGrpc::new("offer", service, Arc::new(TokioTime::new()));
    let make = OfferClient::new(Client::from(outside)).make_offer(offer());
    let made = make.open_until(angzarr_embedded::Timestamp::default());
    let made = tokio::spawn(async move { made.send([1; 16]).await.is_ok() });
    let waited = tokio::task::spawn_blocking(move || under_way.recv());
    waited
        .await
        .expect("waited")
        .expect("the call is under way");
    // SAFETY: a signal to this process, which hears it by now.
    assert_eq!(unsafe { libc::raise(libc::SIGTERM) }, 0, "sent");
    terminated.await;
    let stopping = tokio::spawn(async move { app.stop().await.is_ok() });
    while answers(at) {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(!made.is_finished() && !stopping.is_finished(), "it waits");
    open.send(()).expect("the call goes on");
    assert!(made.await.expect("sent"), "the client has his answer");
    assert!(stopping.await.expect("stopped"), "closed in order");
}
