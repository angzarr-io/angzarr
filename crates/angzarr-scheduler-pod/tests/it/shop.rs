//! An application that has its alarms elsewhere: an order with the policy that sets the
//! alarm of its deadline, and a payment, which counts each alarm that it is told of.

use std::net::SocketAddr;
use std::sync::Arc;

use angzarr_coordinator::{Exposure, Reach, Trusted};
use angzarr_coordinator_grpc::{Listener, Running, Server};
use angzarr_embedded::angzarr_ports::EventRead as _;
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::markup::pack_message;
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{CommandBook, Cover, Uuid};
use angzarr_embedded::{CommandBookExt as _, Registry, StreamRef, Timestamp, type_name};
use angzarr_embedded_host::{App, Elsewhere, TokioSpawn, TokioTime};
use angzarr_embedded_serve::{ServedApp, edge, reads, serve};
use angzarr_scheduler_app::default_payment_deadline::DefaultPaymentDeadline;
use angzarr_scheduler_shop_app::default_order::DefaultOrder;
use angzarr_scheduler_shop_app::default_payment::DefaultPayment;
use angzarr_scheduler_shop_app::default_returns::DefaultReturns;
use angzarr_scheduler_shop_app::domain::PlaceOrder;
use angzarr_store_remote::RemoteStore;
use tonic::transport::Endpoint;

use crate::door::Door;
use crate::program::{channel, until};

pub struct Shop {
    app: Arc<App<Arc<MemoryStore>>>,
    _served: Running,
    /// Before its port, where the scheduler finds it.
    pub door: Door,
}

/// The one stream of `aggregate` here.
pub fn stream(aggregate: &str) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(Uuid::from_bytes([1; 16])),
        edition: None,
    }
}

/// The payment `n`, one of many.
pub fn payment(n: u16) -> Cover {
    let mut id = [2; 16];
    id[..2].copy_from_slice(&n.to_be_bytes());
    Cover {
        root: Some(Uuid::from_bytes(id)),
        ..stream("payment")
    }
}

/// `events`, by name.
fn names<'a>(events: impl Iterator<Item = &'a angzarr_embedded::Any>) -> Vec<String> {
    let full = events.map(|event| type_name(&event.type_url).to_string());
    full.filter_map(|name| Some(name.rsplit('.').next()?.to_string()))
        .collect()
}

/// The events of `cover`, by name, as the coordinator at `at` has them; none while it does
/// not answer.
pub async fn events_at(at: SocketAddr, cover: &Cover) -> Option<Vec<String>> {
    let stream = StreamRef::try_from(cover).expect("a stream");
    let read = RemoteStore::new(channel(at)).read(stream, 0, None).await;
    Some(names(read.ok()?.pages.iter().filter_map(page_event)))
}

impl Shop {
    /// Whose scheduler answers at `scheduler`; its door is open.
    pub async fn with_alarms_at(scheduler: SocketAddr) -> Shop {
        let time = TokioTime::new();
        let mut registry = Registry::new();
        let aggregates = angzarr_scheduler_shop_app::Components {
            order: DefaultOrder::default(),
            payment: DefaultPayment,
            returns: DefaultReturns,
        };
        registry.with(aggregates).expect("registered");
        let policy = angzarr_scheduler_app::Components {
            payment_deadline: DefaultPaymentDeadline,
        };
        registry.with(policy).expect("registered");
        let there = move |_: &str| Endpoint::from_shared(format!("http://{scheduler}")).ok();
        let elsewhere = Elsewhere::at(there, Arc::new(time.clone()));
        registry.others(elsewhere.others()).expect("registered");
        let spawn = Arc::new(TokioSpawn::current());
        let store = Arc::new(MemoryStore::default());
        let app = App::builder(Arc::clone(&store), registry, time.clone())
            .spawn_on(spawn.clone())
            .exposed(Exposure::new([
                ("order", Reach::Ip),
                ("payment", Reach::Ip),
            ]));
        let app = Arc::new(app.start().await.expect("the shop starts"));
        let edge = edge(
            ServedApp::new(Arc::clone(&app)),
            reads(store, app.exposure().clone(), &app),
            Trusted,
            spawn.clone(),
            Arc::new(time.clone()),
        );
        let at = crate::ports::free();
        let server = Server::builder(spawn, Arc::new(time)).listen(Listener::tcp(at));
        let served = serve(server, edge).bind().await.expect("bound");
        Shop {
            app,
            _served: served,
            door: Door::to(at).await,
        }
    }

    /// The order placed, to be paid by `pay_by`.
    pub async fn is_to_pay_by(&self, pay_by: Timestamp) {
        let place = CommandBook::command(stream("order"), pack_message(PlaceOrder { pay_by }))
            .with_id(Uuid::from_bytes([1; 16]));
        self.app.handle(place).await.expect("placed");
    }

    /// The events of the stream of `aggregate`, by name.
    pub async fn events(&self, aggregate: &str) -> Vec<String> {
        self.events_of(&stream(aggregate)).await
    }

    async fn events_of(&self, stream: &Cover) -> Vec<String> {
        let pages = self.app.events(stream).await.expect("read");
        names(pages.iter().filter_map(page_event))
    }

    /// How often each of the first `many` of the [`payment`]s was told.
    pub async fn told_each(&self, many: u16) -> Vec<usize> {
        let mut told = Vec::new();
        for n in 0..many {
            told.push(self.events_of(&payment(n)).await.len());
        }
        told
    }

    /// Waits until the payment was told `many` times, and of nothing more.
    pub async fn is_told(&self, many: usize) {
        let what = format!("the payment is told {many} times");
        until(&what, async || {
            let told = self.events("payment").await.len();
            assert!(told <= many, "told {told} times");
            (told == many).then_some(())
        })
        .await;
    }
}
