//! Who calls the shop, wherever its coordinators run: customers who order, whoever
//! brings stock, and an operator.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use angzarr_component_serve_app::domain::shop::v1::{
    AggregateRoot as _, OrderClient, OrderPlaced, OrderRoot, ReceiveStock, StockClient,
};
use angzarr_component_serve_app::wire::shop::v0::OrderPlaced as OldOrderPlaced;
use angzarr_embedded::angzarr_ports::{EventRead as _, Slice};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::GetComponentReadinessRequest;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::readiness_admin_service_client::ReadinessAdminServiceClient;
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::markup::{Rooted as _, decode_message};
use angzarr_embedded::v1::{Cover, EventPage, ReadinessCondition, Uuid, event_page};
use angzarr_embedded::{Any, SendOptions, StoreError, StreamRef, pack, type_name};
use angzarr_embedded_host::{RemoteCoordinator, TokioTime};
use angzarr_store_remote::RemoteStore;
use prost::Message as _;
use tonic::transport::Channel;

use crate::program::{channel, until};

#[cfg(feature = "server")]
use angzarr_embedded::{
    angzarr_proto_transport_distributed::v1::GetRuntimeReadinessRequest, v1::RuntimeCondition,
};

#[cfg(feature = "cluster")]
use {
    angzarr_component_serve_app::domain::shop::v1::StockReserved,
    angzarr_embedded::Timestamp,
    angzarr_embedded::angzarr_proto_transport_distributed::v1::{
        ListDeadLettersRequest, dead_letter_queue_service_client::DeadLetterQueueServiceClient,
    },
};

/// How long one try of a call is waited for.
pub const ANSWERED: Duration = Duration::from_secs(5);

/// What the recipe tells the tests.
pub fn given(name: &str) -> String {
    let name = format!("ANGZARR_TEST_{name}");
    std::env::var(&name).unwrap_or_else(|_| {
        panic!("{name}: run by `just test-coordinator` or `just deploy::slice-test`")
    })
}

/// The callers of the shop's two aggregates.
#[derive(Clone)]
pub struct Callers {
    order: Channel,
    stock: Channel,
}

/// Order `n`'s root, and its command's id.
pub fn id(n: u32) -> Uuid {
    let mut bytes = [n.to_be_bytes()[3]; 16];
    bytes[..4].copy_from_slice(&n.to_be_bytes());
    Uuid::from_bytes(bytes)
}

/// `page`, an order's first as it is stored, as it would be from the time when the shop
/// took one of an item.
pub fn of_long_ago(page: &[u8]) -> Vec<u8> {
    let mut page = EventPage::decode(page).expect("a page");
    let placed = page_event(&page).expect("an event");
    let placed = decode_message::<OrderPlaced>(placed).expect("decoded");
    let old = OldOrderPlaced {
        item: placed.expect("an OrderPlaced").item.clone(),
    };
    page.body = Some(event_page::Body::Event(pack(&old)));
    page.encode_to_vec()
}

/// Order `n`'s stream.
pub fn order(n: u32) -> Cover {
    Cover {
        aggregate: "order".to_string(),
        root: Some(id(n)),
        edition: None,
    }
}

/// The stream of the stock of `item`.
pub fn stock(item: &str) -> Cover {
    let received = ReceiveStock {
        item: item.to_string(),
        quantity: 0,
    };
    Cover {
        aggregate: "stock".to_string(),
        root: Some(received.root().expect("an item's root")),
        edition: None,
    }
}

/// The names of `events`.
fn names(events: &[Any]) -> Vec<String> {
    let names = (events.iter()).map(|event| type_name(&event.type_url).to_string());
    names.collect()
}

/// The way to `aggregate`'s coordinator over `channel`.
pub fn sent_over(aggregate: &str, channel: &Channel) -> RemoteCoordinator<Channel> {
    let client = CommandHandlerCoordinatorServiceClient::new(channel.clone());
    RemoteCoordinator::new(aggregate, client, Arc::new(TokioTime::new()))
}

impl Callers {
    /// Of the coordinators of `order` and `stock`.
    pub fn at(order: SocketAddr, stock: SocketAddr) -> Callers {
        Callers {
            order: channel(order),
            stock: channel(stock),
        }
    }

    /// The stock receives `quantity` of `item`.
    pub async fn receives(&self, item: &str, quantity: u32) {
        let received = until("stock is received", async || {
            let stock = StockClient::new(sent_over("stock", &self.stock));
            let call = stock.receive_stock().item(item).quantity(quantity);
            call.send_with(SendOptions::new(id(u32::MAX)).within(ANSWERED))
                .await
                .ok()
        });
        received.await;
    }

    /// Order `n`, of `quantity` of `item`, sent under one id until it is accepted.
    pub async fn orders(&self, n: u32, item: &str, quantity: u32) {
        let accepted = until("an order is accepted", async || {
            let orders = OrderClient::new(sent_over("order", &self.order));
            let call = orders.place_order(OrderRoot::of(id(n)));
            let sent = call
                .item(item)
                .quantity(quantity)
                .send_with(SendOptions::new(id(n)).within(ANSWERED));
            sent.await.ok()
        });
        accepted.await;
    }

    /// One more of `item` ordered on order `n`, asked once under the id `command`.
    ///
    /// # Errors
    ///
    /// What its caller is told when it is not accepted.
    #[cfg(feature = "server")]
    pub async fn adds(&self, n: u32, item: &str, command: u32) -> Result<(), String> {
        let orders = OrderClient::new(sent_over("order", &self.order));
        let call = orders.place_order(OrderRoot::of(id(n)));
        let sent = call
            .item(item)
            .quantity(1)
            .send_with(SendOptions::new(id(command)).within(ANSWERED));
        let sent = sent.await.map_err(|error| format!("{error:?}"));
        sent.map(drop)
    }

    /// Order `n` read once.
    ///
    /// # Errors
    ///
    /// What its reader is told when it is not read.
    #[cfg(feature = "server")]
    pub async fn finds(&self, n: u32) -> Result<(), String> {
        let read = asked(&self.order, &order(n)).await;
        read.map(drop).map_err(|error| format!("{error:?}"))
    }

    /// The names of order `n`'s events; none while its coordinator is away.
    pub async fn events(&self, n: u32) -> Option<Vec<String>> {
        Some(names(&read(&self.order, &order(n)).await?))
    }

    /// Order `n` is to be paid by `pay_by`.
    #[cfg(feature = "cluster")]
    pub async fn is_to_pay_by(&self, n: u32, pay_by: Timestamp) {
        let accepted = until("an order awaits its payment", async || {
            let orders = OrderClient::new(sent_over("order", &self.order));
            let call = orders.await_payment(OrderRoot::of(id(n))).pay_by(pay_by);
            // Another id than that of the order's own command.
            let options = SendOptions::new(id(n + 1_000_000)).within(ANSWERED);
            call.send_with(options).await.ok()
        });
        accepted.await;
    }

    /// Order `n` recalls `item`, whose stock is to be deleted for it.
    pub async fn recalls(&self, n: u32, item: &str) {
        let accepted = until("a recall is accepted", async || {
            let orders = OrderClient::new(sent_over("order", &self.order));
            let call = orders.recall_item(OrderRoot::of(id(n))).item(item);
            // Another id than that of the order's own command.
            let options = SendOptions::new(id(n + 1_000_000)).within(ANSWERED);
            call.send_with(options).await.ok()
        });
        accepted.await;
    }

    /// The names of the events of `item`'s stock; none while its coordinator is away.
    pub async fn all_of(&self, item: &str) -> Option<Vec<String>> {
        Some(names(&read(&self.stock, &stock(item)).await?))
    }

    /// What of `item` was reserved, in the order of its stream; none while the stock's
    /// coordinator is away.
    #[cfg(feature = "cluster")]
    pub async fn reservations(&self, item: &str) -> Option<Vec<u32>> {
        let events = read(&self.stock, &stock(item)).await?;
        let reserved = events.iter().filter_map(|event| {
            let reserved = decode_message::<StockReserved>(event);
            reserved.expect("read").map(|reserved| reserved.quantity)
        });
        Some(reserved.collect())
    }
}

/// The events of the stream of `cover`, from its coordinator.
async fn read(from: &Channel, cover: &Cover) -> Option<Vec<Any>> {
    let pages = asked(from, cover).await.ok()?.pages;
    Some(pages.iter().filter_map(page_event).cloned().collect())
}

/// The whole stream of `cover`, asked for once.
async fn asked(from: &Channel, cover: &Cover) -> Result<Slice, StoreError> {
    let stream = StreamRef::try_from(cover).expect("a stream");
    RemoteStore::new(from.clone()).read(stream, 0, None).await
}

/// How many dead letters `component` has, whose coordinator's management port is `at`.
#[cfg(feature = "cluster")]
pub async fn dead_letters(at: SocketAddr, component: &str) -> usize {
    let request = ListDeadLettersRequest {
        handler: component.to_string(),
        ..Default::default()
    };
    let listed = until("the dead letters are listed", async || {
        let mut queue = DeadLetterQueueServiceClient::new(channel(at));
        queue.list_dead_letters(request.clone()).await.ok()
    });
    listed.await.into_inner().dead_letters.len()
}

/// Whether the runtime of the coordinator whose management port is `at` says `condition` of
/// itself; none while it does not answer.
#[cfg(feature = "server")]
pub async fn says(at: SocketAddr, condition: RuntimeCondition) -> Option<bool> {
    let mut admin = ReadinessAdminServiceClient::new(channel(at));
    let runtime = admin.get_runtime_readiness(GetRuntimeReadinessRequest {});
    let runtime = runtime.await.ok()?.into_inner();
    Some(runtime.conditions.contains(&i32::from(condition)))
}

/// Whether the coordinator whose management port is `at` has its broker's feed for
/// `component`.
pub async fn fed(at: SocketAddr, component: &str) -> Option<()> {
    let request = GetComponentReadinessRequest {
        component: component.to_string(),
    };
    let mut admin = ReadinessAdminServiceClient::new(channel(at));
    let stands = admin.get_component_readiness(request).await.ok()?;
    let away = i32::from(ReadinessCondition::Disconnected);
    (!stands.into_inner().conditions.contains(&away)).then_some(())
}
