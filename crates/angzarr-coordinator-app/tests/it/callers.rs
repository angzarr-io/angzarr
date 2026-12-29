//! Who calls the shop, wherever its coordinators run: customers who order, whoever
//! brings stock, and an operator.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use angzarr_component_serve_app::domain::{
    AggregateRoot as _, OrderClient, OrderRoot, ReceiveStock, StockClient,
};
use angzarr_embedded::angzarr_ports::EventRead as _;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::GetComponentReadinessRequest;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::readiness_admin_service_client::ReadinessAdminServiceClient;
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::markup::Rooted as _;
use angzarr_embedded::v1::{Cover, ReadinessCondition, Uuid};
use angzarr_embedded::{Any, StreamRef, type_name};
use angzarr_embedded_host::{RemoteCoordinator, TokioTime};
use angzarr_store_remote::RemoteStore;
use tonic::transport::Channel;

use crate::program::{channel, until};

#[cfg(feature = "cluster")]
use {
    angzarr_component_serve_app::domain::StockReserved,
    angzarr_embedded::angzarr_proto_transport_distributed::v1::{
        ListDeadLettersRequest, dead_letter_queue_service_client::DeadLetterQueueServiceClient,
    },
    angzarr_embedded::markup::decode_message,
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
            call.send(id(u32::MAX), ANSWERED).await.ok()
        });
        received.await;
    }

    /// Order `n`, of `quantity` of `item`, sent under one id until it is accepted.
    pub async fn orders(&self, n: u32, item: &str, quantity: u32) {
        let accepted = until("an order is accepted", async || {
            let orders = OrderClient::new(sent_over("order", &self.order));
            let call = orders.place_order(OrderRoot::of(id(n)));
            let sent = call.item(item).quantity(quantity).send(id(n), ANSWERED);
            sent.await.ok()
        });
        accepted.await;
    }

    /// The names of order `n`'s events; none while its coordinator is away.
    pub async fn events(&self, n: u32) -> Option<Vec<String>> {
        Some(names(&read(&self.order, &order(n)).await?))
    }

    /// Order `n` recalls `item`, whose stock is to be deleted for it.
    pub async fn recalls(&self, n: u32, item: &str) {
        let accepted = until("a recall is accepted", async || {
            let orders = OrderClient::new(sent_over("order", &self.order));
            let call = orders.recall_item(OrderRoot::of(id(n))).item(item);
            // Another id than that of the order's own command.
            call.send(id(n + 1_000_000), ANSWERED).await.ok()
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
    let stream = StreamRef::try_from(cover).expect("a stream");
    let read = RemoteStore::new(from.clone()).read(stream, 0, None).await;
    let pages = read.ok()?.pages;
    Some(pages.iter().filter_map(page_event).cloned().collect())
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
