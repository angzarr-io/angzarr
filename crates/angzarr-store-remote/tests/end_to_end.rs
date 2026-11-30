//! End to end: a REAL kernel over the writer's SQLite file, with the hub
//! registered as a remote projector (`Registry::remote_projector`), commits
//! commands; a client in another task, over loopback gRPC through the
//! bearer gate, folds the books the kernel's projector step pushed.

mod support;

use std::sync::{Arc, Mutex};

use angzarr_bus::{stop, Body, Credit, Delivery, Opening, Scope, Settle, Sink, Transport};
use angzarr_embedded::angzarr_proto::v1::{
    command_page, component_descriptor, AggregateDescriptor, Command, CommandBook, CommandPage,
    ComponentDescriptor, Cover, StateDescriptor, Uuid,
};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::hpb::{HandleRequest, HandleResponse};
use angzarr_embedded::angzarr_router::router::CommandHandler;
use angzarr_embedded::{Any, Kernel, Registry, Sampled, Timestamp};
use angzarr_ports::memory::MemoryStore;
use angzarr_store_remote::RemoteProjectorTransport;
use support::{serve, PATIENCE};

/// A till that answers every `Ring` with one `Rung` event.
struct Till;

impl CommandHandler for Till {
    fn name(&self) -> &str {
        "Till"
    }

    fn command_types(&self) -> Vec<String> {
        vec!["toy.till.v1.Ring".to_string()]
    }

    async fn dispatch(&self, _: &HandleRequest) -> Result<HandleResponse, CodedError> {
        Ok(HandleResponse {
            events: vec![any("/toy.till.v1.Rung")],
            state: None,
            rules_version: "till-1".to_string(),
        })
    }
}

fn any(type_url: &str) -> Any {
    Any {
        type_url: type_url.to_string(),
        value: Vec::new(),
    }
}

fn uuid(tag: u8, n: u128) -> Uuid {
    let mut bytes = n.to_be_bytes();
    bytes[0] = tag;
    Uuid::from_bytes(bytes)
}

fn till() -> Cover {
    Cover {
        domain: "till".to_string(),
        root: Some(uuid(0x0a, 1)),
        edition: None,
    }
}

fn ring(n: u128) -> CommandBook {
    CommandBook {
        cover: Some(till()),
        page: Some(CommandPage {
            body: Some(command_page::Body::Command(Command {
                payload: Some(any("/toy.till.v1.Ring")),
                handling: None,
            })),
            command_id: Some(uuid(0xc1, n)),
            ..CommandPage::default()
        }),
    }
}

fn registry(hub: Arc<angzarr_coordinator_grpc::TailHub>) -> Registry {
    let descriptor = ComponentDescriptor {
        name: "Till".to_string(),
        rules_version: "till-1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            domain: "till".to_string(),
            state: Some(StateDescriptor {
                type_name: "toy.till.v1.State".to_string(),
            }),
        })),
    };
    let mut registry = Registry::new();
    registry
        .command_handler("till", Till, descriptor)
        .unwrap()
        .remote_projector(&["till"], hub)
        .unwrap();
    registry
}

/// What the client folded: the sequences of the events pushed to it.
#[derive(Clone, Default)]
struct Folded {
    events: Arc<Mutex<Vec<(String, u64)>>>,
}

impl Sink for Folded {
    async fn deliver(&self, delivery: Delivery) -> Settle {
        if matches!(delivery.body, Body::Event(_)) {
            self.events
                .lock()
                .unwrap()
                .push((delivery.stream.domain.clone(), delivery.sequence));
        }
        Settle::Handled
    }
}

/// Why: the whole path. A client joined to the writer folds, in another
/// task, the events a real kernel commits, as the kernel's projector step
/// hands them to the remote projector: every event once, in order.
#[tokio::test]
async fn a_client_folds_what_a_real_kernel_commits() {
    let served = serve("tail-end-to-end").await;
    let registry = registry(Arc::clone(&served.hub));
    let kernel = Kernel::new(&registry);
    let remote = served.remote().await;
    let folded = Folded::default();
    let (stopper, stopped) = stop();

    let client = {
        let folded = folded.clone();
        tokio::spawn(async move {
            let positions = std::sync::Arc::new(MemoryStore::default());
            let transport = RemoteProjectorTransport::new(&remote, positions);
            let scope = Scope::domain("till");
            let opening = Opening {
                name: "till-fold",
                scope: &scope,
                credit: Credit::new(std::num::NonZeroUsize::new(2).unwrap()),
                resume: false,
            };
            transport.run(opening, &folded, stopped).await
        })
    };
    // The client has joined once the hub holds it.
    tokio::time::timeout(PATIENCE, async {
        while served.hub.subscribers() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the client joins");

    for n in 1..=3 {
        let sampled = Sampled {
            now: Timestamp {
                seconds: 10 + n as i64,
                nanos: 0,
            },
            command_id: uuid(0x07, n),
        };
        kernel
            .handle_any(&served.writer.store, ring(n), &sampled)
            .await
            .expect("the till rings");
    }

    tokio::time::timeout(PATIENCE, async {
        while folded.events.lock().unwrap().len() < 3 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the client folds them");
    stopper.fire();
    tokio::time::timeout(PATIENCE, client)
        .await
        .expect("the client drains and ends once stopped")
        .expect("no panic")
        .expect("no error");
    assert_eq!(
        *folded.events.lock().unwrap(),
        [
            ("till".to_string(), 0),
            ("till".to_string(), 1),
            ("till".to_string(), 2)
        ],
        "every event the kernel committed, once, in order"
    );
}
