//! A child that keeps the child protocol: this test binary, run again. The
//! probe launches it as `<test binary> --exact child::entry --nocapture` with
//! [`CHILD`] set; [`entry`] does nothing in any other run.
//!
//! It serves the aggregate `player` on `ANGZARR_SOCKET` (gRPC health,
//! `ComponentService` and `CommandHandlerService`), answers every command with
//! one event, and exits with code 0 when its stdin ends.

use angzarr_proto::{Any, v1 as pb};
use angzarr_proto_component::v1 as cpb;
use cpb::command_handler_service_server::{CommandHandlerService, CommandHandlerServiceServer};
use cpb::component_service_server::{ComponentService, ComponentServiceServer};
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Request, Response, Status, Streaming};

/// Set in a run that is the child's.
pub const CHILD: &str = "ANGZARR_CLI_TEST_CHILD";

/// The one command it takes, and the event it answers.
pub const SIT: &str = "/test.player.v1.Sit";
const SAT: &str = "/test.player.v1.Sat";

#[test]
fn entry() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    std::thread::spawn(|| {
        let _ = std::io::copy(&mut std::io::stdin(), &mut std::io::sink());
        std::process::exit(0);
    });
    let socket = std::env::var_os("ANGZARR_SOCKET").expect("the host names a socket");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let listener = UnixListener::bind(socket).unwrap();
        let (reporter, health) = tonic_health::server::health_reporter();
        for name in ["angzarr-readiness", "angzarr-liveness"] {
            let serving = tonic_health::ServingStatus::Serving;
            reporter.set_service_status(name, serving).await;
        }
        tonic::transport::Server::builder()
            .add_service(health)
            .add_service(ComponentServiceServer::new(Player))
            .add_service(CommandHandlerServiceServer::new(Player))
            .serve_with_incoming(UnixListenerStream::new(listener))
            .await
            .unwrap();
    });
}

struct Player;

#[tonic::async_trait]
impl ComponentService for Player {
    async fn describe(
        &self,
        _: Request<cpb::DescribeRequest>,
    ) -> Result<Response<pb::ComponentDescriptor>, Status> {
        let named = |url: &str| url.trim_start_matches('/').to_string();
        let aggregate = pb::AggregateDescriptor {
            aggregate: "player".to_string(),
            state: Some(pb::StateDescriptor {
                type_name: "test.player.v1.State".to_string(),
            }),
            commands: vec![pb::CommandDescriptor {
                type_name: named(SIT),
                ..Default::default()
            }],
            events: vec![pb::EventDescriptor {
                type_name: named(SAT),
                ..Default::default()
            }],
            ..Default::default()
        };
        Ok(Response::new(pb::ComponentDescriptor {
            name: "player".to_string(),
            program_version: "1".to_string(),
            kind: Some(pb::component_descriptor::Kind::Aggregate(aggregate)),
        }))
    }
}

fn accepted() -> cpb::Accepted {
    cpb::Accepted {
        events: vec![Any {
            type_url: SAT.to_string(),
            value: Default::default(),
        }],
        state: None,
    }
}

#[tonic::async_trait]
impl CommandHandlerService for Player {
    async fn handle(
        &self,
        _: Request<Streaming<cpb::HandleRequest>>,
    ) -> Result<Response<cpb::HandleResponse>, Status> {
        Ok(Response::new(cpb::HandleResponse {
            serialization: None,
            answer: Some(cpb::handle_response::Answer::Accepted(accepted())),
            program_version: "1".to_string(),
        }))
    }

    async fn record(
        &self,
        _: Request<Streaming<cpb::RecordRequest>>,
    ) -> Result<Response<cpb::RecordResponse>, Status> {
        Ok(Response::new(cpb::RecordResponse {
            serialization: None,
            accepted: Some(accepted()),
            program_version: "1".to_string(),
        }))
    }
}
