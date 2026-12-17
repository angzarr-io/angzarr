//! EndEdition served (C-1085): the application's EndEdition as
//! angzarr-embedded-serve serves it (its `ServedApp` behind
//! angzarr-coordinator-grpc's `EditionAdminService`), called in process.
//! The gate gives the caller the allowlist the scenario says.

use std::sync::Arc;

use angzarr_coordinator::{
    Allowlist, Arrival, Credential, Gate, NoReads, Principal, Unauthenticated,
};
use angzarr_coordinator_grpc::error_info;
use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::Cover;
use angzarr_embedded::{Registry, Sampled};
use angzarr_embedded_host::{App, TokioSpawn, TokioTime};
use angzarr_embedded_serve::{edge, ServedApp};
use angzarr_proto_transport_distributed::v1::edition_admin_service_server::EditionAdminService;
use angzarr_proto_transport_distributed::v1::EndEditionRequest;
use tonic::{Request, Status};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::world::Coordinator as World;

/// A gate giving every caller one allowlist.
#[derive(Clone)]
pub(crate) struct Allowed(pub(crate) Allowlist);

impl Gate for Allowed {
    type Identity = ();

    fn identify<'a>(
        &'a self,
        _arrival: Arrival,
        _credential: Option<&'a Credential>,
    ) -> BoxFuture<'a, Result<Principal<()>, Unauthenticated>> {
        let allowlist = self.0.clone();
        Box::pin(async move { Ok(Principal::new((), allowlist)) })
    }

    fn owns(&self, _identity: &(), _cover: &Cover) -> bool {
        true
    }
}

/// The application over the world's store and registry, as
/// angzarr-embedded-serve serves it (each call sampled at `sampled`)
/// behind the edge, its caller given `allowlist`; EndEdition of `name`
/// through it, as its caller is answered.
fn end_through(
    store: &MemoryStore,
    registry: Registry,
    sampled: Sampled,
    allowlist: Allowlist,
    name: &str,
) -> Result<(), Status> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        let app = App::builder(Arc::new(store.clone()), registry)
            .spawn_on(Arc::new(TokioSpawn::current()))
            .start()
            .await
            .expect("the app starts");
        let served = ServedApp::new(Arc::new(app), move || sampled.clone());
        let edge = edge(
            served,
            NoReads,
            Allowed(allowlist),
            Arc::new(TokioSpawn::current()),
            Arc::new(TokioTime::new()),
        );
        let request = Request::new(EndEditionRequest {
            name: name.to_string(),
        });
        edge.end_edition(request)
            .await
            .map(tonic::Response::into_inner)
    })
}

/// A caller of EndEdition: its allowlist, and what it was answered.
#[derive(Debug)]
pub(crate) struct AdminCall {
    allowlist: Allowlist,
    answered: Option<Result<(), Status>>,
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<World>] = &[
    given(r"^the caller is not allowed to end editions$", |w, _| {
        not_allowed_to_end(w);
        done()
    }),
    when(r#"^the caller's EndEdition ends "([\w-]+)"$"#, |w, c| {
        callers_end_edition(w, c.arg(0));
        done()
    }),
    then(r"^the request is refused PERMISSION_DENIED$", |w, _| {
        refused_permission_denied(w);
        done()
    }),
];

fn not_allowed_to_end(w: &mut World) {
    w.admin = Some(AdminCall {
        allowlist: Allowlist::none(),
        answered: None,
    });
}

fn callers_end_edition(w: &mut World, edition: String) {
    w.begin();
    let sampled = w.next_sample();
    let registry = w.registry();
    let call = w.admin.as_mut().expect("a caller");
    let allowlist = call.allowlist.clone();
    call.answered = Some(end_through(
        &w.store, registry, sampled, allowlist, &edition,
    ));
}

/// Refused, with the edge's key for a call the caller is not allowed, and
/// no stream of any edition ended.
fn refused_permission_denied(w: &mut World) {
    let call = w.admin.as_ref().expect("a caller");
    let status = match call.answered.as_ref().expect("answered") {
        Err(status) => status,
        Ok(()) => panic!("the edition was ended"),
    };
    assert_eq!(status.code(), tonic::Code::PermissionDenied, "{status:?}");
    assert_eq!(
        error_info(status).map(|info| info.reason).as_deref(),
        Some("angzarr-coordinator-permission-denied")
    );
}
