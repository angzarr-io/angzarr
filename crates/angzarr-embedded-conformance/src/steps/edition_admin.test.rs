//! EndEdition served (C-1085): the kernel's `Kernel::end_edition` behind
//! angzarr-coordinator-grpc's `EditionAdminService`, the edge an
//! application serves its administration through, called in process. The
//! command half is [`KernelEditions`], an adapter over the kernel's
//! EndEdition on its store; it serves no aggregate's inputs. The gate
//! gives the caller the allowlist the scenario says.

use std::sync::Arc;

use cucumber::{given, then, when};

use angzarr_coordinator::angzarr_coordinator_base::{Answer, Answered as Recorded, Code, Coded};
use angzarr_coordinator::{
    AdminOp, Allowlist, Arrival, Commands, Coordinator, Credential, Gate, NoCommands, NoReads,
    Principal, Reach, Served, Unauthenticated,
};
use angzarr_coordinator_grpc::{error_info, Edge};
use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::testing::{MemoryStore, Samples};
use angzarr_embedded::v1::{CommandBook, Cover, ReferenceBook};
use angzarr_embedded::{Kernel, KernelError, Registry, Sampled};
use angzarr_proto_transport_distributed::v1::edition_admin_service_server::EditionAdminService;
use angzarr_proto_transport_distributed::v1::EndEditionRequest;
use tonic::{Request, Status};

use crate::tests::answer::Answered;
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

/// The kernel's EndEdition as the edge's command half: `Kernel::end_edition`
/// on the kernel's store, under the registry and the sample it is given.
/// It serves no aggregate's inputs: a command or a fact is refused as one
/// not served, as [`NoCommands`] refuses it.
pub(crate) struct KernelEditions {
    registry: Registry,
    store: MemoryStore,
    sampled: Sampled,
}

impl Served for KernelEditions {
    fn reach(&self, _aggregate: &str) -> Reach {
        Reach::None
    }
}

/// A kernel failure as the edge answers it: a store's as the coordinators
/// answer every store error (an unknown edition NOT_FOUND, as a query
/// naming one is), any other with its key, args and status.
fn coded(error: &KernelError) -> Coded {
    if let KernelError::Store(store) = error {
        return Coded::from(store);
    }
    match Answered::of_kernel(error) {
        Answered::Failed {
            status,
            reason,
            args,
        } => Coded::new(
            Code::from_number(status as i32).expect("a status code"),
            reason,
            args,
        ),
        other => unreachable!("a failure answers failed: {other:?}"),
    }
}

impl Commands for KernelEditions {
    type Failure = Coded;

    fn unknown_aggregate(&self, aggregate: &str) -> Coded {
        NoCommands.unknown_aggregate(aggregate)
    }

    fn handle<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<Answer, Coded>> {
        NoCommands.handle(book)
    }

    fn record<'a>(&'a self, book: ReferenceBook) -> BoxFuture<'a, Result<Recorded, Coded>> {
        NoCommands.record(book)
    }

    fn end_edition<'a>(&'a self, name: String) -> BoxFuture<'a, Result<(), Coded>> {
        Box::pin(async move {
            let kernel = Kernel::new(&self.registry);
            let ended = kernel.end_edition(&self.store, &name, &self.sampled).await;
            ended.map(|_| ()).map_err(|error| coded(&error))
        })
    }
}

/// The edge over the kernel's EndEdition on `store`, its caller given
/// `allowlist`.
fn edge(
    registry: Registry,
    store: MemoryStore,
    sampled: Sampled,
    allowlist: Allowlist,
) -> Edge<KernelEditions, NoReads, Allowed> {
    let editions = KernelEditions {
        registry,
        store,
        sampled,
    };
    Edge::new(Arc::new(Coordinator::new(
        editions,
        NoReads,
        Allowed(allowlist),
    )))
}

/// EndEdition of `name` through `edge`, as its caller is answered.
fn end_through(edge: &Edge<KernelEditions, NoReads, Allowed>, name: &str) -> Result<(), Status> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let request = Request::new(EndEditionRequest {
        name: name.to_string(),
    });
    runtime
        .block_on(edge.end_edition(request))
        .map(tonic::Response::into_inner)
}

/// A caller of EndEdition: its allowlist, and what it was answered.
#[derive(Debug)]
pub(crate) struct AdminCall {
    allowlist: Allowlist,
    answered: Option<Result<(), Status>>,
}

#[given("the caller is not allowed to end editions")]
fn not_allowed_to_end(w: &mut World) {
    w.admin = Some(AdminCall {
        allowlist: Allowlist::none(),
        answered: None,
    });
}

#[when(regex = r#"^the caller's EndEdition ends "([\w-]+)"$"#)]
fn callers_end_edition(w: &mut World, edition: String) {
    w.begin();
    let registry = w.registry();
    let sampled = w.next_sample();
    let call = w.admin.as_mut().expect("a caller");
    let edge = edge(registry, w.store.clone(), sampled, call.allowlist.clone());
    call.answered = Some(end_through(&edge, &edition));
}

/// Refused, with the edge's key for a call the caller is not allowed, and
/// no stream of any edition ended.
#[then("the request is refused PERMISSION_DENIED")]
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

/// Why: the adapter is the edge's EndEdition for an embedded application:
/// a caller allowed it ends every forked stream of the edition through the
/// kernel, an unknown edition is answered NOT_FOUND as the kernel answers
/// it, and a caller not allowed is refused PERMISSION_DENIED with nothing
/// ended. Without it no caller reaches the kernel's EndEdition at all.
#[test]
fn the_kernels_end_edition_is_served_through_the_edge() {
    use angzarr_embedded::angzarr_ports::{EventRead, EventStore as _, StreamRef, Write};
    use angzarr_embedded::testing::Ready as _;
    use angzarr_embedded::v1::{event_page, meta_event, EditionCreated, MetaEvent};

    let store = MemoryStore::new();
    let root = angzarr_embedded::angzarr_ports::Uuid::from_bytes([7; 16]);
    let forked = StreamRef {
        aggregate: "player",
        root,
        edition: Some("what-if"),
    };
    let fork = angzarr_embedded::v1::EventPage {
        sequence: Some(angzarr_embedded::v1::Sequence::at(0)),
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(EditionCreated { parent: None })),
        })),
        meta: None,
    };
    store
        .write(Write::append("player", forked, 0, &[fork]))
        .ready()
        .expect("forked");
    let mut samples = Samples::starting_at(1_700_000_000);
    let served =
        |allowlist: Allowlist, sampled| edge(Registry::new(), store.clone(), sampled, allowlist);
    let ended = || {
        let read = EventRead::read(&store, forked, 0, None)
            .ready()
            .expect("read");
        read.pages
            .iter()
            .filter(|p| angzarr_embedded::angzarr_ports::is_ended(p))
            .count()
    };

    let denied = end_through(&served(Allowlist::none(), samples.next_sample()), "what-if");
    assert_eq!(
        denied.map_err(|s| s.code()),
        Err(tonic::Code::PermissionDenied)
    );
    assert_eq!(ended(), 0, "nothing ended for a caller not allowed");

    let admin = || Allowlist::none().admin(AdminOp::EndEdition);
    let unknown = end_through(&served(admin(), samples.next_sample()), "never");
    assert_eq!(unknown.map_err(|s| s.code()), Err(tonic::Code::NotFound));
    assert_eq!(
        end_through(&served(admin(), samples.next_sample()), "what-if").map_err(|s| s.code()),
        Ok(())
    );
    assert_eq!(ended(), 1, "the edition's one stream ended");
}
