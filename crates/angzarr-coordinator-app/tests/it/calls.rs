//! Every call that the specification has a coordinator offer, and whatever a handler may
//! send, each with one row: it works in the finished program, or is refused there, and
//! why (ruling 756). [`asked`] asks them all of the program over its ports.

use std::collections::BTreeSet;

use angzarr_embedded::angzarr_proto_transport_distributed::FILE_DESCRIPTOR_SET;
use prost::Message as _;
use prost_types::FileDescriptorSet;

#[cfg(feature = "server")]
mod asked;

/// How a call stands in the finished program.
#[derive(Clone, Copy, Debug)]
pub enum Stands {
    /// What it is for happens.
    Works,
    /// It is refused `with` this error, or this line of the log, for this reason.
    Refused {
        with: &'static str,
        because: &'static str,
    },
}
use Stands::{Refused, Works};

const NO_HANDLER_HERE: Stands = Refused {
    with: "ANGZARR_REASON_SYNC_HANDLER_NOT_SUBSCRIBED",
    because: "the handlers run in other pods, and nobody waits for another pod yet",
};
const NOT_BUILT: Stands = Refused {
    with: "angzarr-coordinator-unimplemented",
    because: "it is not built in the core either",
};
const ANOTHERS: Stands = Refused {
    with: "Unimplemented",
    because: "the admin application serves it, and not a coordinator",
};

const NO_INGESTER_YET: Stands = Refused {
    with: "Unimplemented",
    because: "no coordinator takes in what a feed brings yet; once one does, on its pod's own \
              socket and never on a port",
};

/// A delete, by the build of the program: refused `with` this in the ordinary one.
const fn deleted(with: &'static str) -> Stands {
    match cfg!(feature = "delete") {
        true => Works,
        false => Refused {
            with,
            because: "only the build that deletes removes anything (ruling 755)",
        },
    }
}

/// The calls, each by its service and its name.
pub const CALLS: [(&str, Stands); 25] = [
    ("CommandHandlerCoordinatorService.Handle", Works),
    (
        "CommandHandlerCoordinatorService.HandleSync",
        NO_HANDLER_HERE,
    ),
    ("CommandHandlerCoordinatorService.Record", Works),
    (
        "CommandHandlerCoordinatorService.RecordSync",
        NO_HANDLER_HERE,
    ),
    ("EventQueryService.GetEventBook", NOT_BUILT),
    ("EventQueryService.GetEvents", Works),
    ("EventQueryService.ListStreams", Works),
    ("EventStreamService.Subscribe", Works),
    ("StreamAdminService.EndStream", Works),
    (
        "StreamAdminService.DeleteStream",
        deleted("ANGZARR_REASON_DELETE_NOT_ENABLED"),
    ),
    ("SuspensionAdminService.SuspendStream", NOT_BUILT),
    ("SuspensionAdminService.SuspendAggregate", NOT_BUILT),
    ("SuspensionAdminService.ResumeSuspension", Works),
    ("DeadLetterQueueService.ListDeadLetters", Works),
    ("DeadLetterQueueService.ReplayDeadLetters", Works),
    ("DeadLetterQueueService.DiscardDeadLetter", Works),
    ("ReadinessAdminService.ListComponentReadiness", NOT_BUILT),
    ("ReadinessAdminService.GetComponentReadiness", Works),
    ("ReadinessAdminService.GetRuntimeReadiness", Works),
    ("ReadinessAdminService.CatchUp", Works),
    ("IngestService.Position", NO_INGESTER_YET),
    ("IngestService.Ingest", NO_INGESTER_YET),
    ("AdminRegistryService.RegisterAdmin", ANOTHERS),
    ("AdminRegistryService.DeregisterAdmin", ANOTHERS),
    ("AdminRegistryService.ListAdminRegistrations", ANOTHERS),
];

/// What a handler may send, to an aggregate of another pod.
pub const SENT: [(&str, Stands); 3] = [
    ("a handler's command", Works),
    ("a handler's fact", Works),
    (
        "a handler's delete",
        deleted("ANGZARR_REASON_HANDLER_DELETES_NOT_ENABLED"),
    ),
];

/// The calls of every service of the specification.
fn specified() -> BTreeSet<String> {
    let set = FileDescriptorSet::decode(FILE_DESCRIPTOR_SET).expect("the specification's");
    let files = set.file.into_iter();
    let files = files.filter(|file| file.package() == "io.angzarr.transport.distributed.v1");
    let services = files.flat_map(|file| file.service);
    let calls = services.flat_map(|service| {
        let named = service.name().to_string();
        let calls = service.method.into_iter();
        calls.map(move |call| format!("{named}.{}", call.name()))
    });
    calls.collect()
}

/// Why: deleting worked in one program and was missing in the sidecar, whose README claimed
/// it, and nothing asked. A call that the specification gains is to be answered for here
/// too, before anyone relies on it; and a row must not outlive its call.
#[test]
fn every_call_of_the_specification_has_one_row_and_every_row_a_call() {
    let rows: BTreeSet<String> = CALLS.iter().map(|(call, _)| call.to_string()).collect();
    assert_eq!(rows.len(), CALLS.len(), "a call has two rows");
    assert_eq!(rows, specified(), "the rows, and the specification's calls");
    for (call, stands) in CALLS.iter().chain(&SENT) {
        if let Refused { with, because } = stands {
            assert!(!with.is_empty() && !because.is_empty(), "{call}");
        }
    }
}
