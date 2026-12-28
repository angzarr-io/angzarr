//! An aggregate whose streams another process has
//! ([`Registry::remote`](crate::Registry::remote)): what its process is called
//! through, and for how long an answer is waited for.

use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{DynEventRead, EventRead, TimeLimit};

use angzarr_proto_transport_distributed::v1::{
    CommandHandlerCoordinatorService, StreamAdminService,
};

/// How long a coordinator elsewhere is waited for unless its application says
/// ([`Remote::limit`]).
const LIMIT: Duration = Duration::from_secs(30);

/// The process that has an aggregate's streams, as it is called.
pub struct Remote {
    pub(crate) coordinator: Box<dyn CommandHandlerCoordinatorService>,
    pub(crate) admin: Option<Box<dyn StreamAdminService>>,
    pub(crate) events: Option<Arc<dyn DynEventRead>>,
    pub(crate) limit: Duration,
}

impl Remote {
    /// The process whose `coordinator` takes the aggregate's commands and facts.
    /// It is waited for 30 seconds, on the host's time
    /// ([`Settings::time_with`](crate::Settings::time_with)): without one there
    /// is no limit.
    pub fn new(coordinator: impl CommandHandlerCoordinatorService + 'static) -> Remote {
        Remote {
            coordinator: Box::new(coordinator),
            admin: None,
            events: None,
            limit: LIMIT,
        }
    }

    /// Its streams are deleted by `admin`: where a delete goes that a policy or a
    /// reactor here answers an event with. Without it such an event fails for
    /// good, its reason naming the aggregate: which streams a handler deletes is
    /// not declared, so no start can refuse it.
    pub fn deletes(mut self, admin: impl StreamAdminService + 'static) -> Remote {
        self.admin = Some(Box::new(admin));
        self
    }

    /// Its events are read through `events`, by the handlers here of the
    /// aggregate: those that a handler missed, and whether a refused command was
    /// compensated. A handler of it is fed besides
    /// ([`Settings::fed_by`](crate::Settings::fed_by)); without both it is refused at
    /// the start ([`Misconfigured::InputAggregateAbsent`](crate::Misconfigured::InputAggregateAbsent)).
    pub fn events(mut self, events: impl EventRead + 'static) -> Remote {
        self.events = Some(Arc::new(events));
        self
    }

    /// Waits for an answer of it, of either service, for `limit`. A call that is
    /// given up has failed as one that did not arrive: it is sent again, under the
    /// same id, as after any failure that may pass, and counts as a try of the event
    /// that led to it. So the host has its channel give up connecting sooner (tonic's
    /// `Endpoint::connect_timeout`): then the process was not reached, and the event
    /// waits. A limit of zero is refused as
    /// the aggregate is registered
    /// ([`Misconfigured::ZeroLimit`](crate::Misconfigured::ZeroLimit)).
    pub fn limit(mut self, limit: impl Into<TimeLimit>) -> Remote {
        self.limit = limit.into().into();
        self
    }
}
