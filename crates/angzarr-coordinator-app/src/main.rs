//! `angzarr-coordinator`: the coordinator beside one business process. It asks the
//! process what it is, an aggregate, a policy, a projector, a reactor or an ingester, and
//! coordinates that: it stores an aggregate's events in Postgres and publishes them,
//! brings a handler the events it handles and sends what it answers, or takes in the facts
//! that an ingester's program hands it, on a socket of the pod alone, and sends them on.
//! One program for every kind, told where things are by its environment (src/settings.rs).
//!
//! ```text
//! angzarr-coordinator            runs, until SIGTERM
//! angzarr-coordinator migrate    updates the database, and ends
//! angzarr-coordinator drain      has the coordinator, process 1 or the one named,
//!                                finish its work, and ends once it has
//! ```
//!
//! **Health** is `grpc.health.v1`, on both ports: `angzarr-liveness` once the ports are
//! open, `angzarr-readiness` while the business process is attached and the program does
//! not stop. A broker that is away changes neither: commands are accepted without it, and an
//! ingester needs none.
//! On the management port alone, `angzarr-component-liveness` and `angzarr-upcaster-liveness`
//! are down while the business process, or its upcaster, hangs: for the liveness probe of
//! that one's own container.
//!
//! **Alerts** are the log's ERROR lines, each with its target. That the broker stays away
//! is `angzarr_bus_nats::connection` for NATS and `angzarr_coordinator::connection` for
//! RabbitMQ, at each failed try after the first five seconds, whether an event waits or
//! not. An alarm for an outage takes those two alone: a stream that waits for the broker,
//! and a handler that is brought no events, have lines of their own beside them.
//!
//! **What is waited for**: the process, the database and the broker, in whatever order
//! they come. What waiting does not mend ends the program with a sentence that says why:
//! a setting, a database without this program's migrations, or a process that is back
//! with other inputs or outputs, which a new start takes.
//!
//! **What a coordinator leaves** that ends without a stop, by SIGKILL, for want of memory
//! or with its machine, or by a stop whose time is over: what it recorded and had not
//! handed to the broker is kept beside the events, and is sent at the next start.
//!
//! **Warning:** neither port asks who calls. A network policy says who reaches them.
//! Built with the feature `delete`, the program deletes streams for good: an operator's
//! request on the management port, a handler's on the port of the calls, so whoever may
//! send an aggregate commands can delete its streams too. Built without it, it refuses
//! every delete, and sends none that a handler here answers with; the log says so.

use std::process::ExitCode;

fn main() -> ExitCode {
    angzarr_coordinator_app::Program::beside_a_process().main()
}
