//! `angzarr-scheduler-pod`: alarms for a distributed application, a program of its own
//! beside the application's. A policy anywhere in the application sets an alarm, and the
//! aggregate that it is for is told, by a fact, once its instant has passed; how both are
//! written is angzarr-scheduler's to say.
//!
//! ```text
//! angzarr-scheduler-pod            runs, until SIGTERM
//! angzarr-scheduler-pod migrate    updates the database, and ends
//! angzarr-scheduler-pod drain      has the program, process 1 or the one named,
//!                                  finish its work, and ends once it has
//! ```
//!
//! **Told where things are** by the environment, as `angzarr-coordinator` is, whose
//! src/settings.rs has the table. Two variables have to be set: `ANGZARR_STORE_URL`, a
//! database for the alarms alone, and `ANGZARR_EVENT_BUS_URL`, the application's broker.
//! What is said there of a business process does not count here, as there is none:
//! `ANGZARR_SOCKET`, `ANGZARR_UPCASTER_SOCKET`, `ANGZARR_LOGIC_WITHIN` and
//! `ANGZARR_HANDLE_FROM`.
//!
//! **Found** as any aggregate is: the others send to `http://agg-scheduler:50051`, unless
//! they are told otherwise. It finds the aggregate that an alarm is for in the same way.
//! Health and the log are the coordinator's too; what the clock alerts of is told as
//! `angzarr_scheduler_pod::clock`.
//!
//! **Run one copy**, and end it before the next one starts: an alarm that comes due while
//! none runs goes off at the next start. Two copies on one database fire each alarm once, but
//! what one leaves as it ends, stopped or killed, the other does not take up: an alarm whose
//! target was not told yet, or that was just set. The next start of any copy goes on with it.

use std::process::ExitCode;

fn main() -> ExitCode {
    angzarr_scheduler_pod::program().main()
}
