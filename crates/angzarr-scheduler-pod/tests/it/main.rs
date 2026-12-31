//! The program run as in a pod, on Postgres (`just test-postgres`): `alarms`, set by an
//! application whose aggregates are elsewhere, which they come back to, on a clock that
//! the test moves (`clock`); `killed`, the program itself ended between two steps; `ready`,
//! what it promises by saying so; `door`, what
//! stands between it and that application; and `shop`, the application. No broker is
//! there: alarms need none, and the program goes on asking for it.

#[cfg(feature = "server")]
mod alarms;
#[cfg(feature = "server")]
mod clock;
#[cfg(feature = "server")]
mod door;
#[cfg(feature = "server")]
mod killed;
#[cfg(feature = "server")]
mod pod;
#[cfg(feature = "server")]
#[path = "../../../angzarr-coordinator-app/tests/it/ports.rs"]
mod ports;
#[cfg(feature = "server")]
#[path = "../../../angzarr-coordinator-app/tests/it/program.rs"]
mod program;
#[cfg(feature = "server")]
mod ready;
#[cfg(feature = "server")]
#[path = "../../../angzarr-scheduler/src/server.test.rs"]
mod server;
#[cfg(feature = "server")]
mod shop;
