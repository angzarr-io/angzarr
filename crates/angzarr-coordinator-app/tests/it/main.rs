//! The program itself, run as an operator runs it: `alone`, with nothing around it, and
//! `shop`, the example shop with a coordinator beside each of its four programs, over
//! real brokers and a real database (`just test-coordinator`, feature `server`);
//! and `held`, the shop with a test for its projector.

mod alone;
#[cfg(feature = "server")]
mod held;
mod program;
#[cfg(feature = "server")]
mod shop;
#[cfg(feature = "server")]
mod world;
