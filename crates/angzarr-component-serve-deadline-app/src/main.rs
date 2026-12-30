//! The program of the policy that sets an alarm for each order to be paid in time.

use angzarr_component_serve::{Component, ServeError, terminated};
use angzarr_component_serve_deadline_app::{adapters, default_deadline::DefaultDeadline};

#[tokio::main]
async fn main() -> Result<(), ServeError> {
    let at = std::env::var_os("ANGZARR_SOCKET");
    let component = Component::registered(adapters::Deadline(DefaultDeadline))?;
    component.serve(at, terminated()?).await
}
