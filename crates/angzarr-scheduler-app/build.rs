//! The generated layer of the policy between the shop's orders and the scheduler:
//! each end's package read at its own crate's domain layer, the scheduler's proto
//! from the directory that Cargo hands on.

const PROTOS: &[&str] = &["shop/policies/v1/policies.proto"];
/// Where each end's domain layer is.
const DOMAIN: &[(&str, &str)] = &[
    ("shop.v1", "::angzarr_scheduler_shop_app::domain"),
    ("io.angzarr.scheduler.v1", "::angzarr_scheduler::domain"),
];

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let scheduler = std::env::var("DEP_ANGZARR_SCHEDULER_PROTO_DIR")?;
    let own = ["proto", "../angzarr-scheduler-shop-app/proto", &scheduler];
    let includes = &angzarr_build::Includes::embedded(&own);
    angzarr_build::policies(PROTOS, includes, DOMAIN)?;
    Ok(())
}
