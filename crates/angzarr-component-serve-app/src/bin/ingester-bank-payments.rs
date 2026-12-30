//! The program of the ingester that records what the bank says was paid; the bank is at BANK,
//! `bank:9200` unless set.

use angzarr_component_serve::{Component, coordinator, terminated};
use angzarr_component_serve_app::bank_payments::{Ended, run};
use angzarr_component_serve_app::domain::shop::v1::BankPaymentsClient;
use angzarr_component_serve_app::{bank::Bank, descriptors};
use angzarr_embedded::GeneratedDescriptors as _;

#[tokio::main]
async fn main() -> Ended {
    let at = std::env::var_os("ANGZARR_SOCKET");
    let payments = descriptors::DESCRIPTORS.descriptor("ingester-bank-payments")?;
    let served = Component::ingester(payments)?.serve(at, terminated()?);
    let coordinator = coordinator(std::env::var_os("ANGZARR_COORDINATOR_SOCKET"))?;
    let bank = std::env::var("BANK").map(Bank::at).unwrap_or_default();
    tokio::select! {
        stopped = served => Ok(stopped?),
        ended = run(BankPaymentsClient::new(coordinator), bank) => ended,
    }
}
