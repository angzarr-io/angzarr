//! What a policy's alarms are sent as.

use angzarr_embedded::angzarr_router::cpb::Output;
use angzarr_embedded::angzarr_router::cpb::output::Body;
use angzarr_embedded::markup::{AggregateRoot as _, pack_message};
use angzarr_embedded::v1::Uuid;

use super::*;

/// The marker of a policy that declares both messages among its sends.
enum Both {}
impl Sends<ArmAlarm> for Both {}
impl Sends<CancelAlarm> for Both {}

const PAYMENT: &str = "payment";
const PAY_BY: Timestamp = Timestamp {
    seconds: 900,
    nanos: 7,
};

/// Why (ruling 500): the author names the target once. The message says whom to
/// tell and the stream is computed from the same: were one to be given apart, an
/// alarm could be cancelled on a stream that never held it.
#[test]
fn an_alarm_goes_to_the_stream_of_the_target_that_it_names() {
    let order = Cover {
        aggregate: "order".to_string(),
        root: Some(Uuid::from_bytes([0x11; 16])),
        edition: None,
    };
    let outputs = Outputs::<Both>::new()
        .alarm(&order, PAYMENT, PAY_BY)
        .cancel_alarm(&order, PAYMENT);
    let outputs = outputs.into_outputs().expect("addressed");
    let alarm_id = PAYMENT.to_string();
    let arm = pack_message(ArmAlarm {
        target: order.clone(),
        alarm_id: alarm_id.clone(),
        at: PAY_BY,
    });
    let cancel = pack_message(CancelAlarm {
        target: order.clone(),
        alarm_id,
    });
    let scheduler = Cover {
        aggregate: "scheduler".to_string(),
        root: Some(scheduler_of(&order).uuid().clone()),
        edition: None,
    };
    let to_scheduler = |payload| Output {
        cover: Some(scheduler.clone()),
        body: Some(Body::Command(payload)),
        ..Output::default()
    };
    assert_eq!(outputs, [to_scheduler(arm), to_scheduler(cancel)]);
}
