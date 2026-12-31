//! An ingester registered (decision 14.224): by its descriptor alone, under a name that
//! nothing else has, and with facts alone among its sends.

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::toys::{account, registry, Elsewhere};
use crate::v1::{component_descriptor, ComponentDescriptor, IngesterDescriptor};
use crate::{Misconfigured, Registry, Remote};

/// The ingester's name.
const INGESTER: &str = "ingester-payments";

/// The fact every record is recorded as.
fn payment_received() -> String {
    <account::fact::PaymentReceived as prost::Name>::full_name()
}

/// An ingester's descriptor: `name`, recording `sends`.
fn ingester_descriptor(name: &str, sends: &[String]) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        program_version: "v1".to_string(),
        kind: Some(component_descriptor::Kind::Ingester(IngesterDescriptor {
            sends: sends.to_vec(),
        })),
    }
}

/// WHY: angzarr calls nothing of an ingester, whose program is its author's own (784).
/// Logic made of one would be called for work that nothing in it does.
#[test]
fn an_ingester_alone_is_no_logic_to_serve() {
    let mut registry = Registry::new();
    let descriptor = ingester_descriptor(INGESTER, &[]);
    let added = registry.described_ingester(descriptor.clone());
    added.expect("registered");
    assert_eq!(registry.descriptors(), [descriptor]);
    assert!(registry.logic().is_none());
}

/// C-1301. WHY: an ingester records facts only (decision 14.173): what an
/// outside system reports has already happened, and a command, which its
/// destination may refuse, would leave the ingester holding a record
/// nobody recorded. A declaration whose sends name a command is refused
/// when it is registered, UNDECLARED_OUTPUT naming the command, and the
/// ingester is not registered.
#[test]
fn an_ingester_whose_sends_name_a_command_is_refused() {
    use coded_diagnostic::Diagnostic as _;
    let command = <account::cmd::Withdraw as prost::Name>::full_name();
    let mut registry = registry();
    let descriptor = ingester_descriptor(INGESTER, &[payment_received(), command.clone()]);

    let refused = registry
        .described_ingester(descriptor)
        .err()
        .expect("refused");

    assert_eq!(refused.code(), "ANGZARR_REASON_UNDECLARED_OUTPUT");
    let named = (refused.args().into_iter())
        .any(|(name, value)| name == "output_type" && format!("{value:?}").contains(&command));
    assert!(named, "{refused:?}");
    assert_eq!(registry.kind_of(INGESTER), None);
}

/// C-1301. WHY: the refusal of an ingester whose sends name a command
/// must not depend on the order of registration: an ingester registered
/// before the aggregate taking that command would otherwise pass, and
/// send it as a fact nobody records. The aggregate registered after it is
/// refused, UNDECLARED_OUTPUT naming the ingester and the command, and is
/// not registered.
#[test]
fn an_aggregate_taking_a_command_an_ingester_sends_is_refused() {
    use coded_diagnostic::Diagnostic as _;
    let command = <account::cmd::Withdraw as prost::Name>::full_name();
    let mut registry = Registry::new();
    let descriptor = ingester_descriptor(INGESTER, &[payment_received(), command.clone()]);
    (registry.described_ingester(descriptor)).expect("no aggregate takes it yet");

    let upcaster = crate::Upcaster::new("account-upcaster", "account");
    let refused = crate::toys::register::<crate::toys::Account>(&mut registry, upcaster)
        .expect_err("refused");

    assert_eq!(refused.code(), "ANGZARR_REASON_UNDECLARED_OUTPUT");
    let named = |arg: &str, wanted: &str| {
        (refused.args().into_iter())
            .any(|(name, value)| name == arg && format!("{value:?}").contains(wanted))
    };
    assert!(named("output_type", &command), "{refused:?}");
    assert!(named("component", INGESTER), "{refused:?}");
    assert_eq!(registry.kind_of("account"), None);
}

/// C-1301. WHY: an aggregate described again (a child restarted,
/// C-0563) is listed by its new descriptor whole, its commands among it:
/// one that newly takes a command a registered ingester sends would let
/// the ingester send it as a fact nobody records, the order-independent
/// refusal bypassed. The new descriptor is refused, UNDECLARED_OUTPUT
/// naming the ingester and the command, and the old one kept.
#[test]
fn an_aggregate_described_again_to_take_a_command_an_ingester_sends_is_refused() {
    use crate::v1::component_descriptor::Kind;
    use coded_diagnostic::Diagnostic as _;
    let command = <account::cmd::Withdraw as prost::Name>::full_name();
    let mut registry = Registry::new();
    let mut without = crate::toys::generated::<crate::toys::Account>();
    if let Some(Kind::Aggregate(aggregate)) = without.kind.as_mut() {
        aggregate.commands.retain(|c| c.type_name != command);
    }
    let description = (registry.described_handler("account", Unasked, without))
        .expect("it takes no command an ingester sends");
    let descriptor = ingester_descriptor(INGESTER, &[payment_received(), command.clone()]);
    (registry.described_ingester(descriptor)).expect("no aggregate takes it yet");

    let refused = description
        .replace(crate::toys::generated::<crate::toys::Account>())
        .expect_err("refused");

    assert_eq!(refused.code(), "ANGZARR_REASON_UNDECLARED_OUTPUT");
    let named = |arg: &str, wanted: &str| {
        (refused.args().into_iter())
            .any(|(name, value)| name == arg && format!("{value:?}").contains(wanted))
    };
    assert!(named("output_type", &command), "{refused:?}");
    assert!(named("component", INGESTER), "{refused:?}");
    assert!(!registry.catalog().takes_command(&command), "the old kept");
}

/// WHY: an ingester's name stands where an aggregate's does in what is kept of its facts,
/// the dead letters among it, which are in one table with a handler's. An aggregate of that
/// name would meet them there: its stream deleted, they would go with it. Refused as two
/// components of one name are, whichever comes first, and an aggregate elsewhere too.
#[test]
fn an_aggregate_with_an_ingesters_name_is_refused() {
    let taken = || Misconfigured::DuplicateComponent {
        component: "account".to_string(),
    };
    let ingester = || ingester_descriptor("account", &[]);

    let mut first = Registry::new();
    (first.described_ingester(ingester())).expect("nothing has the name");
    let upcaster = crate::Upcaster::new("account-upcaster", "account");
    let refused = crate::toys::register::<crate::toys::Account>(&mut first, upcaster);
    assert_eq!(refused.err(), Some(taken()));

    let mut second = registry();
    assert_eq!(second.described_ingester(ingester()).err(), Some(taken()));

    let mut elsewhere = Registry::new();
    elsewhere
        .remote("account", Remote::new(Elsewhere))
        .expect("free");
    let refused = elsewhere.described_ingester(ingester()).err();
    assert_eq!(refused, Some(taken()));

    let mut elsewhere = Registry::new();
    elsewhere.described_ingester(ingester()).expect("free");
    let refused = elsewhere.remote("account", Remote::new(Elsewhere)).err();
    assert_eq!(refused, Some(taken()));
}

/// An aggregate's handler that is never asked anything: what registers an
/// aggregate by its descriptor alone.
struct Unasked;

impl crate::angzarr_router::cpb::CommandHandlerService for Unasked {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move { unreachable!("registered, never asked") })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("registered, never asked") })
    }
}
