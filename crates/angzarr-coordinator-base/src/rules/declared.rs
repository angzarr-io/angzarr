//! An answer against its component's declarations: a typed refusal its
//! command declares (decision 14.124), events its input emits (decision
//! 14.146), a policy's output its `sends` lists (decision 14.126). Each
//! undeclared answer is the handler's bug, INTERNAL under its key.

use angzarr_proto::v1::reason_args as args;
use angzarr_proto::v1::AngzarrReason;

use crate::rules::Verdict;

/// The type of what ends a stream, `StreamEnded`.
const ENDED: &str = "io.angzarr.v1.StreamEnded";
/// The type of the mark that a delete leaves, `StreamDeleted`.
const DELETED: &str = "io.angzarr.v1.StreamDeleted";

/// What components' descriptors declare, by aggregate and full type names:
/// the runtime's registry of them answers.
pub trait Declarations {
    /// Whether `aggregate`'s descriptor declares `refusal` among `command`'s
    /// refusals: a command it does not list declares none.
    fn declares_refusal(&self, aggregate: &str, command: &str, refusal: &str) -> bool;

    /// The first of `events` that `aggregate`'s descriptor does not let `input`
    /// (a fact's when `fact`) record, with the component's name: an input is
    /// bound by its own emits, empty meaning none, and an input it does not
    /// list emits none. `None` when every event is declared.
    fn undeclared_event<'e>(
        &self,
        aggregate: &str,
        input: &str,
        fact: bool,
        events: impl IntoIterator<Item = &'e str>,
    ) -> Option<(String, String)>;

    /// Whether `aggregate`'s descriptor declares events `a` and `b`
    /// commuting (pipeline.md §5).
    fn commute(&self, aggregate: &str, a: &str, b: &str) -> bool;
}

/// `refusal_type`, a typed refusal answered for `command_type` on
/// `aggregate`: one the command's descriptor declares, or the handler's
/// bug, `ANGZARR_REASON_UNDECLARED_REFUSAL` naming both types (decision
/// 14.124): a command that declares none cannot refuse.
pub fn refusal<D: Declarations + ?Sized>(
    declarations: &D,
    aggregate: &str,
    command_type: &str,
    refusal_type: &str,
) -> Result<(), Verdict> {
    if declarations.declares_refusal(aggregate, command_type, refusal_type) {
        return Ok(());
    }
    Err(Verdict::of(
        AngzarrReason::UndeclaredRefusal,
        [
            (args::COMMAND_TYPE, command_type.to_string()),
            (args::REFUSAL_TYPE, refusal_type.to_string()),
        ],
    ))
}

/// `answered`, the event types recorded for `input_type` (a fact's when `fact`)
/// on `aggregate`: each one its input's emits declares, or the handler's bug,
/// `ANGZARR_REASON_UNDECLARED_EVENT` naming the component, the input and the
/// first undeclared event (decision 14.146): an empty emits records nothing.
/// Of angzarr's own two no declaration says anything (decision 14.177): the end of
/// the stream (`StreamEnded`) comes last, an event after it being the handler's
/// bug, `ANGZARR_REASON_TERMINAL_EVENT_NOT_LAST`; and a delete's mark
/// (`StreamDeleted`) is undeclared, for only a delete writes it. Either is answered
/// under the component's name, which the declarations know; of an aggregate that they
/// do not list, `ANGZARR_REASON_AGGREGATE_NOT_REGISTERED` naming it.
pub fn events<'e, D: Declarations + ?Sized>(
    declarations: &D,
    aggregate: &str,
    input_type: &str,
    fact: bool,
    answered: impl IntoIterator<Item = &'e str>,
) -> Result<(), Verdict> {
    let mut answered: Vec<&str> = answered.into_iter().collect();
    answered.pop_if(|last| *last == ENDED);
    let own = [
        (AngzarrReason::TerminalEventNotLast, ENDED),
        (AngzarrReason::UndeclaredEvent, DELETED),
    ];
    let own = own.into_iter().find(|(_, own)| answered.contains(own));
    let undeclared = match own {
        // Asked of an input that nobody lists, the declarations name the component.
        Some((reason, own)) => {
            let named = declarations.undeclared_event(aggregate, "", fact, [own]);
            let named = named.ok_or_else(|| {
                let unlisted = [(args::AGGREGATE, aggregate.to_string())];
                Verdict::of(AngzarrReason::AggregateNotRegistered, unlisted)
            })?;
            Some((reason, named))
        }
        None => declarations
            .undeclared_event(aggregate, input_type, fact, answered)
            .map(|named| (AngzarrReason::UndeclaredEvent, named)),
    };
    let Some((reason, (component, event_type))) = undeclared else {
        return Ok(());
    };
    Err(Verdict::of(
        reason,
        [
            (args::COMPONENT, component),
            (args::INPUT_TYPE, input_type.to_string()),
            (args::EVENT_TYPE, event_type),
        ],
    ))
}

/// `output_type`, the type of an output policy `component` answered: one
/// its `sends` lists, or the policy's bug, `ANGZARR_REASON_UNDECLARED_OUTPUT`
/// naming the policy and the output's type (decision 14.126).
pub fn output(component: &str, sends: &[String], output_type: &str) -> Result<(), Verdict> {
    if sends.iter().any(|sent| sent == output_type) {
        return Ok(());
    }
    Err(Verdict::of(
        AngzarrReason::UndeclaredOutput,
        [
            (args::COMPONENT, component.to_string()),
            (args::OUTPUT_TYPE, output_type.to_string()),
        ],
    ))
}

#[cfg(test)]
#[path = "declared.test.rs"]
mod tests;
