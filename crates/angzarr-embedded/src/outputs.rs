//! What a generated policy's reaction answers (the owner's ruling R9,
//! "R9 generated API"): a pure value, [`Outputs`], built with
//! [`Outputs::send`] and [`Outputs::send_to`], each compiling only for an
//! input its policy's `sends` declares ([`Sends`]) and only with the root
//! the input's type allows (decision 14.150): a type marking a `(root)`
//! field ([`Rooted`]) is sent with no root, its root derived from the
//! field; one marking none ([`Unrooted`]) takes a typed root of its
//! aggregate, built from a UUID or a natural key, never bytes.
//!
//! angzarr-codegen generates each impl: a policy's `Sends` marker, each
//! input's `Rooted` or `Unrooted` and `Sendable`, and each aggregate's root
//! type.

use std::marker::PhantomData;

use angzarr_proto::ids::{compute_root, UuidError};
use angzarr_proto::v1::{reason_args, AngzarrReason, Cover, DeleteStreamRequest, Sequence, Uuid};

use super::markup::{pack_message, Bug, Context, DomainMessage, Failed, IntoBug};

/// What a policy declares it sends: its generated marker `M` implements
/// `Sends<C>` for each command or fact its `sends` lists, so a reaction
/// sending anything else does not compile. The marker also sends
/// [`Unsendable`], so even a policy of one output is held by this bound,
/// not by type inference.
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not list `{C}` in its `sends`",
    label = "not declared in the policy's `sends`",
    note = "add `{C}` to the policy's `sends` in its .proto"
)]
pub trait Sends<C> {}

/// What no policy sends. Every generated [`Sends`] marker sends it too.
pub enum Unsendable {}

/// A command or fact type: whether its destination records it as a fact
/// (never refused) or decides it as a command.
pub trait Sendable: DomainMessage {
    /// The aggregate whose declaration lists it: the one its Cover names.
    const AGGREGATE: &'static str;
    /// Declared `(fact)`, not `(command)`.
    const FACT: bool;
}

/// A type its aggregate declares a command: the one kind that states the
/// sequence its sender expects the target's stream to be at
/// ([`Outputs::send_expecting`]). A fact, always accepted, states none.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a command: only a command states an expected sequence",
    label = "declared a fact"
)]
pub trait SentCommand: Sendable {}

/// A command or fact type whose `(root)` field names its stream: its
/// sender names no root.
pub trait Rooted: Sendable {
    /// The root its field names: a natural key's
    /// `compute_root(the type's aggregate, the key)`, or a UUID field's value.
    fn root(&self) -> Result<Uuid, RootError>;
}

/// A command or fact type marking no root field: its sender names the
/// stream, by a root of its aggregate ([`Unrooted::Root`]).
pub trait Unrooted: Sendable {
    /// Its aggregate's root type: one per aggregate.
    type Root: AggregateRoot;
}

/// A fact type that any aggregate may take: its sender names the aggregate and
/// the stream, by a root of that aggregate ([`Outputs::send_to_any`]).
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a fact that any aggregate may take",
    label = "taken by its own aggregate alone"
)]
pub trait SharedFact: DomainMessage {}

/// A root of one aggregate's streams, built from a UUID or from a natural
/// key under that aggregate: generated, one type per aggregate, so another
/// aggregate's root does not compile where this one's is taken.
pub trait AggregateRoot: Sized {
    /// The aggregate whose streams it roots.
    const AGGREGATE: &'static str;

    /// The root `uuid`, as this aggregate's.
    fn of(uuid: Uuid) -> Self;

    /// The root as a UUID.
    fn uuid(&self) -> &Uuid;

    /// The stream a natural `key` names: `compute_root(AGGREGATE, key)`.
    fn natural(key: &str) -> Result<Self, UuidError> {
        compute_root(Self::AGGREGATE, key).map(Self::of)
    }
}

/// What a generated [`Rooted::root`] of a `string` root field answers: `key`'s
/// root under `aggregate`.
///
/// # Errors
///
/// [`RootError::Empty`] for an empty `key`, `C`'s field `field`; and
/// [`RootError::Underived`].
pub fn natural_root<C: DomainMessage>(
    aggregate: &str,
    field: &str,
    key: &str,
) -> Result<Uuid, RootError> {
    if key.is_empty() {
        return Err(RootError::empty::<C>(field));
    }
    compute_root(aggregate, key).map_err(|error| RootError::Underived {
        input_type: <C::Wire as prost::Name>::full_name(),
        ext_err_txt: error.to_string(),
    })
}

/// What a generated [`Rooted::root`] of a UUID root field answers: `uuid`.
///
/// # Errors
///
/// [`RootError::Empty`] for an empty `uuid`, `C`'s field `field`.
pub fn uuid_root<C: DomainMessage>(field: &str, uuid: &Uuid) -> Result<Uuid, RootError> {
    match uuid.value.is_empty() {
        true => Err(RootError::empty::<C>(field)),
        false => Ok(uuid.clone()),
    }
}

/// Why a `(root)` field names no stream: the reaction's bug, and nothing is
/// sent.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum RootError {
    /// It is empty, and every empty key would name one and the same stream:
    /// `ANGZARR_REASON_ROOT_FIELD_EMPTY`.
    Empty {
        /// The message, by full name.
        message: String,
        /// Its field.
        field: String,
    },
    /// A natural key under an aggregate name holding `':'`, which no
    /// registered aggregate has.
    Underived {
        /// The message, by full name.
        input_type: String,
        /// Why, as angzarr-proto's `ids` says it.
        ext_err_txt: String,
    },
}

impl RootError {
    /// `C`'s field `field` is empty.
    fn empty<C: DomainMessage>(field: &str) -> RootError {
        RootError::Empty {
            message: <C::Wire as prost::Name>::full_name(),
            field: field.to_string(),
        }
    }
}

impl std::fmt::Display for RootError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for RootError {}

impl coded_diagnostic::Diagnostic for RootError {
    fn code(&self) -> &str {
        match self {
            RootError::Empty { .. } => AngzarrReason::RootFieldEmpty.as_str_name(),
            RootError::Underived { .. } => coded_diagnostic::code!("underived-root"),
        }
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        match self {
            RootError::Empty { message, field } => vec![
                (reason_args::MESSAGE, message.as_str().into()),
                (reason_args::FIELD, field.as_str().into()),
            ],
            RootError::Underived {
                input_type,
                ext_err_txt,
            } => vec![
                ("input_type", input_type.as_str().into()),
                ("ext_err_txt", ext_err_txt.as_str().into()),
            ],
        }
    }
}

/// An empty field keeps its reason as the bug's own; the other is a bug under
/// its code.
impl IntoBug for RootError {
    fn into_bug(self) -> Bug {
        let args = angzarr_coordinator_base::flat_args(&self);
        match self {
            RootError::Empty { .. } => Bug::from_error(super::route::spec_coded(
                AngzarrReason::RootFieldEmpty,
                args,
            )),
            RootError::Underived { .. } => {
                Bug::coded(coded_diagnostic::Diagnostic::code(&self), args)
            }
        }
    }
}

/// What a policy's reaction sends, in order, each to the root of its
/// stream; built by value, so a reaction is a pure function of its event.
/// `M` is the policy's generated marker ([`Sends`]).
pub struct Outputs<M> {
    sent: Vec<Sent>,
    /// The first root that could not be derived, if any.
    failed: Option<RootError>,
    declared: PhantomData<fn() -> M>,
}

/// One output, packed.
struct Sent {
    aggregate: &'static str,
    root: Uuid,
    payload: angzarr_proto::Any,
    fact: bool,
    /// The sequence a command expects its target's stream to be at.
    expected: Option<Sequence>,
}

/// `payload` for `aggregate`'s stream at `root`, as a fact or a command.
pub(crate) fn output(
    aggregate: &str,
    root: Uuid,
    payload: angzarr_proto::Any,
    fact: bool,
) -> angzarr_router::cpb::Output {
    let arm = match fact {
        true => angzarr_router::policy::fact,
        false => angzarr_router::policy::command,
    };
    let mut output = arm(Some(root), payload);
    if let Some(cover) = &mut output.cover {
        cover.aggregate = aggregate.to_string();
    }
    output
}

impl<M> Default for Outputs<M> {
    fn default() -> Self {
        Outputs {
            sent: Vec::new(),
            failed: None,
            declared: PhantomData,
        }
    }
}

impl<M> Outputs<M> {
    /// Nothing sent.
    pub fn new() -> Self {
        Self::default()
    }

    /// These outputs and `input`, of a type naming its own stream: sent to
    /// the root its `(root)` field names.
    pub fn send<C>(self, input: C) -> Self
    where
        M: Sends<C>,
        C: Rooted,
    {
        self.rooted(&input, None)
    }

    /// These outputs and `input`, of a type naming no stream: sent to
    /// `root`, a root of its own aggregate.
    pub fn send_to<C>(self, root: C::Root, input: C) -> Self
    where
        M: Sends<C>,
        C: Unrooted,
    {
        self.push(root.uuid().clone(), &input, None)
    }

    /// These outputs and `command`, of a type naming its own stream, sent
    /// expecting that stream's next sequence to be `expected` (decision
    /// 14.196): moved past it, nothing is decided, and the command comes
    /// back to the refusal callback, its target moved.
    pub fn send_expecting<C>(self, command: C, expected: Sequence) -> Self
    where
        M: Sends<C>,
        C: Rooted + SentCommand,
    {
        self.rooted(&command, Some(expected))
    }

    /// These outputs and `command`, of a type naming no stream, sent to
    /// `root` expecting as [`Outputs::send_expecting`] does.
    pub fn send_to_expecting<C>(self, root: C::Root, command: C, expected: Sequence) -> Self
    where
        M: Sends<C>,
        C: Unrooted + SentCommand,
    {
        self.push(root.uuid().clone(), &command, Some(expected))
    }

    /// These outputs and `fact`, of a type that any aggregate may take, sent
    /// to `root`, a root of the aggregate it is for.
    pub fn send_to_any<R, C>(mut self, root: R, fact: C) -> Self
    where
        R: AggregateRoot,
        M: Sends<C>,
        C: SharedFact,
    {
        self.sent.push(Sent {
            aggregate: R::AGGREGATE,
            root: root.uuid().clone(),
            payload: pack_message(&fact),
            fact: true,
            expected: None,
        });
        self
    }

    /// These outputs and the delete of the stream at `root`.
    pub fn delete<R>(mut self, root: R) -> Self
    where
        R: AggregateRoot,
        M: Sends<DeleteStreamRequest>,
    {
        let request = DeleteStreamRequest {
            stream: Some(Cover {
                aggregate: R::AGGREGATE.to_string(),
                root: Some(root.uuid().clone()),
                edition: None,
            }),
            ..DeleteStreamRequest::default()
        };
        self.sent.push(Sent {
            aggregate: R::AGGREGATE,
            root: root.uuid().clone(),
            payload: super::pack(&request),
            fact: false,
            expected: None,
        });
        self
    }

    /// Whether nothing is sent.
    pub fn is_empty(&self) -> bool {
        self.sent.is_empty()
    }

    /// These outputs as the router's `Output`s, each the Cover of its
    /// stream (its type's aggregate, its root) and its payload in the arm
    /// its type declares, in order: a reaction's answer, and a refusal
    /// callback's (decision 14.140). Or why a root could not be derived: a
    /// bug of the reaction.
    pub fn into_outputs(self) -> Result<Vec<angzarr_router::cpb::Output>, RootError> {
        if let Some(error) = self.failed {
            return Err(error);
        }
        Ok((self.sent.into_iter())
            .map(|sent| angzarr_router::cpb::Output {
                expected_sequence: sent.expected,
                ..output(sent.aggregate, sent.root, sent.payload, sent.fact)
            })
            .collect())
    }

    /// These outputs and `input`, sent to the root its `(root)` field
    /// names, expecting its stream at `expected` when it says.
    fn rooted<C: Rooted>(self, input: &C, expected: Option<Sequence>) -> Self {
        match input.root() {
            Ok(root) => self.push(root, input, expected),
            Err(error) => self.fail(error),
        }
    }

    fn push<C: Sendable>(mut self, root: Uuid, input: &C, expected: Option<Sequence>) -> Self {
        self.sent.push(Sent {
            aggregate: C::AGGREGATE,
            root,
            payload: pack_message(input),
            fact: C::FACT,
            expected,
        });
        self
    }

    fn fail(mut self, error: RootError) -> Self {
        self.failed.get_or_insert(error);
        self
    }
}

/// A decision's continuation, as a generated emits enum's `Then` holds
/// it: a step on the state `S` once the events before it are applied,
/// deciding `T` or failing with a refusal `R`. Opaque: it debugs as `..`.
pub struct Continuation<S, T, R>(ContinuationFn<S, T, R>);

/// What a [`Continuation`] runs.
type ContinuationFn<S, T, R> = Box<dyn FnOnce(&S, &Context) -> Result<T, Failed<R>>>;

impl<S, T, R> Continuation<S, T, R> {
    /// `step` as a continuation.
    pub fn new(step: impl FnOnce(&S, &Context) -> Result<T, Failed<R>> + 'static) -> Self {
        Continuation(Box::new(step))
    }

    /// Run it on `state`.
    pub fn run(self, state: &S, ctx: &Context) -> Result<T, Failed<R>> {
        (self.0)(state, ctx)
    }
}

impl<S, T, R> std::fmt::Debug for Continuation<S, T, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("..")
    }
}

#[cfg(test)]
#[path = "outputs.test.rs"]
mod tests;
