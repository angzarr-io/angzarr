//! [`Component::upcaster`]: a component's upcaster, served from a program of its own.

use std::sync::Arc;

use angzarr_embedded::Upcaster;
use angzarr_embedded::v1::component_descriptor::Kind;
use angzarr_embedded::v1::{ComponentDescriptor, UpcastRule, UpcasterDescriptor};

use crate::{Component, Does, STOP_WITHIN};

impl Component {
    /// The upcaster of the component that it names second, for a program of its own
    /// beside that component's:
    ///
    /// ```no_run
    /// use angzarr_component_serve::{Component, ServeError, terminated};
    /// use angzarr_embedded::Upcaster;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), ServeError> {
    ///     let at = std::env::var_os("ANGZARR_SOCKET");
    ///     let upcaster = Upcaster::new("order-upcaster", "order");
    ///     // and its rules: .rule::<OldForm, NewForm>(|old| Ok(NewForm { .. }))
    ///     Component::upcaster(upcaster).serve(at, terminated()?).await
    /// }
    /// ```
    ///
    /// Its coordinator checks its rules, and refuses it where they do not lead to what
    /// the component has now. A policy, a projector and a reactor have one for the events
    /// that waited in a broker while a release of them came; they do not say which types
    /// they know, so of its rules only two for one type and a circle are refused.
    /// **Warning:** the handler passes over an event that a rule makes a type of which it
    /// does not know.
    ///
    /// Its version, in its description, is the types of its rules, and stays as it was
    /// when the code of one changes: what tells two builds apart is what they are shipped
    /// as, an image's tag.
    pub fn upcaster(upcaster: Upcaster) -> Component {
        Component {
            descriptor: described(&upcaster),
            does: Does::Upcasts(Arc::new(upcaster)),
            stop_within: STOP_WITHIN.into(),
        }
    }
}

/// Its version is the types of its rules, which is all that is known of them here.
fn described(upcaster: &Upcaster) -> ComponentDescriptor {
    let (component, rules) = (upcaster.aggregate().to_string(), upcaster.rules());
    let version = |rule: &UpcastRule| format!("{} to {}", rule.from_type, rule.to_type);
    let versions: Vec<_> = rules.iter().map(version).collect();
    ComponentDescriptor {
        name: component.clone(),
        program_version: match versions.is_empty() {
            true => "no rules".to_string(),
            false => versions.join(", "),
        },
        kind: Some(Kind::Upcaster(UpcasterDescriptor { component, rules })),
    }
}
