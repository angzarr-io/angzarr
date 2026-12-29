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
    /// the component has now.
    pub fn upcaster(upcaster: Upcaster) -> Component {
        Component {
            descriptor: described(&upcaster),
            does: Does::Upcasts(Arc::new(upcaster)),
            stop_within: STOP_WITHIN.into(),
        }
    }
}

/// Its version is its rules, all that there is of it: two of one version do the same.
fn described(upcaster: &Upcaster) -> ComponentDescriptor {
    let (component, rules) = (upcaster.aggregate().to_string(), upcaster.rules());
    let version = |rule: &UpcastRule| format!("{} to {}", rule.from_type, rule.to_type);
    let versions: Vec<_> = rules.iter().map(version).collect();
    ComponentDescriptor {
        name: component.clone(),
        rules_version: match versions.is_empty() {
            true => "no rules".to_string(),
            false => versions.join(", "),
        },
        kind: Some(Kind::Upcaster(UpcasterDescriptor { component, rules })),
    }
}
