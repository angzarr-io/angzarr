//! `Diagnostic`'s typed args (decision 14.37 as amended 2026-11-24): the
//! constructors that give a flat list of text pairs, the flattening to
//! text pairs that a transport's flat string metadata, a dead-letter line
//! and a wrapped fold failure's `cause` arg all use, and the line a log
//! shows (its `Display`).

use crate::v1::diagnostic_arg::Value;
use crate::v1::{Diagnostic, DiagnosticArg, DiagnosticList};

impl DiagnosticArg {
    /// A text arg.
    pub fn text(name: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: Some(Value::Text(text.into())),
        }
    }

    /// An arg that is itself an error, even when it has no args of its own.
    pub fn nested(name: impl Into<String>, cause: Diagnostic) -> Self {
        Self {
            name: name.into(),
            value: Some(Value::Nested(cause)),
        }
    }

    /// An arg that is an ordered list of errors, even of one.
    pub fn list(name: impl Into<String>, items: impl IntoIterator<Item = Diagnostic>) -> Self {
        Self {
            name: name.into(),
            value: Some(Value::List(DiagnosticList {
                items: items.into_iter().collect(),
            })),
        }
    }
}

impl Diagnostic {
    /// `code` with each of `args` a text arg, in the order given.
    pub fn with_text_args(
        code: impl Into<String>,
        args: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        Self {
            code: code.into(),
            typed_args: args
                .into_iter()
                .map(|(name, text)| DiagnosticArg::text(name, text))
                .collect(),
        }
    }

    /// The args as text pairs, in order: a number as its decimal text, a
    /// nested cause as its code under the arg's name and each of its own
    /// args under `<name>.<arg>`, recursively, and a list of errors as one
    /// value under its name, its errors in order, each as it displays
    /// (`[first at=3, then]`; diagnostics.md §5). An arg with no value is
    /// dropped.
    pub fn flat_args(&self) -> Vec<(String, String)> {
        let mut flat = Vec::new();
        for arg in &self.typed_args {
            match &arg.value {
                Some(Value::Text(text)) => flat.push((arg.name.clone(), text.clone())),
                Some(Value::Int(n)) => flat.push((arg.name.clone(), n.to_string())),
                Some(Value::Uint(n)) => flat.push((arg.name.clone(), n.to_string())),
                Some(Value::Nested(cause)) => flatten_cause(&mut flat, &arg.name, cause),
                Some(Value::List(list)) => flat.push((arg.name.clone(), list.to_string())),
                None => {}
            }
        }
        flat
    }

    /// This error as another's `cause`, as text pairs: its code under
    /// `cause`, each of its args under `cause.<arg>`.
    pub(crate) fn as_cause(&self) -> Vec<(String, String)> {
        let mut flat = Vec::new();
        flatten_cause(&mut flat, crate::v1::reason_args::CAUSE, self);
        flat
    }
}

/// `cause` under `name` onto `flat`: its code, then its args under
/// `<name>.`.
fn flatten_cause(flat: &mut Vec<(String, String)>, name: &str, cause: &Diagnostic) {
    flat.push((name.to_string(), cause.code.clone()));
    flat.extend(
        cause
            .flat_args()
            .into_iter()
            .map(|(inner, value)| (format!("{name}.{inner}"), value)),
    );
}

/// A diagnostic as a log line shows it: its code, then ` name=value` for
/// each of its [`flat_args`](Diagnostic::flat_args), a value quoted where
/// it would not parse back ([`Quoted`]), but a list of errors, which is its
/// errors in brackets as they display.
impl std::fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.code)?;
        for arg in &self.typed_args {
            if let Some(Value::List(list)) = &arg.value {
                write!(f, " {}={list}", arg.name)?;
                continue;
            }
            let one = Diagnostic {
                code: String::new(),
                typed_args: vec![arg.clone()],
            };
            for (name, value) in one.flat_args() {
                write!(f, " {name}={}", Quoted(&value))?;
            }
        }
        Ok(())
    }
}

/// A list of errors as a log line shows it: each as it displays, in
/// order, `, ` between, in brackets (`[first at=3, then]`).
impl std::fmt::Display for DiagnosticList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[")?;
        for (i, error) in self.items.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{error}")?;
        }
        f.write_str("]")
    }
}

/// A value as a log line writes it: bare, unless it would not parse back
/// (empty, or holding whitespace, `=`, `"` or `\`), then double-quoted
/// with its `"` and `\` backslash-escaped, as `coded_diagnostic::quote`
/// writes one.
struct Quoted<'a>(&'a str);

impl std::fmt::Display for Quoted<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ambiguous = self.0.is_empty()
            || (self.0.chars()).any(|c| c.is_whitespace() || matches!(c, '=' | '"' | '\\'));
        if !ambiguous {
            return f.write_str(self.0);
        }
        f.write_str("\"")?;
        for c in self.0.chars() {
            if matches!(c, '"' | '\\') {
                f.write_str("\\")?;
            }
            write!(f, "{c}")?;
        }
        f.write_str("\"")
    }
}

#[cfg(test)]
#[path = "diagnostic.test.rs"]
mod tests;
