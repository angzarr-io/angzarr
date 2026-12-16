//! The step bindings, as tables: each step module declares its steps as a
//! `const STEPS: &[Binding<W>]`, one [`given`], [`when`] or [`then`] per
//! step, its pattern a regex and its step a closure that reads its
//! captures through [`Captures`] and calls the step's function; the runner
//! hands every table to [`collection`], which builds the cucumber
//! [`Collection`] the run matches steps against.
//!
//! Not cucumber's `#[given]`/`#[when]`/`#[then]` attributes, because each
//! captured argument of an attribute step expands to its own tree of
//! iterator closures, about half of this crate's compile time; here a
//! capture is read by one function, [`Captures::text`], and parsed by one
//! instantiation of [`Captures::arg`] per argument type. A binding's
//! cucumber [`Location`] is the line of its `given`/`when`/`then` in its
//! table. A step written in the feature as plain text is bound by its text
//! escaped and anchored (`^...$`), as the attribute bound it.
//!
//! The pattern type is `cucumber::codegen::Regex`, the `regex` crate's,
//! which cucumber's [`Collection`] takes and re-exports for its own
//! macros: this crate names no `regex` dependency of its own.

use std::collections::BTreeMap;
use std::fmt::Display;
use std::str::FromStr;

use cucumber::codegen::{LocalBoxFuture, Regex};
use cucumber::step::{Collection, Context, Location, Step};

/// Which of the three keywords a step is bound under.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Kind {
    Given,
    When,
    Then,
}

/// One step's binding: its keyword, its pattern, its step, and where it is
/// bound.
pub(crate) struct Binding<W> {
    kind: Kind,
    pattern: &'static str,
    step: Step<W>,
    at: Location,
}

/// A Given step matching `pattern`.
#[track_caller]
pub(crate) const fn given<W>(pattern: &'static str, step: Step<W>) -> Binding<W> {
    bound(Kind::Given, pattern, step)
}

/// A When step matching `pattern`.
#[track_caller]
pub(crate) const fn when<W>(pattern: &'static str, step: Step<W>) -> Binding<W> {
    bound(Kind::When, pattern, step)
}

/// A Then step matching `pattern`.
#[track_caller]
pub(crate) const fn then<W>(pattern: &'static str, step: Step<W>) -> Binding<W> {
    bound(Kind::Then, pattern, step)
}

/// A binding located where its `given`, `when` or `then` is written.
#[track_caller]
const fn bound<W>(kind: Kind, pattern: &'static str, step: Step<W>) -> Binding<W> {
    let at = std::panic::Location::caller();
    Binding {
        kind,
        pattern,
        step,
        at: Location {
            path: at.file(),
            line: at.line(),
            column: at.column(),
        },
    }
}

/// The future of a step that finished as it was called: what a step that
/// does not wait answers.
pub(crate) fn done<'a>() -> LocalBoxFuture<'a, ()> {
    Box::pin(std::future::ready(()))
}

/// Every binding of `tables`, as the collection cucumber matches steps
/// against. Panics on a pattern that is
/// not a regex, and on a pattern bound twice under one keyword, naming both
/// places: a step two bindings match is ambiguous, and fails every
/// scenario that takes it.
pub(crate) fn collection<W>(tables: &[&[Binding<W>]]) -> Collection<W> {
    let mut steps = Collection::new();
    let mut seen: BTreeMap<(Kind, &str), Location> = BTreeMap::new();
    for binding in tables.iter().copied().flatten() {
        if let Some(first) = seen.insert((binding.kind, binding.pattern), binding.at) {
            panic!(
                "{:?} {:?} is bound twice: {}:{} and {}:{}",
                binding.kind,
                binding.pattern,
                first.path,
                first.line,
                binding.at.path,
                binding.at.line,
            );
        }
        let regex = Regex::new(binding.pattern)
            .unwrap_or_else(|e| panic!("{:?} is not a regex: {e}", binding.pattern));
        let at = Some(binding.at);
        steps = match binding.kind {
            Kind::Given => steps.given(at, regex, binding.step),
            Kind::When => steps.when(at, regex, binding.step),
            Kind::Then => steps.then(at, regex, binding.step),
        };
    }
    steps
}

/// A matched step's captures, read as its step function's arguments: the
/// `i`th is the pattern's `i`th capture group, counted from 0, the text
/// it matched, or `""` when the group took no part in the match.
pub(crate) trait Captures {
    /// The text of capture `i`. Panics when the pattern has no capture `i`.
    fn text(&self, i: usize) -> &str;

    /// Capture `i` parsed as `T`. Panics when it does not parse, naming it.
    fn arg<T: FromStr>(&self, i: usize) -> T
    where
        T::Err: Display,
    {
        let text = self.text(i);
        text.parse().unwrap_or_else(|e| unparsed(i, text, &e))
    }
}

impl Captures for Context {
    fn text(&self, i: usize) -> &str {
        match self.matches.get(i + 1) {
            Some((_, text)) => text,
            None => panic!("no capture {i} in {:?}", self.step.value),
        }
    }
}

/// The panic of a capture that does not parse: one function for every
/// argument type.
fn unparsed(i: usize, text: &str, error: &dyn Display) -> ! {
    panic!("capture {i}, {text:?}, does not parse: {error}")
}

/// The context cucumber hands a step that `pattern` matched in `text`.
fn matched(pattern: &'static str, text: &str) -> Context {
    let step = cucumber::gherkin::Step {
        keyword: "Given ".to_owned(),
        ty: cucumber::gherkin::StepType::Given,
        value: text.to_owned(),
        docstring: None,
        table: None,
        span: cucumber::gherkin::Span::default(),
        position: cucumber::gherkin::LineCol::default(),
    };
    let steps: Collection<()> = collection(&[&[given(pattern, |_, _| done())]]);
    let (_, _, _, context) = steps
        .find(&step)
        .expect("one binding")
        .expect("the pattern matches");
    context
}

/// A step reads an optional group that took no part in the match as "", as
/// the attribute macros read it: a step telling "unset" from a value
/// depends on it.
#[test]
fn an_absent_capture_reads_empty() {
    let context = matched(r"^a (\w+)(?: at (\d+))?$", "a order");
    assert_eq!(context.text(0), "order");
    assert_eq!(context.arg::<String>(1), "");
}

/// A capture parses as its step function's argument type.
#[test]
fn a_capture_parses_as_its_type() {
    let context = matched(r"^(\w+) at (\d+)$", "order at 7");
    assert_eq!(context.arg::<u64>(1), 7);
}

/// A capture that does not parse fails its step, naming the capture, so the
/// failure points at the argument.
#[test]
#[should_panic(expected = "capture 0, \"seven\", does not parse")]
fn an_unparsed_capture_names_itself() {
    let context = matched(r"^at (\w+)$", "at seven");
    let _: u64 = context.arg(0);
}

/// A step function reading more captures than its pattern has is a
/// binding's mistake, failed loudly rather than read as "".
#[test]
#[should_panic(expected = "no capture 1")]
fn a_missing_capture_fails() {
    matched(r"^at (\w+)$", "at seven").text(1);
}

/// One pattern bound twice under one keyword makes every step it matches
/// ambiguous: the table refuses it where it is built.
#[test]
#[should_panic(expected = "is bound twice")]
fn a_pattern_bound_twice_is_refused() {
    let table: &[Binding<()>] = &[given("^a$", |_, _| done()), given("^a$", |_, _| done())];
    let _ = collection(&[table]);
}

/// One pattern under two keywords is two steps, as cucumber keeps them.
#[test]
fn a_pattern_under_two_keywords_is_two_steps() {
    let table: &[Binding<()>] = &[given("^a$", |_, _| done()), then("^a$", |_, _| done())];
    let steps = collection(&[table]);
    let step = |ty| cucumber::gherkin::Step {
        keyword: String::new(),
        ty,
        value: "a".to_owned(),
        docstring: None,
        table: None,
        span: cucumber::gherkin::Span::default(),
        position: cucumber::gherkin::LineCol::default(),
    };
    for ty in [
        cucumber::gherkin::StepType::Given,
        cucumber::gherkin::StepType::Then,
    ] {
        assert!(steps.find(&step(ty)).expect("one binding").is_some());
    }
    assert!(steps
        .find(&step(cucumber::gherkin::StepType::When))
        .expect("none")
        .is_none());
}

/// A table as a step module writes one, for [`a_binding_is_located_where_it_is_written`].
const TABLE: &[Binding<()>] = &[given("^a$", |_, _| done()), when("^b$", |_, _| done())];
/// [`TABLE`]'s line.
const TABLE_LINE: u32 = line!() - 2;

/// A binding in a step module's table is located where it is written, not
/// here, so a failing step's report names its line in its table.
#[test]
fn a_binding_is_located_where_it_is_written() {
    let at: Vec<_> = TABLE.iter().map(|b| (b.at.path, b.at.line)).collect();
    assert_eq!(at, [(file!(), TABLE_LINE), (file!(), TABLE_LINE)]);
    assert_ne!(TABLE[0].at.column, TABLE[1].at.column, "each its own place");
}
