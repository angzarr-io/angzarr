//! The settings of a document, given by environment variables: one mapping from
//! a document's type to the name of each setting's variable, and nothing else to
//! keep. It takes variables and reads no environment.
//!
//! [`Settings::of`] asks a serde type for its keys, by decoding it once from
//! nothing, so a key that is added to the type has its variable at once. The name is
//! the prefix, `_`, and the setting's keys in upper case, joined by `_`:
//!
//! | In the document | Its variable |
//! |---|---|
//! | `retry.max_retries` | `ANGZARR_RETRY_MAX_RETRIES` |
//! | `dir` of the `component` named `gift-card` | `ANGZARR_COMPONENT_GIFT_CARD_DIR` |
//! | `every` under `snapshots.aggregate.table` | `ANGZARR_SNAPSHOTS_AGGREGATE_TABLE_EVERY` |
//! | `TOKEN` under a mapping of texts, `env` | `ANGZARR_ENV_TOKEN`, the key as it is |
//!
//! - **A list of mappings** is reached by each one's `name`. A variable adds no entry
//!   and takes none away, and cannot change a `name`.
//! - **A mapping of mappings** is reached by each key: those that the document has, and
//!   those that the caller names.
//! - **What a variable holds** is what the document's scalar would hold, as it is,
//!   whatever characters are in it. A list is written as in the document, in one line:
//!   `[-m, player.serve]`. An empty variable is not set.
//! - **It is laid over the document** ([`Settings::over`]) before that is decoded, so
//!   both are held to the same type, strictly. A failure at a place that a variable
//!   filled is told by the variable ([`Taken::refused`]), and never with what it held:
//!   that may be a secret.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;

use coded_diagnostic::{code, Arg, Diagnostic};
use serde::de::{self, DeserializeSeed, Deserializer, IntoDeserializer, MapAccess, Visitor};

use crate::decode::{DecodeError, DecodeProblem, Expected, PathSeg};
use crate::Value;

/// The key that names an entry of a list.
const NAME: &str = "name";

/// Every setting of a document's type, and the name of its variable.
#[derive(Clone, Debug)]
pub struct Settings {
    prefix: String,
    settings: Vec<Setting>,
}

/// One setting of a type: where it is, and what it takes.
#[derive(Clone, Debug)]
struct Setting {
    path: Vec<Step>,
    takes: Takes,
}

/// One step to a setting of a type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Key(&'static str),
    /// One entry of a list, by its `name`.
    Listed,
    /// One entry of a mapping whose keys are not the type's.
    Keyed,
}

/// What a setting takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Takes {
    Scalar(Expected),
    /// One of these words.
    Word(&'static [&'static str]),
    /// A list of scalars.
    List,
    /// A mapping of scalars, each with a variable of its own.
    Texts,
}

/// One setting as a person reads it ([`Settings::listed`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    /// Its key in the document: `component.<name>.dir`.
    pub key: String,
    /// Its variable: `ANGZARR_COMPONENT_<NAME>_DIR`.
    pub variable: String,
    /// What it takes, as [`VariableProblem::Refused`] says it.
    pub takes: String,
}

/// A setting of one document: the entries on the way to it are known.
#[derive(Clone, Debug)]
struct Placed {
    path: Vec<PathSeg>,
    named: Listed,
    takes: Takes,
}

/// What [`Settings::over`] took from the variables.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Taken {
    set: Vec<(Vec<PathSeg>, Given)>,
    unknown: Vec<String>,
}

/// A setting that a variable gave.
#[derive(Clone, PartialEq, Eq)]
pub struct Given {
    /// Its key in the document, an entry on the way by its name: `component.player.dir`.
    pub key: String,
    /// The variable.
    pub variable: String,
    /// What the variable held, a list's items each: for whoever must keep it out of an
    /// error, never to be shown.
    pub held: Vec<String>,
}

/// Without what it held, which may be a secret.
impl fmt::Debug for Given {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} by {}", self.key, self.variable)
    }
}

/// Settings that cannot be taken from variables.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VariableError {
    /// The variable; for [`VariableProblem::Unnamed`], what it would begin with.
    pub variable: String,
    pub problem: VariableProblem,
}

/// Why settings cannot be taken from variables.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VariableProblem {
    /// Its setting does not take what it holds. `expected` is what the setting takes:
    /// `integer`, `integer-from-0` or `-from-1`, `number`, `text`, `character`, `list`,
    /// `utf-8`, the range that a number is outside of (`integer-from-0-to-255`,
    /// `number-from-0-to-1`), or, joined by a comma, the words that it takes (`true,false`).
    Refused { expected: String },
    /// It would be the variable of two settings, whose keys these are.
    Shared { one: String, other: String },
    /// The type has a setting, at this key, that no variable can name.
    Unnamed { key: String },
}

impl Settings {
    /// The settings of `T`, their variables beginning with `prefix` and `_`. Refused: two
    /// that would share one variable, and one that has none, as an entry of a list
    /// without a `name` has.
    pub fn of<'de, T: de::Deserialize<'de>>(prefix: &str) -> Result<Settings, VariableError> {
        let found = Found::default();
        let traced = T::deserialize(Trace {
            path: Vec::new(),
            found: &found,
        });
        let unnamed = |path: &[Step]| VariableError {
            variable: prefix.to_string(),
            problem: VariableProblem::Unnamed {
                key: template(prefix, path).key,
            },
        };
        traced.map_err(|_| unnamed(&found.at.borrow()))?;
        let mut settings = found.settings.into_inner();
        if let Some(lost) = settings.iter().find(|s| !reachable(s, &settings)) {
            return Err(unnamed(&lost.path));
        }
        settings.retain(|s| !s.path.ends_with(&[Step::Listed, Step::Key(NAME)]));
        let named = settings.iter().map(|s| template(prefix, &s.path));
        apart(&named.collect::<Vec<_>>())?;
        open_ended(prefix, &settings)?;
        Ok(Settings {
            prefix: prefix.to_string(),
            settings,
        })
    }

    /// Each setting, for a page that lists them.
    pub fn listed(&self) -> Vec<Listed> {
        let named = |setting: &Setting| Listed {
            takes: setting.takes.token(),
            ..template(&self.prefix, &setting.path)
        };
        self.settings.iter().map(named).collect()
    }

    /// `variables` laid over `document`, a mapping. A key of a mapping whose keys are not
    /// the type's is one that `document` has there, or one of `keys`. A variable that
    /// names no setting changes nothing ([`Taken::unknown`]). Refused: two entries of a list
    /// whose names give the same variables, whether or not one is set; a variable that is
    /// set and would be that of two settings; and one that holds no list where one goes, or
    /// no UTF-8.
    pub fn over(
        &self,
        document: &mut Value,
        variables: &BTreeMap<OsString, OsString>,
        keys: &[String],
    ) -> Result<Taken, VariableError> {
        let placed = self.placed(document, keys)?;
        let mut taken = Taken::default();
        for (variable, held) in variables.iter().filter(|(_, held)| !held.is_empty()) {
            let variable = variable.to_string_lossy();
            if variable.starts_with(&format!("{}_", self.prefix)) {
                take(document, &placed, &variable, held, &mut taken)?;
            }
        }
        Ok(taken)
    }

    /// The settings of `document`. Refused: two of a list's entries that are one by their
    /// variables, since no variable could then say which is meant.
    fn placed(&self, document: &Value, keys: &[String]) -> Result<Vec<Placed>, VariableError> {
        let mut placed = Vec::new();
        for setting in &self.settings {
            let start = Placed {
                path: Vec::new(),
                named: template(&self.prefix, &[]),
                takes: setting.takes,
            };
            let from = placed.len();
            place(Some(document), &setting.path, start, keys, &mut placed);
            if setting.path.contains(&Step::Listed) {
                let named = placed[from..].iter().map(|p| p.named.clone());
                apart(&named.collect::<Vec<_>>())?;
            }
        }
        Ok(placed)
    }
}

impl Takes {
    /// As [`VariableProblem::Refused`] says it.
    fn token(self) -> String {
        match self {
            Takes::Scalar(expected) => word(expected).to_string(),
            Takes::Word(words) => words.join(","),
            Takes::List => "list".to_string(),
            Takes::Texts => word(Expected::String).to_string(),
        }
    }
}

/// What a number that must not be 0 takes.
const FROM_1: &str = "integer-from-1";

/// `expected` in a word for whoever sets a variable, to whom a number's width says
/// nothing.
fn word(expected: Expected) -> &'static str {
    use Expected as E;
    match expected {
        E::Bool => "true,false",
        E::I8 | E::I16 | E::I32 | E::I64 | E::I128 => "integer",
        E::U8 | E::U16 | E::U32 | E::U64 | E::U128 => "integer-from-0",
        E::F32 | E::F64 => "number",
        E::Char => "character",
        E::String => "text",
        other => other.token(),
    }
}

/// What a setting takes whose type is `expected` and which refused `text`: a number that
/// is too large is told how large it may be.
fn scalar(expected: Expected, text: &str) -> String {
    let largest = expected.largest().filter(|_| {
        let digits = text.strip_prefix('+').unwrap_or(text);
        !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
    });
    match (expected.begins_at_one(text), largest) {
        (Some(_), _) => FROM_1.to_string(),
        (None, Some(largest)) => format!("{}-to-{largest}", word(expected)),
        (None, None) => word(expected).to_string(),
    }
}

impl Listed {
    /// This place, one step further: `key` in the document and `part` of the variable.
    fn then(&self, key: &str, part: &str) -> Listed {
        let joined = |before: &str, sep: &str, next: &str| match before {
            "" => next.to_string(),
            before => format!("{before}{sep}{next}"),
        };
        Listed {
            key: joined(&self.key, ".", key),
            variable: joined(&self.variable, "_", part),
            takes: String::new(),
        }
    }
}

/// `key` as a part of a variable's name: in upper case, with `_` for whatever no letter
/// and no digit is.
pub fn part(key: &str) -> String {
    let upper = |c: char| match c.is_ascii_alphanumeric() {
        true => c.to_ascii_uppercase(),
        false => '_',
    };
    key.chars().map(upper).collect()
}

/// How the setting at `path` is written for whichever entries are on the way.
fn template(prefix: &str, path: &[Step]) -> Listed {
    let start = Listed {
        key: String::new(),
        variable: prefix.to_string(),
        takes: String::new(),
    };
    path.iter().fold(start, |place, step| match step {
        Step::Key(key) => place.then(key, &part(key)),
        Step::Listed | Step::Keyed => place.then("<name>", "<NAME>"),
    })
}

/// Whether each entry on the way to `setting` can be named: an entry of a list has a
/// `name` among `all`, and what is in an entry is named in it.
fn reachable(setting: &Setting, all: &[Setting]) -> bool {
    let has_name = |at: usize| {
        let name = [&setting.path[..=at], &[Step::Key(NAME)]].concat();
        all.iter()
            .any(|s| s.path == name && s.takes == Takes::Scalar(Expected::String))
    };
    setting
        .path
        .iter()
        .enumerate()
        .all(|(at, step)| match step {
            Step::Key(_) => true,
            Step::Listed => has_name(at),
            Step::Keyed => at + 1 < setting.path.len(),
        })
}

/// Refused: two of `named` that share one variable. An entry that a document has twice is
/// one name: that it is there twice is not told here.
fn apart(named: &[Listed]) -> Result<(), VariableError> {
    let mut seen: BTreeMap<&str, &str> = BTreeMap::new();
    for place in named {
        let one = *seen.entry(&place.variable).or_insert(&place.key);
        if one != place.key {
            return Err(shared(&place.variable, one, &place.key));
        }
    }
    Ok(())
}

/// Refused: a mapping of texts whose keys' variables could be another setting's.
fn open_ended(prefix: &str, settings: &[Setting]) -> Result<(), VariableError> {
    let texts = settings.iter().filter(|s| s.takes == Takes::Texts);
    for open in texts.map(|s| template(prefix, &s.path)) {
        let begins = format!("{}_", open.variable);
        let all = settings.iter().map(|s| template(prefix, &s.path));
        if let Some(other) = all.into_iter().find(|s| s.variable.starts_with(&begins)) {
            return Err(shared(&other.variable, &open.key, &other.key));
        }
    }
    Ok(())
}

fn shared(variable: &str, one: &str, other: &str) -> VariableError {
    VariableError {
        variable: variable.to_string(),
        problem: VariableProblem::Shared {
            one: one.to_string(),
            other: other.to_string(),
        },
    }
}

/// The settings at `steps` from `here`, for each entry on the way, into `placed`.
fn place(
    value: Option<&Value>,
    steps: &[Step],
    here: Placed,
    keys: &[String],
    placed: &mut Vec<Placed>,
) {
    let Some((step, rest)) = steps.split_first() else {
        return placed.push(here);
    };
    let mut entry = |value: Option<&Value>, at: PathSeg, name: &str| {
        let next = Placed {
            path: [here.path.as_slice(), &[at]].concat(),
            named: here.named.then(name, &part(name)),
            takes: here.takes,
        };
        place(value, rest, next, keys, placed);
    };
    match step {
        Step::Key(key) => entry(
            value.and_then(|value| value.get(key)),
            PathSeg::Key(key.to_string()),
            key,
        ),
        Step::Listed => {
            let items = value.and_then(Value::as_seq).unwrap_or_default();
            for (at, item) in items.iter().enumerate() {
                if let Some(name) = item.get(NAME).and_then(Value::as_str) {
                    entry(Some(item), PathSeg::Item(at), name);
                }
            }
        }
        Step::Keyed => {
            let has = value.and_then(Value::as_map).unwrap_or_default();
            let has: BTreeMap<&str, &Value> = has.iter().map(|(k, v)| (k.as_str(), v)).collect();
            let more = keys.iter().map(String::as_str);
            let more = more.filter(|key| !has.contains_key(key));
            let more: std::collections::BTreeSet<&str> = more.collect();
            for (key, value) in &has {
                entry(Some(value), PathSeg::Key(key.to_string()), key);
            }
            for key in more {
                entry(None, PathSeg::Key(key.to_string()), key);
            }
        }
    }
}

/// `variable`, which holds `held`, put where it belongs in `document`.
fn take(
    document: &mut Value,
    placed: &[Placed],
    variable: &str,
    held: &OsString,
    taken: &mut Taken,
) -> Result<(), VariableError> {
    let mut its = placed.iter().filter_map(|p| Some((p, p.of(variable)?)));
    let Some((setting, (place, key))) = its.next() else {
        taken.unknown.push(variable.to_string());
        return Ok(());
    };
    if let Some((_, (_, other))) = its.find(|(_, (_, other))| *other != key) {
        return Err(shared(variable, &key, &other));
    }
    let refused = |expected: String| VariableError {
        variable: variable.to_string(),
        problem: VariableProblem::Refused { expected },
    };
    let text = held.to_str().ok_or_else(|| refused("utf-8".to_string()))?;
    let value = match setting.takes {
        Takes::List => list(text).ok_or_else(|| refused(setting.takes.token()))?,
        _ => Value::scalar(text),
    };
    if let Some(at) = place_in(document, &place) {
        let given = Given {
            key,
            variable: variable.to_string(),
            held: match value.as_seq() {
                Some(items) => items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect(),
                None => vec![text.to_string()],
            },
        };
        *at = value;
        taken.set.push((place, given));
    }
    Ok(())
}

impl Placed {
    /// Where `variable` goes, and by which key, if it is one of this setting's.
    fn of(&self, variable: &str) -> Option<(Vec<PathSeg>, String)> {
        let rest = variable.strip_prefix(&self.named.variable)?;
        let own = &self.named.key;
        match (self.takes, rest.strip_prefix('_')) {
            (Takes::Texts, Some(key)) if !key.is_empty() => {
                let place = [self.path.as_slice(), &[PathSeg::Key(key.to_string())]].concat();
                Some((place, format!("{own}.{key}")))
            }
            (Takes::Texts, _) => None,
            _ => rest.is_empty().then(|| (self.path.clone(), own.clone())),
        }
    }
}

/// `text`, a list of scalars as a document has it in one line, `[a, b]`.
fn list(text: &str) -> Option<Value> {
    let text = text.trim();
    if !text.starts_with('[') {
        return None;
    }
    let mut read = crate::parse(&format!("list: {text}")).ok()?;
    let list = read.remove("list")?;
    let scalars = (list.as_seq()?.iter()).all(|item| item.as_str().is_some());
    let alone = read.as_map().is_some_and(<[_]>::is_empty);
    (scalars && alone).then_some(list)
}

/// The place at `path` in `document`, made where it is missing. None where the document
/// has something else on the way: its decode says so.
fn place_in<'a>(document: &'a mut Value, path: &[PathSeg]) -> Option<&'a mut Value> {
    path.iter().try_fold(document, |at, step| match step {
        PathSeg::Item(item) => match at {
            Value::Seq(items) => items.get_mut(*item),
            _ => None,
        },
        PathSeg::Key(key) => {
            if *at == Value::Null {
                *at = Value::Map(Vec::new());
            }
            at.as_map().is_some().then(|| at.entry(key))
        }
    })
}

impl Taken {
    /// The settings that variables gave, in the variables' order.
    pub fn set(&self) -> impl Iterator<Item = &Given> {
        self.set.iter().map(|(_, given)| given)
    }

    /// The variables with the prefix that name no setting, in order.
    pub fn unknown(&self) -> &[String] {
        &self.unknown
    }

    /// `refused`, told by the variable that filled the place it is at; `None` where none
    /// did, and the document is what is wrong.
    pub fn refused(&self, refused: &DecodeError) -> Option<VariableError> {
        let expected = match &refused.problem {
            DecodeProblem::UnknownVariant { known, .. } => known.join(","),
            DecodeProblem::Scalar { expected, text } => scalar(*expected, text),
            DecodeProblem::Range { expected, .. } => expected.clone(),
            DecodeProblem::Invalid { expected, .. } | DecodeProblem::Type { expected, .. } => {
                word(*expected).to_string()
            }
            _ => return None,
        };
        let at = |(path, _): &&(Vec<PathSeg>, Given)| refused.path.starts_with(path);
        let (_, given) = self.set.iter().find(at)?;
        Some(VariableError {
            variable: given.variable.clone(),
            problem: VariableProblem::Refused { expected },
        })
    }

    /// As [`Taken::refused`], for a setting that the caller refuses after the decode: the
    /// one at [`Given::key`] `key`, which takes `expected`.
    pub fn refused_at(&self, key: &str, expected: &str) -> Option<VariableError> {
        let given = self.set().find(|given| given.key == key)?;
        Some(VariableError {
            variable: given.variable.clone(),
            problem: VariableProblem::Refused {
                expected: expected.to_string(),
            },
        })
    }
}

impl fmt::Display for VariableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for VariableError {}

impl Diagnostic for VariableError {
    fn code(&self) -> &str {
        match self.problem {
            VariableProblem::Refused { .. } => code!("variable-refused"),
            VariableProblem::Shared { .. } => code!("variable-shared"),
            VariableProblem::Unnamed { .. } => code!("variable-unnamed"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let mut args = vec![("variable", Arg::from(self.variable.as_str()))];
        match &self.problem {
            VariableProblem::Refused { expected } => {
                args.push(("expected", expected.as_str().into()))
            }
            VariableProblem::Shared { one, other } => {
                args.push(("one", one.as_str().into()));
                args.push(("other", other.as_str().into()));
            }
            VariableProblem::Unnamed { key } => args.push(("key_path", key.as_str().into())),
        }
        args
    }
}

// ------------------------------------------------------ the type, asked for its keys

/// What a [`Trace`] found.
#[derive(Default)]
struct Found {
    settings: RefCell<Vec<Setting>>,
    /// Where it is, for a type that cannot be traced.
    at: RefCell<Vec<Step>>,
}

/// A type that this cannot ask.
#[derive(Debug)]
struct Untraced;

impl fmt::Display for Untraced {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(code!("variable-unnamed"))
    }
}

impl std::error::Error for Untraced {}

impl de::Error for Untraced {
    fn custom<T: fmt::Display>(_: T) -> Untraced {
        Untraced
    }
}

/// A deserializer that has no document: it answers each type with a value that it takes (1,
/// the first word of an enum, one entry for a list or a mapping, every field of a struct),
/// and notes where it was asked for a setting, and for which.
struct Trace<'a> {
    path: Vec<Step>,
    found: &'a Found,
}

impl<'a> Trace<'a> {
    fn then(&self, step: Step) -> Trace<'a> {
        Trace {
            path: [self.path.as_slice(), &[step]].concat(),
            found: self.found,
        }
    }

    /// A scalar is here: a setting, or an entry of one that is a list or a mapping of
    /// scalars.
    fn found(mut self, takes: Takes) {
        let takes = match self.path.last() {
            Some(Step::Listed) => Takes::List,
            Some(Step::Keyed) => Takes::Texts,
            _ => takes,
        };
        if matches!(takes, Takes::List | Takes::Texts) {
            self.path.pop();
        }
        self.found.settings.borrow_mut().push(Setting {
            path: self.path,
            takes,
        });
    }
}

/// The entries of a [`Trace`]d mapping: each a key, and the step to its value.
struct Entries<'a> {
    of: Trace<'a>,
    left: std::vec::IntoIter<(&'static str, Step)>,
    next: Option<Step>,
}

impl<'a> Entries<'a> {
    fn new(of: Trace<'a>, entries: Vec<(&'static str, Step)>) -> Entries<'a> {
        Entries {
            of,
            left: entries.into_iter(),
            next: None,
        }
    }
}

impl<'de> MapAccess<'de> for Entries<'_> {
    type Error = Untraced;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Untraced> {
        let Some((key, step)) = self.left.next() else {
            return Ok(None);
        };
        self.next = Some(step);
        let key: de::value::StrDeserializer<'_, Untraced> = key.into_deserializer();
        seed.deserialize(key).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, Untraced> {
        seed.deserialize(self.of.then(self.next.ok_or(Untraced)?))
    }
}

impl<'de> de::SeqAccess<'de> for Entries<'_> {
    type Error = Untraced;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Untraced> {
        let next = self.left.next();
        next.map(|(_, step)| seed.deserialize(self.of.then(step)))
            .transpose()
    }
}

/// `deserialize_*` of the scalars: the setting noted, and answered.
macro_rules! scalars {
    ($($method:ident, $visit:ident($value:expr), $expected:ident;)*) => {
        $(fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Untraced> {
            self.found.at.replace(self.path.clone());
            self.found(Takes::Scalar(Expected::$expected));
            visitor.$visit($value)
        })*
    };
}

impl<'de> Deserializer<'de> for Trace<'_> {
    type Error = Untraced;

    scalars! {
        deserialize_bool, visit_bool(false), Bool;
        deserialize_i8, visit_i8(1), I8;
        deserialize_i16, visit_i16(1), I16;
        deserialize_i32, visit_i32(1), I32;
        deserialize_i64, visit_i64(1), I64;
        deserialize_i128, visit_i128(1), I128;
        deserialize_u8, visit_u8(1), U8;
        deserialize_u16, visit_u16(1), U16;
        deserialize_u32, visit_u32(1), U32;
        deserialize_u64, visit_u64(1), U64;
        deserialize_u128, visit_u128(1), U128;
        deserialize_f32, visit_f32(1.0), F32;
        deserialize_f64, visit_f64(1.0), F64;
        deserialize_char, visit_char('x'), Char;
        deserialize_str, visit_str("x"), String;
        deserialize_string, visit_str("x"), String;
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Untraced> {
        visitor.visit_some(self)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> Result<V::Value, Untraced> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Untraced> {
        visitor.visit_seq(Entries::new(self, vec![("", Step::Listed)]))
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Untraced> {
        visitor.visit_map(Entries::new(self, vec![("x", Step::Keyed)]))
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Untraced> {
        let fields = fields.iter().map(|field| (*field, Step::Key(field)));
        visitor.visit_map(Entries::new(self, fields.collect()))
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Untraced> {
        self.found.at.replace(self.path.clone());
        self.found(Takes::Word(variants));
        let first = variants.first().ok_or(Untraced)?;
        visitor.visit_enum((*first).into_deserializer())
    }

    /// Whatever says of itself nothing that a name could be made of.
    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Untraced> {
        self.found.at.replace(self.path);
        Err(Untraced)
    }

    serde::forward_to_deserialize_any! {
        bytes byte_buf unit unit_struct tuple tuple_struct identifier ignored_any
    }
}

/// One value of every error this module defines, for the catalog parity test.
pub(crate) fn diagnostic_samples() -> Vec<Box<dyn Diagnostic>> {
    let text = |s: &str| s.to_string();
    let problems = [
        VariableProblem::Refused {
            expected: text("true,false"),
        },
        VariableProblem::Shared {
            one: text("component.gift-card.dir"),
            other: text("component.gift_card.dir"),
        },
        VariableProblem::Unnamed {
            key: text("component.<name>"),
        },
    ];
    let sample = |problem| {
        Box::new(VariableError {
            variable: text("ANGZARR_STORE_IN_MEMORY"),
            problem,
        }) as Box<dyn Diagnostic>
    };
    problems.into_iter().map(sample).collect()
}

#[cfg(test)]
#[path = "variables.test.rs"]
mod tests;
