//! The protos a scenario declares, written out and compiled: each aggregate
//! its own package (`buy-in` is `buyin`), each message with the words the
//! scenario gives it, compiled by protoc into the descriptor set the
//! generator reads, with angzarr's options importable. A package's markers
//! stand in a file of their own, which imports what they name; no other file
//! imports a component's.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::process::Command;

use test_dir::TestDir;

/// What a policy or a reactor sends to delete a stream.
pub const DELETE: &str = "io.angzarr.v1.DeleteStreamRequest";

/// Whether `name` is a message of angzarr's own, which no scenario declares.
fn angzarrs(name: &str) -> bool {
    name.starts_with("io.angzarr.v1.")
}

/// A component's marker: its `ComponentOptions` and the words nested in it,
/// each naming messages by full name.
#[derive(Clone, Debug, Default)]
pub struct Component {
    /// `AGGREGATE`, `POLICY`, `PROJECTOR` or `REACTOR`.
    pub kind: String,
    pub component_name: String,
    pub aggregate: Option<String>,
    pub idempotent: bool,
    pub takes: Vec<String>,
    pub keeps: Vec<String>,
    pub follows: Vec<String>,
    pub sends: Vec<String>,
    /// The messages nested in it that say which events it records for a fact,
    /// each by the fact's name, with what its Emits names.
    pub fact_events: Vec<(String, Vec<String>)>,
}

/// A command (`(command)`), or a fact (`(fact)`), and its words.
#[derive(Clone, Debug, Default)]
pub struct Input {
    pub emits: Vec<String>,
    /// A command's only.
    pub refuses: Vec<String>,
    /// A command's `conflict` mode (`COMMUTATIVE`), when it names one.
    pub conflict: Option<String>,
    /// Declared by `(fact)`, not `(command)`.
    pub fact: bool,
    /// Declared by both options, `(command)` and `(fact)`.
    pub both: bool,
}

/// One message, with its options and words.
#[derive(Clone, Debug, Default)]
pub struct Message {
    pub component: Option<Component>,
    pub input: Option<Input>,
    /// What its CommutesWith names, by full name.
    pub commutes_with: Vec<String>,
    /// Its other nested messages, by name.
    pub nested: Vec<String>,
    /// Its fields, in the order declared.
    pub fields: Vec<Field>,
}

/// One field of a message.
#[derive(Clone, Debug, Default)]
pub struct Field {
    pub name: String,
    /// Its proto type: `string`, `int64`, `io.angzarr.v1.UUID`.
    pub ty: String,
    pub number: u32,
    pub repeated: bool,
    /// A member of the message's one oneof.
    pub in_oneof: bool,
    /// Marked `(io.angzarr.v1.root)`.
    pub root: bool,
    /// Marked `(io.angzarr.v1.id_part)`.
    pub id_part: bool,
}

/// `field` as a proto declares it, without its `repeated` label inside a
/// oneof (where none is allowed).
fn field(f: &Field) -> String {
    let label = if f.repeated { "repeated " } else { "" };
    let marks: Vec<&str> = [
        (f.root, "(io.angzarr.v1.root) = true"),
        (f.id_part, "(io.angzarr.v1.id_part) = true"),
    ]
    .into_iter()
    .filter_map(|(marked, mark)| marked.then_some(mark))
    .collect();
    let marks = match marks.as_slice() {
        [] => String::new(),
        marks => format!(" [{}]", marks.join(", ")),
    };
    format!("{label}{} {} = {}{marks};", f.ty, f.name, f.number)
}

/// Every message a scenario declared, by full name, in the order declared.
#[derive(Clone, Debug, Default)]
pub struct Protos {
    messages: Vec<(String, Message)>,
    /// The packages whose messages are generated elsewhere: their file is in
    /// the set and not among those generated.
    pub elsewhere: BTreeSet<String>,
}

/// An aggregate's package: its name with no `-`.
pub fn package(aggregate: &str) -> String {
    aggregate.replace('-', "")
}

/// The package a full name stands in.
pub fn package_of(full: &str) -> &str {
    full.rsplit_once('.').expect("a full name").0
}

/// A type as a scenario names it, `buy-in.RecordFundsHeld`, by its full
/// proto name, `buyin.RecordFundsHeld`.
pub fn full(name: &str) -> String {
    match name.rsplit_once('.') {
        Some((aggregate, rest)) => format!("{}.{rest}", package(aggregate)),
        None => name.to_string(),
    }
}

/// The word `word` naming `types`, or nothing for none.
fn word(word: &str, types: &[String]) -> String {
    if types.is_empty() {
        return String::new();
    }
    let fields: String = (types.iter().enumerate())
        .map(|(at, ty)| format!(" .{ty} f{0} = {0};", at + 1))
        .collect();
    format!("  message {word} {{{fields} }}\n")
}

/// The events of the fact named `fact`, as an aggregate declares them: an empty
/// Emits for none.
fn fact_events((fact, events): &(String, Vec<String>)) -> String {
    let emits = match events.as_slice() {
        [] => "  message Emits {}\n".to_string(),
        events => word("Emits", events),
    };
    format!("  message {fact} {{\n{emits}  }}\n")
}

fn component(c: &Component) -> String {
    let arm = match (&c.aggregate, c.idempotent) {
        (Some(aggregate), _) => format!("aggregate: \"{aggregate}\""),
        (None, true) => "idempotent: true".to_string(),
        (None, false) => String::new(),
    };
    let option = format!(
        "  option (io.angzarr.v1.component) = {{component_name: \"{}\" {}: {{{arm}}}}};\n",
        c.component_name,
        c.kind.to_lowercase()
    );
    [
        option,
        word("Takes", &c.takes),
        word("Keeps", &c.keeps),
        word("Follows", &c.follows),
        word("Sends", &c.sends),
        c.fact_events.iter().map(fact_events).collect(),
    ]
    .concat()
}

fn input(i: &Input) -> String {
    let options: &[&str] = match (i.both, i.fact) {
        (true, _) => &["command", "fact"],
        (false, true) => &["fact"],
        (false, false) => &["command"],
    };
    let mode = (i.conflict.as_ref())
        .map(|mode| format!("conflict: CONFLICT_MODE_{mode}"))
        .unwrap_or_default();
    let mut out = String::new();
    for option in options {
        let _ = writeln!(out, "  option (io.angzarr.v1.{option}) = {{{mode}}};");
    }
    out + &word("Emits", &i.emits) + &word("Refuses", &i.refuses)
}

fn message(name: &str, m: &Message) -> String {
    let mut out = format!("message {name} {{\n");
    out += &m.component.as_ref().map(component).unwrap_or_default();
    out += &m.input.as_ref().map(input).unwrap_or_default();
    out += &word("CommutesWith", &m.commutes_with);
    for nested in &m.nested {
        let _ = writeln!(out, "  message {nested} {{}}");
    }
    for f in m.fields.iter().filter(|f| !f.in_oneof) {
        let _ = writeln!(out, "  {}", field(f));
    }
    let members: Vec<String> = (m.fields.iter().filter(|f| f.in_oneof))
        .map(|f| format!("    {}\n", field(f)))
        .collect();
    if !members.is_empty() {
        let _ = writeln!(out, "  oneof choice {{\n{}  }}", members.concat());
    }
    out + "}\n\n"
}

impl Message {
    /// Every message its words name, by full name.
    fn named(&self) -> impl Iterator<Item = &String> {
        let words = (self.component.iter())
            .flat_map(|c| [&c.takes, &c.keeps, &c.follows, &c.sends])
            .chain(self.input.iter().flat_map(|i| [&i.emits, &i.refuses]));
        let of_facts = (self.component.iter())
            .flat_map(|c| &c.fact_events)
            .map(|(_, events)| events);
        let words = words.chain(of_facts);
        words.flatten().chain(&self.commutes_with)
    }
}

impl Protos {
    /// The message `name` (a full name), declared empty if it is not yet.
    pub fn message(&mut self, name: &str) -> &mut Message {
        let at = match self.messages.iter().position(|(n, _)| n == name) {
            Some(at) => at,
            None => {
                self.messages.push((name.to_string(), Message::default()));
                self.messages.len() - 1
            }
        };
        &mut self.messages[at].1
    }

    /// The message `name`, if it is declared.
    pub fn get(&self, name: &str) -> Option<&Message> {
        (self.messages.iter())
            .find(|(n, _)| n == name)
            .map(|(_, m)| m)
    }

    /// Every message, in the order declared.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Message)> {
        self.messages.iter().map(|(n, m)| (n.as_str(), m))
    }

    /// The packages of the messages.
    pub fn packages(&self) -> BTreeSet<String> {
        (self.iter())
            .map(|(full, _)| package_of(full).to_string())
            .collect()
    }

    /// Every message that `named` names, declared (empty) if it is not yet:
    /// a type that a word names is one that is.
    fn declare_named(&mut self) {
        let named: Vec<String> = (self.messages.iter())
            .flat_map(|(_, m)| m.named().cloned())
            .filter(|name| !angzarrs(name))
            .collect();
        for name in named {
            self.message(&name);
        }
    }

    /// The file `name` is declared in: its package's, a marker its package's
    /// markers', a message of angzarr's its own.
    fn file(&self, name: &str) -> String {
        if angzarrs(name) {
            return "io/angzarr/v1/types.proto".to_string();
        }
        let package = package_of(name);
        match self.get(name).is_some_and(|m| m.component.is_some()) {
            true => format!("{package}.markers.proto"),
            false => format!("{package}.proto"),
        }
    }

    /// The files generated: each its path and its text.
    pub fn files(&self) -> BTreeMap<String, String> {
        let mut declared = self.clone();
        declared.declare_named();
        let mut bodies: BTreeMap<String, (String, BTreeSet<String>)> = BTreeMap::new();
        for (full, m) in &declared.messages {
            let (body, imports) = bodies.entry(declared.file(full)).or_default();
            body.push_str(&message(full.rsplit_once('.').expect("a full name").1, m));
            imports.extend(m.named().map(|name| declared.file(name)));
            if m.fields.iter().any(|f| angzarrs(&f.ty)) {
                imports.insert("io/angzarr/v1/types.proto".to_string());
            }
            if m.fields.iter().any(|f| f.ty == "google.protobuf.Any") {
                imports.insert("google/protobuf/any.proto".to_string());
            }
        }
        (bodies.into_iter())
            .map(|(path, (body, mut imports))| {
                imports.remove(&path);
                imports.insert("io/angzarr/v1/options.proto".to_string());
                let imports: String = (imports.iter())
                    .map(|file| format!("import \"{file}\";\n"))
                    .collect();
                let package = path.trim_end_matches(".proto").trim_end_matches(".markers");
                let head = format!("syntax = \"proto3\";\npackage {package};\n{imports}\n");
                (path, head + &body)
            })
            .collect()
    }

    /// The paths of `files` that are generated, not only imported.
    pub fn generated<'a>(&self, files: &'a BTreeMap<String, String>) -> Vec<&'a str> {
        (files.keys())
            .map(String::as_str)
            .filter(|path| !self.elsewhere.contains(path.trim_end_matches(".proto")))
            .collect()
    }
}

/// protoc's descriptor set for `files` (path, text), with angzarr's options
/// importable: the spec's own protos first, then angzarr-proto's. They are
/// written to a [`TestDir`] of their own, removed when compiled.
pub fn compile(files: &BTreeMap<String, String>) -> Vec<u8> {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-spec"));
    let protos = dir.join("protos");
    crate::common::create_dir_all(&protos).expect("a scratch directory");
    for (path, text) in files {
        crate::common::write(protos.join(path), text).expect("a proto written");
    }
    // The real filesystem over the test's directory: protoc reads it.
    let fs = file_system::Os::new(os::host(), &dir).expect("the real filesystem");
    let angzarr = angzarr_proto::protos::write_include_dir(&fs, &dir.join("angzarr"))
        .expect("angzarr's protos");
    let spec = angzarr_project::proto_dir();
    let out = dir.join("set.bin");
    let protoc = std::env::var("PROTOC").unwrap_or_else(|_| "protoc".to_string());
    let status = Command::new(protoc)
        .arg("--include_imports")
        .arg(format!("--descriptor_set_out={}", out.display()))
        .arg(format!("-I{}", protos.display()))
        .arg(format!("-I{}", spec.display()))
        .arg(format!("-I{}", angzarr.display()))
        .args(files.keys())
        .status()
        .expect("protoc on PATH");
    assert!(status.success(), "protoc failed on {files:#?}");
    crate::common::read(&out).expect("the descriptor set")
}
