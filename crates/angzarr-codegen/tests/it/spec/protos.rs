//! The protos a scenario declares, written out and compiled: each aggregate
//! its own package (`buy-in` is `buyin`), each message with the options the
//! scenario gives it, compiled by protoc into the descriptor set the
//! generator reads, with angzarr's options importable.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::process::Command;

use test_dir::TestDir;

/// A component's `ComponentOptions`: its one name and the arm of its kind.
#[derive(Clone, Debug, Default)]
pub struct Component {
    /// `AGGREGATE`, `PROCESS_MANAGER`, `POLICY` or `PROJECTOR`.
    pub kind: String,
    /// `component_name`; none declares none.
    pub component_name: Option<String>,
    pub aggregate: Option<String>,
    pub output_aggregate: Option<String>,
    pub starting_types: Vec<String>,
    /// A policy's or process manager's `sends`.
    pub sends: Vec<String>,
    /// An aggregate's or process manager's declared `state`, by full name
    /// (decision 14.170); none declares none.
    pub state: Option<String>,
}

/// A command's `CommandOptions`, or a fact's `FactOptions`.
#[derive(Clone, Debug, Default)]
pub struct Input {
    pub component: String,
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

/// One message, with its options.
#[derive(Clone, Debug, Default)]
pub struct Message {
    pub component: Option<Component>,
    pub input: Option<Input>,
    /// Its `(event)` entries: the component, and the aggregate it names.
    pub events: Vec<(String, Option<String>)>,
    /// Its `(commutes_with)` entries, by full name.
    pub commutes_with: Vec<String>,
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
}

/// `field` as a proto declares it, without its `repeated` label inside a
/// oneof (where none is allowed).
fn field(f: &Field) -> String {
    let label = if f.repeated { "repeated " } else { "" };
    let root = if f.root {
        " [(io.angzarr.v1.root) = true]"
    } else {
        ""
    };
    format!("{label}{} {} = {}{root};", f.ty, f.name, f.number)
}

/// Every message a scenario declared, by full name.
#[derive(Clone, Debug, Default)]
pub struct Protos {
    pub messages: BTreeMap<String, Message>,
    /// Files of the protos' include path every package file imports (the
    /// framework's own, `io/angzarr/v1/types.proto`).
    pub imports: Vec<String>,
}

/// An aggregate's package: its name with no `-`.
pub fn package(aggregate: &str) -> String {
    aggregate.replace('-', "")
}

/// A type as a scenario names it, `buy-in.RecordFundsHeld`, by its full
/// proto name, `buyin.RecordFundsHeld`.
pub fn full(name: &str) -> String {
    match name.rsplit_once('.') {
        Some((aggregate, rest)) => format!("{}.{rest}", package(aggregate)),
        None => name.to_string(),
    }
}

fn list(items: &[String]) -> String {
    let quoted: Vec<String> = items.iter().map(|i| format!("\"{i}\"")).collect();
    format!("[{}]", quoted.join(", "))
}

fn component_option(c: &Component) -> String {
    let mut out = String::new();
    if let Some(name) = &c.component_name {
        let _ = writeln!(out, "    component_name: \"{name}\"");
    }
    let mut arm = String::new();
    for (key, value) in [
        ("aggregate", &c.aggregate),
        ("output_aggregate", &c.output_aggregate),
        ("state", &c.state),
    ] {
        if let Some(value) = value {
            let _ = write!(arm, " {key}: \"{value}\"");
        }
    }
    if !c.starting_types.is_empty() {
        let _ = write!(arm, " starting_types: {}", list(&c.starting_types));
    }
    if !c.sends.is_empty() {
        let _ = write!(arm, " sends: {}", list(&c.sends));
    }
    let _ = writeln!(out, "    {}: {{{arm} }}", c.kind.to_lowercase());
    format!("  option (io.angzarr.v1.component) = {{\n{out}  }};\n")
}

fn input_option(i: &Input) -> String {
    let mut out = format!("    component: \"{}\"\n", i.component);
    if !i.emits.is_empty() {
        let _ = writeln!(out, "    emits: {}", list(&i.emits));
    }
    if !i.refuses.is_empty() {
        let _ = writeln!(out, "    refuses: {}", list(&i.refuses));
    }
    if let Some(mode) = &i.conflict {
        let _ = writeln!(out, "    conflict: CONFLICT_MODE_{mode}");
    }
    let options: &[&str] = match (i.both, i.fact) {
        (true, _) => &["command", "fact"],
        (false, true) => &["fact"],
        (false, false) => &["command"],
    };
    options
        .iter()
        .map(|option| format!("  option (io.angzarr.v1.{option}) = {{\n{out}  }};\n"))
        .collect()
}

fn event_option((component, aggregate): &(String, Option<String>)) -> String {
    let domain = aggregate
        .as_ref()
        .map(|d| format!(" aggregate: \"{d}\""))
        .unwrap_or_default();
    format!("  option (io.angzarr.v1.event) = {{component: \"{component}\"{domain}}};\n")
}

fn message(name: &str, m: &Message) -> String {
    let mut out = format!("message {name} {{\n");
    for other in &m.commutes_with {
        let _ = writeln!(out, "  option (io.angzarr.v1.commutes_with) = \"{other}\";");
    }
    out += &m
        .component
        .as_ref()
        .map(component_option)
        .unwrap_or_default();
    out += &m.input.as_ref().map(input_option).unwrap_or_default();
    for event in &m.events {
        out += &event_option(event);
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

impl Protos {
    /// The message `name` (a full name), declared empty if it is not yet.
    pub fn message(&mut self, name: &str) -> &mut Message {
        self.messages.entry(name.to_string()).or_default()
    }

    /// Each package's file: its path and its text.
    pub fn files(&self) -> BTreeMap<String, String> {
        let mut files: BTreeMap<String, String> = BTreeMap::new();
        let imports: String = self
            .imports
            .iter()
            .map(|file| format!("import \"{file}\";\n"))
            .collect();
        let mut text = |full: &str, body: String| {
            let (package, _) = full.rsplit_once('.').expect("a full name");
            let file = files.entry(format!("{package}.proto")).or_insert_with(|| {
                format!("syntax = \"proto3\";\npackage {package};\nimport \"io/angzarr/v1/options.proto\";\n{imports}\n")
            });
            file.push_str(&body);
        };
        for (full, m) in &self.messages {
            text(
                full,
                message(full.rsplit_once('.').expect("a full name").1, m),
            );
        }
        files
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
