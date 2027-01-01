//! Every name that the generated Python makes of a proto's: a class, a field, an enum
//! value, a method, an argument and a module, each made here and nowhere else, and the
//! refusal of those that no convention makes one of ([`refuse`]).
//!
//! A name is the proto's own. One that Python has a use for, as a word of its own or
//! as what the generated modules read, gets a trailing underscore, as Python's style
//! guide has it. A module has the name that protoc gives it.

use std::collections::BTreeSet;

use prost_reflect::{EnumDescriptor, FieldDescriptor, MessageDescriptor};

use crate::common::{enum_name, message_name, snake, wire_name};
use crate::error::{CodegenError, UseError};
use crate::model::{Component, Input};

use super::logic::{logic_name, methods, named_types};
use super::project::proto_files;
use super::{Types, Unit, domain, reached};

/// Python's own words, which are no names.
const KEYWORDS: &[&str] = &[
    "False", "None", "True", "and", "as", "assert", "async", "await", "break", "class", "continue",
    "def", "del", "elif", "else", "except", "finally", "for", "from", "global", "if", "import",
    "in", "is", "lambda", "nonlocal", "not", "or", "pass", "raise", "return", "try", "while",
    "with", "yield",
];
/// What the modules that hold or import the plain types read by its bare name.
const BESIDE_TYPES: &[&str] = &[
    "ABC",
    "NotImplementedError",
    "abstractmethod",
    "annotations",
    "bool",
    "bytes",
    "classmethod",
    "dataclass",
    "dataclasses",
    "dict",
    "enum",
    "float",
    "getattr",
    "int",
    "isinstance",
    "list",
    "object",
    "str",
    "tuple",
    "type",
];
/// What the modules that import the logic's interface read by its bare name besides.
const BESIDE_LOGIC: &[&str] = &[
    "ComponentHost",
    "Exception",
    "UUID",
    "ValueError",
    "configure_logging",
    "host",
    "importlib",
    "inspect",
    "resolve_socket_path",
    "run",
    "run_child",
    "run_in_pod",
    "vars",
];
/// What `main.py`'s functions read beside their arguments.
const BESIDE_ARGUMENTS: &[&str] = &[
    "configure_logging",
    "host",
    "name",
    "resolve_socket_path",
    "run_child",
];
/// The names of protobuf's own on a message's class that the generated Python or the
/// client calls: a field of one takes its place.
const PROTOBUFS: &[&str] = &[
    "CopyFrom",
    "DESCRIPTOR",
    "HasField",
    "ParseFromString",
    "SerializeToString",
];
/// The generated modules beside the folders of the message types.
const BESIDE_FOLDERS: [&str; 6] = ["_descriptor", "_log", "_version", "domain", "logic", "main"];

/// `name`, an underscore after it where it is a keyword or one of `used`.
fn free(name: &str, used: &[&str]) -> String {
    match KEYWORDS.contains(&name) || used.contains(&name) {
        true => format!("{name}_"),
        false => name.to_string(),
    }
}

/// The class of a message's plain type.
pub(super) fn class(message: &MessageDescriptor) -> String {
    free(&message_name(message), BESIDE_TYPES)
}

/// The class of an enum's plain type.
pub(super) fn enum_class(e: &EnumDescriptor) -> String {
    free(&enum_name(e), BESIDE_TYPES)
}

/// The class that `types` have for `message` in the module that declares it: its own name,
/// after its package's where another of the project has that too (`ShopV1Opened`).
pub(super) fn declared_class(types: &Types, message: &MessageDescriptor) -> String {
    types.apart(class(message), message.package_name())
}

/// The class of an enum's plain type in the module that declares it, as
/// [`declared_class`].
pub(super) fn declared_enum(types: &Types, e: &EnumDescriptor) -> String {
    types.apart(enum_class(e), e.package_name())
}

/// The class of the interface of the component named `component`.
pub(super) fn interface(component: &str) -> String {
    free(component, &[BESIDE_TYPES, BESIDE_LOGIC].concat())
}

/// The name that the modules of the project of `unit` have for `name`, one of the angzarr
/// library's or Python's `UUID`: its own, but where a message, an enum, a choice or the
/// component has that, which keeps it. Then it is `AngzarrSkip`, `angzarr_alarm` or
/// `PythonUUID`.
pub(super) fn given(unit: &Unit, name: &str) -> String {
    if !declared(unit).iter().any(|(_, theirs)| theirs == name) {
        return name.to_string();
    }
    match name {
        "UUID" => "PythonUUID".to_string(),
        _ if name.starts_with(char::is_uppercase) => format!("Angzarr{name}"),
        _ => format!("angzarr_{name}"),
    }
}

/// Every class that the modules of the project of `unit` have of its protos, each with
/// what it is of: its messages, enums and choices, its interface and the class of that.
fn declared(unit: &Unit) -> Vec<(String, String)> {
    let marker = unit.component.marker.full_name();
    let logic = [logic_name(unit), super::logic::default_class(unit)];
    let mut declared = classes(unit);
    declared.extend(logic.map(|class| (marker.to_string(), class)));
    declared
}

/// The classes of `domain.py`: its messages, enums and choices, each with what it is of.
fn classes(unit: &Unit) -> Vec<(String, String)> {
    let (messages, enums) = reached(unit);
    (messages.iter())
        .map(|m| (m.full_name().to_string(), class(m)))
        .chain((enums.iter()).map(|e| (e.full_name().to_string(), enum_class(e))))
        .chain((domain::choices(unit).into_iter()).map(|choice| (choice.of, choice.name)))
        .collect()
}

/// The module of the component `component` of an application, and its folder below `_gen`.
pub(super) fn part_module(component: &Component) -> String {
    free(&snake(&component.name), &["pod"])
}

/// The method of an aggregate's client that sends `message`.
pub(super) fn client_method(message: &MessageDescriptor) -> String {
    free(&snake(message.name()), &["close", "connect", "read_stream"])
}

/// Whether `name` is a word of Python's own.
pub(super) fn is_a_word(name: &str) -> bool {
    KEYWORDS.contains(&name)
}

/// Refuses two of the components of an application, `units`, of one module.
pub(super) fn refuse_parts(units: &[Unit]) -> Result<(), CodegenError> {
    let marker = |unit: &Unit| unit.component.marker.full_name().to_string();
    distinct((units.iter()).map(|unit| (marker(unit), unit.place.logic.clone())))
}

/// Refuses two of the types of an application that one name is left for, each after its
/// package's name.
pub(super) fn refuse_declared(
    types: &Types,
    messages: &[MessageDescriptor],
    enums: &[EnumDescriptor],
) -> Result<(), CodegenError> {
    let messages = (messages.iter()).map(|m| (m.full_name().to_string(), declared_class(types, m)));
    let enums = enums
        .iter()
        .map(|e| (e.full_name().to_string(), declared_enum(types, e)));
    distinct(messages.chain(enums))
}

/// The argument of `main.py`'s functions for the logic of `interface`.
pub(super) fn argument(interface: &str) -> String {
    free(&snake(interface), BESIDE_ARGUMENTS)
}

/// The method for `message`, `prefix` before it (`apply_`).
pub(super) fn method(prefix: &str, message: &MessageDescriptor) -> String {
    let name = format!("{prefix}{}", snake(message.name()));
    free(&name, &["abstractmethod"])
}

/// The method that answers with a reactor's verdict on `act`, a method's name.
pub(super) fn verdict(act: &str) -> String {
    format!("{act}_verdict")
}

/// The name of the choice of the events that `component` may record of `input`, where
/// there are several, as Rust has it.
pub(super) fn emits(component: &Component, input: &Input) -> String {
    crate::common::emits_name(component, input)
}

/// The name of the choice of the refusals that `command` names, where there are several, as
/// Rust has it.
pub(super) fn refuses(command: &MessageDescriptor) -> String {
    crate::common::refusal_choice_name(command)
}

/// The member of an enum's class for its value `value`: `MOVE_ACTION_HIT` of
/// `MoveAction` as `HIT`. The whole name, as protoc has it, where the rest is none by
/// itself (`KIND_2`).
pub(super) fn member(e: &EnumDescriptor, value: &str) -> String {
    let short = wire_name(e, value);
    match is_name(short) {
        true => free(short, &["mro"]),
        false => value.to_string(),
    }
}

/// Whether `name` is one in Python, and none that Python reads a meaning of its own in,
/// as it does in one that opens with an underscore.
fn is_name(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_alphabetic())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The fields of `message`'s plain type among `types`, each with its name:
/// what the class has or reads itself is none of theirs.
pub(super) fn fields(types: &Types, message: &MessageDescriptor) -> Vec<(FieldDescriptor, String)> {
    let mut used = vec!["classmethod".to_string()];
    used.extend(commands(types, message).into_iter().map(|(_, from)| from));
    if is_refusal(types, message) {
        used.extend(["args".to_string(), "key".to_string()]);
    }
    used.extend(message.fields().filter_map(|f| domain::read(types, &f)));
    let used: Vec<&str> = used.iter().map(String::as_str).collect();
    (message.fields())
        .map(|f| {
            let name = free(f.name(), &used);
            (f, name)
        })
        .collect()
}

/// Whether `message` is one of `messages`: by its name, as a component has its own reading
/// of the protos.
pub(super) fn has(messages: &[MessageDescriptor], message: &MessageDescriptor) -> bool {
    (messages.iter()).any(|m| m.full_name() == message.full_name())
}

/// Whether an aggregate of `types` refuses a command with `message`, whose class has a
/// diagnostic key and args then.
pub(super) fn is_refusal(types: &Types, message: &MessageDescriptor) -> bool {
    (types.inputs.iter()).any(|input| has(&input.refuses, message))
}

/// The commands of the aggregates of `types` that emit `event`, each with the class method that
/// makes one of it: `from_command`, or, of several, one by each command's name.
pub(super) fn commands(
    types: &Types,
    event: &MessageDescriptor,
) -> Vec<(MessageDescriptor, String)> {
    let emitting = (types.inputs.iter()).filter(|input| has(&input.emits, event));
    let emitting: Vec<_> = emitting.map(|input| input.message.clone()).collect();
    let alone = emitting.len() == 1;
    (emitting.into_iter())
        .map(|command| {
            let name = match alone {
                true => "command".to_string(),
                false => snake(&message_name(&command)),
            };
            (command, format!("from_{name}"))
        })
        .collect()
}

/// The first of `name`, `name_` and so on that is none of `fields`: the name of an
/// argument that no caller says.
pub(super) fn beside(name: &str, fields: &[(FieldDescriptor, String)]) -> String {
    let mut name = name.to_string();
    while fields.iter().any(|(_, field)| *field == name) {
        name.push('_');
    }
    name
}

/// The module that protoc writes of the proto file `file`, by its parts under `_gen`:
/// `io/my-shop.proto` as `["io", "my_shop_pb2"]`, and each dot a folder's.
pub(super) fn file_module(file: &str) -> Vec<String> {
    let stem = file.strip_suffix(".proto").unwrap_or(file);
    format!("{}_pb2", stem.replace('-', "_"))
        .split(['/', '.'])
        .map(str::to_string)
        .collect()
}

/// A message's pb2 module under `_gen`, by its parts.
pub(super) fn pb2_module(message: &MessageDescriptor) -> Vec<String> {
    file_module(message.parent_file().name())
}

/// The folder of a message's pb2 module, by its parts under `_gen`.
pub(super) fn folder(message: &MessageDescriptor) -> Vec<String> {
    let mut parts = pb2_module(message);
    parts.pop();
    parts
}

/// The name that a module has within the one that imports it: its whole path, as two
/// packages may each have a file of one name, and as protoc writes it, so that no two
/// paths have one.
pub(super) fn module_alias(module: &[String]) -> String {
    let path: Vec<String> = module.iter().map(|part| part.replace('_', "__")).collect();
    format!("_{}", path.join("_dot_"))
}

/// The attribute `name` of `of`, by `getattr` where no dot can say it.
pub(super) fn attribute(of: &str, name: &str) -> String {
    match KEYWORDS.contains(&name) {
        true => format!("getattr({of}, {name:?})"),
        false => format!("{of}.{name}"),
    }
}

/// The argument `name` of a call, `value`, however the name reads.
pub(super) fn keyword(name: &str, value: &str) -> String {
    match KEYWORDS.contains(&name) {
        true => format!("**{{{name:?}: {value}}}"),
        false => format!("{name}={value}"),
    }
}

/// The relative import of `module` (its parts under `_gen`) from a module
/// of the package `from` (its parts under `_gen`): the `from` clause and the
/// name imported, `(".", "x_pb2")` beside it, `("..", "domain")` from one
/// package down.
pub(super) fn relative(from: &[String], module: &[String]) -> (String, String) {
    let (parent, leaf) = module.split_at(module.len().saturating_sub(1));
    let common = from.iter().zip(parent).take_while(|(a, b)| a == b).count();
    let dots = ".".repeat(from.len() - common + 1);
    (
        format!("{dots}{}", parent[common..].join(".")),
        leaf.first().cloned().unwrap_or_default(),
    )
}

/// The relative path of `module` from a module of the package `from` (each
/// by its parts under `_gen`), to import a name from it: `..logic`.
fn relative_module(from: &[String], module: &[String]) -> String {
    let (clause, leaf) = relative(from, module);
    if clause.ends_with('.') {
        format!("{clause}{leaf}")
    } else {
        format!("{clause}.{leaf}")
    }
}

/// The call that imports `module`, whose path no import statement can say; none where
/// one can.
pub(super) fn by_call(from: &[String], module: &[String]) -> Option<String> {
    let path = relative_module(from, module);
    let worded = path.split('.').any(|part| KEYWORDS.contains(&part));
    worded.then(|| format!("importlib.import_module({path:?}, __package__)"))
}

/// The line that imports `module` as `alias` into a module of the package `from`.
pub(super) fn import_as(from: &[String], module: &[String], alias: &str) -> String {
    let (parent, leaf) = relative(from, module);
    match by_call(from, module) {
        Some(call) => format!("{alias} = {call}\n"),
        None => format!("from {parent} import {leaf} as {alias}\n"),
    }
}

/// The line that imports `name` of `module`, one of the generator's own, into a module of
/// the package `from`.
pub(super) fn import_line(from: &[String], module: &[String], name: &str) -> String {
    format!("from {} import {name}\n", relative_module(from, module))
}

/// The lines that import `name` of `module` into a module of the package `from`.
pub(super) fn import_of(from: &[String], module: &[String], name: &str) -> String {
    match by_call(from, module) {
        Some(call) => format!("{name} = {call}.{name}\n"),
        None => format!(
            "from {} import (\n    {name},\n)\n",
            relative_module(from, module)
        ),
    }
}

/// Refuses what `units` name that has no name in Python, or one name with another: no
/// convention says which of the two keeps it, so the author does.
pub(super) fn refuse(units: &[Unit]) -> Result<(), CodegenError> {
    modules(units)?;
    for unit in units {
        types(unit)?;
        members(unit)?;
        let of = |m: &super::logic::Method| (m.of.clone(), m.name.clone());
        distinct(methods(unit).iter().map(of))?;
        interfaces(unit)?;
    }
    Ok(())
}

/// Refuses a proto file whose module no import can say, and two of one module, or in a
/// folder of the name of a generated one.
fn modules(units: &[Unit]) -> Result<(), CodegenError> {
    let protos = proto_files(units);
    let files: Vec<(String, Vec<String>)> = (protos.iter())
        .map(|file| (file.name().to_string(), file_module(file.name())))
        .collect();
    for (file, module) in &files {
        if let Some(part) = module.iter().find(|part| !is_name(part)) {
            return Err(invalid(file, part));
        }
    }
    // protoc writes `from import.x_pb2 import *` of a public import, whatever it says.
    for file in protos.iter().flat_map(|file| file.public_dependencies()) {
        let module = file_module(file.name());
        if let Some(part) = module.iter().find(|part| KEYWORDS.contains(&part.as_str())) {
            return Err(invalid(file.name(), part));
        }
    }
    // In an application protoc's modules have a folder of their own.
    let apart = units.iter().any(|unit| unit.place.home.is_some());
    if apart {
        let modules = files.into_iter();
        return distinct(modules.map(|(file, module)| (file, module.join("."))));
    }
    let generated = BESIDE_FOLDERS.map(|name| (format!("_gen/{name}.py"), name.to_string()));
    let folders = (files.iter())
        .filter(|(_, module)| module.len() > 1)
        .map(|(file, module)| (file, &module[0]));
    for (file, folder) in folders {
        if let Some((path, _)) = generated.iter().find(|(_, name)| name == folder) {
            return Err(taken(folder, path, file));
        }
    }
    distinct((files.into_iter()).map(|(file, module)| (file, module.join("."))))
}

/// Refuses a type that `unit` reaches whose name Python cannot say, and one of the name of
/// another, or of what the library gives beside it: one module declares them all.
fn types(unit: &Unit) -> Result<(), CodegenError> {
    let (messages, enums) = reached(unit);
    let declared: Vec<(&str, &str)> = (messages.iter().chain([&unit.component.marker]))
        .map(|m| (m.full_name(), m.package_name()))
        .chain(enums.iter().map(|e| (e.full_name(), e.package_name())))
        .collect();
    for (full, package) in declared {
        let path = full.strip_prefix(package).unwrap_or(full);
        let mut parts = path.split('.').filter(|part| !part.is_empty());
        if let Some(part) = parts.find(|part| !is_name(part) || PROTOBUFS.contains(part)) {
            return Err(invalid(full, part));
        }
    }
    let library = domain::library(unit).into_iter();
    let library = library.map(|name| (format!("angzarr.router.{name}"), given(unit, name)));
    distinct(classes(unit).into_iter().chain(library))
}

/// Refuses a field or an enum's value of the types that `unit` reaches whose name Python
/// cannot say, and two of one class of one name.
fn members(unit: &Unit) -> Result<(), CodegenError> {
    let (messages, enums) = reached(unit);
    for message in &messages {
        let fields = fields(&unit.types, message);
        let unsaid = |f: &&(FieldDescriptor, String)| {
            !is_name(f.0.name()) || PROTOBUFS.contains(&f.0.name())
        };
        if let Some((field, _)) = fields.iter().find(unsaid) {
            return Err(invalid(field.full_name(), field.name()));
        }
        distinct((fields.into_iter()).map(|(f, name)| (f.full_name().to_string(), name)))?;
    }
    for e in &enums {
        let values = e
            .values()
            .map(|v| (v.full_name().to_string(), member(e, v.name())));
        let values: Vec<(String, String)> = values.collect();
        let unsaid =
            |(_, name): &&(String, String)| !is_name(name) || PROTOBUFS.contains(&name.as_str());
        if let Some((value, name)) = values.iter().find(unsaid) {
            return Err(invalid(value, name));
        }
        distinct(values)?;
    }
    Ok(())
}

/// Refuses a component whose interface, or the class that implements it, has the name of
/// a type that its methods take or return: the module that declares it imports that type.
fn interfaces(unit: &Unit) -> Result<(), CodegenError> {
    let marker = unit.component.marker.full_name();
    let interface = logic_name(unit);
    let own = [super::logic::default_class(unit), interface];
    let named = named_types(unit, &methods(unit));
    let (messages, _) = reached(unit);
    let mut both = (messages.iter()).filter(|m| named.contains(&class(m)));
    match both.find(|m| own.contains(&class(m))) {
        Some(message) => Err(taken(&class(message), marker, message.full_name())),
        None => Ok(()),
    }
}

/// Refuses two of `names`, each what is declared and its name in Python, of one name.
fn distinct(names: impl IntoIterator<Item = (String, String)>) -> Result<(), CodegenError> {
    let mut known: Vec<(String, String)> = Vec::new();
    for (declared, name) in names {
        if let Some((first, _)) = known.iter().find(|(_, other)| *other == name) {
            return Err(taken(&name, first, &declared));
        }
        known.push((declared, name));
    }
    Ok(())
}

fn taken(name: &str, first: &str, second: &str) -> CodegenError {
    CodegenError::Use(UseError::PythonNameTaken {
        name: name.to_string(),
        first: first.to_string(),
        second: second.to_string(),
    })
}

fn invalid(declared: &str, name: &str) -> CodegenError {
    CodegenError::Use(UseError::PythonNameUnusable {
        declared: declared.to_string(),
        name: name.to_string(),
    })
}

/// What a typed refusal's diagnostic calls otherwise than its class does, by the class's
/// name: a field by the proto's, and an enum's member by its value's name on the wire.
pub(super) fn renamed(types: &Types, refusal: &MessageDescriptor) -> Vec<(String, String)> {
    let mut names = Vec::new();
    for (field, name) in fields(types, refusal) {
        if name != field.name() {
            names.push((name, field.name().to_string()));
        }
        let prost_reflect::Kind::Enum(e) = field.kind() else {
            continue;
        };
        for value in e.values() {
            let member = member(&e, value.name());
            let wire = wire_name(&e, value.name());
            let entry = (
                format!("{}.{member}", declared_enum(types, &e)),
                wire.to_string(),
            );
            if member != wire && !names.contains(&entry) {
                names.push(entry);
            }
        }
    }
    names
}

/// Every module that `unit`'s dispatch reads a class of.
pub(super) fn imported(unit: &Unit) -> BTreeSet<Vec<String>> {
    let (messages, _) = reached(unit);
    (messages.iter())
        .filter(|m| !super::is_the_clients(m))
        .map(pb2_module)
        .collect()
}
