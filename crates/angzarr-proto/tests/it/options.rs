//! angzarr's custom options, readable from descriptors: prost does not
//! generate `extend` declarations, so a code generator reads option values
//! off the raw descriptor bytes, decoding each payload with the generated
//! message (`ComponentOptions`, `CommandOptions`, `FactOptions`,
//! `EventConsumer`, `ReasonOptions`) or as the scalar it is
//! (`commutes_with`, a repeated string; `root`, a bool on a field). The
//! extensions are numbered from 50100 (decision 14.100): 50100 to 50105
//! here, 50107 to 50111 the codegen's own, and `root` 50112 (decision
//! 14.150). A refusal carries no status:
//! it is an OK answer (decision 14.124), and an event names the events it
//! commutes with (decision 14.122).

use std::path::{Path, PathBuf};
use std::process::Command;

use angzarr_proto::v1::ConflictMode;
use file_system::Fs;
use prost::Message;
use prost_types::field_descriptor_proto::Type;
use prost_types::FileDescriptorSet;

fn proto_root() -> PathBuf {
    PathBuf::from(env!("ANGZARR_PROTO_ROOT"))
}

/// `file` (under the proto root) compiled alone by protoc.
fn compiled(file: &str, out: &str) -> FileDescriptorSet {
    let out = Path::new(env!("CARGO_TARGET_TMPDIR")).join(out);
    let protoc = std::env::var("PROTOC").unwrap_or_else(|_| "protoc".into());
    let status = Command::new(protoc)
        .arg(format!("-I{}", proto_root().display()))
        .arg(format!("--descriptor_set_out={}", out.display()))
        .arg(file)
        .status()
        .expect("run protoc");
    assert!(status.success(), "protoc failed on {file}");
    FileDescriptorSet::decode(&*crate::real().read(&out).expect("read descriptor set"))
        .expect("decode descriptor set")
}

#[test]
fn the_extensions_are_numbered_from_50100() {
    let options = compiled("io/angzarr/v1/options.proto", "options.binpb");
    let reasons = compiled("io/angzarr/v1/reasons.proto", "reasons_ext.binpb");
    let found: Vec<(String, i32, String, Type, String)> = [&options, &reasons]
        .iter()
        .flat_map(|set| set.file[0].extension.iter())
        .map(|e| {
            (
                e.name().to_string(),
                e.number(),
                e.extendee().to_string(),
                e.r#type(),
                e.type_name().to_string(),
            )
        })
        .collect();
    let message = ".google.protobuf.MessageOptions";
    let expected = [
        (
            "component",
            50100,
            message,
            Type::Message,
            ".io.angzarr.v1.ComponentOptions",
        ),
        (
            "command",
            50101,
            message,
            Type::Message,
            ".io.angzarr.v1.CommandOptions",
        ),
        (
            "fact",
            50102,
            message,
            Type::Message,
            ".io.angzarr.v1.FactOptions",
        ),
        (
            "event",
            50103,
            message,
            Type::Message,
            ".io.angzarr.v1.EventConsumer",
        ),
        ("commutes_with", 50104, message, Type::String, ""),
        // A command's or fact's field naming its stream (decision 14.150),
        // after the codegen's own 50107 to 50111.
        (
            "root",
            50112,
            ".google.protobuf.FieldOptions",
            Type::Bool,
            "",
        ),
        // A fact's fields that say which fact it is, for its derived id.
        (
            "id_part",
            50113,
            ".google.protobuf.FieldOptions",
            Type::Bool,
            "",
        ),
        (
            "reason",
            50105,
            ".google.protobuf.EnumValueOptions",
            Type::Message,
            ".io.angzarr.v1.ReasonOptions",
        ),
    ]
    .map(|(n, num, ext, t, ty)| (n.to_string(), num, ext.to_string(), t, ty.to_string()));
    assert_eq!(found, expected);
}

/// Decision 14.122: a command names how a stale expected sequence is
/// judged, its zero being STRICT, so a command that names nothing is strict.
#[test]
fn a_conflict_mode_is_strict_by_default_aggregate_handles_or_commutative() {
    let values: Vec<(i32, &str)> = (0..=3)
        .filter_map(|n| ConflictMode::try_from(n).ok().map(|m| (n, m.as_str_name())))
        .collect();
    assert_eq!(
        values,
        [
            (0, "CONFLICT_MODE_UNSPECIFIED"),
            (1, "CONFLICT_MODE_AGGREGATE_HANDLES"),
            (2, "CONFLICT_MODE_COMMUTATIVE"),
        ]
    );
}
