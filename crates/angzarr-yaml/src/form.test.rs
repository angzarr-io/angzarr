use std::path::Path;

use file_system::{Fs, Perms, Rooted};
use migrate::{MigrateError, Registry, Unstamped};
use migrate_files::{backup_path, load, FilesError, Found, Layout, Loader};
use serde::Deserialize;

use super::Yaml;

#[derive(Deserialize, Clone, PartialEq, Debug)]
struct ConfigV1 {
    schema_version: u32,
    a: i64,
}

#[derive(Deserialize, Clone, PartialEq, Debug)]
struct ConfigV2 {
    schema_version: u32,
    b: i64,
    tags: Vec<String>,
}

impl From<ConfigV1> for ConfigV2 {
    fn from(old: ConfigV1) -> ConfigV2 {
        ConfigV2 {
            schema_version: 2,
            b: old.a,
            tags: vec!["migrated".into()],
        }
    }
}

fn registry() -> Registry<ConfigV2> {
    Registry::builder(1, 2)
        .forward::<ConfigV1, ConfigV2>(1)
        .build()
        .unwrap()
}

fn layout() -> Layout<Yaml> {
    Layout::new(Yaml).at::<ConfigV1>(1).at::<ConfigV2>(2)
}

fn put(fs: &Rooted, path: &str, text: &str) {
    fs.write_atomic(
        Path::new(path),
        text.as_bytes(),
        Perms::Exact(os::Mode::PRIVATE_FILE),
    )
    .unwrap();
}

fn probe(text: &str) -> Result<Found, FilesError> {
    Yaml.probe(text, "schema_version")
}

#[test]
fn a_yaml_file_loads_as_its_versions_object_and_migrates_in_memory() {
    let fs = Rooted::temp().unwrap();
    let text = "# kept\nschema_version: 1\na: 5\n";
    put(&fs, "/c.yaml", text);
    let loaded = load(&fs, Path::new("/c.yaml"), &layout(), &registry()).unwrap();
    assert_eq!(loaded.migrated.applied, [1]);
    assert_eq!(
        loaded.object(),
        &ConfigV2 {
            schema_version: 2,
            b: 5,
            tags: vec!["migrated".into()]
        }
    );
    assert_eq!(fs.read_to_string(Path::new("/c.yaml")).unwrap(), text);
    assert!(!fs.exists(&backup_path(Path::new("/c.yaml"), 1)).unwrap());
}

#[test]
fn a_current_yaml_file_loads_with_no_step() {
    let fs = Rooted::temp().unwrap();
    put(&fs, "/c.yaml", "schema_version: 2\nb: 1\ntags: [x]\n");
    let loaded = load(&fs, Path::new("/c.yaml"), &layout(), &registry()).unwrap();
    assert!(!loaded.migrated.changed());
    assert_eq!(loaded.object().tags, ["x"]);
}

#[test]
fn an_unstamped_yaml_file_is_refused_unless_the_layout_names_its_version() {
    let fs = Rooted::temp().unwrap();
    put(&fs, "/c.yaml", "a: 5\n");
    let refused = load(&fs, Path::new("/c.yaml"), &layout(), &registry()).unwrap_err();
    assert!(matches!(
        refused,
        FilesError::Migrate {
            cause: MigrateError::NoVersion { .. },
            ..
        }
    ));
    let older = layout().unstamped(Unstamped::As(1));
    // a: 5 with no stamp reads as version 1, whose type wants its stamp.
    let loaded = load(&fs, Path::new("/c.yaml"), &older, &registry());
    assert!(matches!(loaded, Err(FilesError::Parse { .. })));
    put(&fs, "/d.yaml", "schema_version: 1\na: 5\n");
    assert!(load(&fs, Path::new("/d.yaml"), &older, &registry()).is_ok());
}

#[test]
fn the_probe_reads_the_stamp_as_text_and_each_other_shape_by_kind() {
    assert_eq!(probe("schema_version: 7\n"), Ok(Found::Text("7".into())));
    assert_eq!(probe("a: 1\n"), Ok(Found::Absent));
    assert_eq!(probe(""), Ok(Found::Absent), "an empty document");
    assert_eq!(probe("# only a comment\n"), Ok(Found::Absent));
    assert_eq!(probe("schema_version:\n"), Ok(Found::Other("null")));
    assert_eq!(probe("schema_version: [1]\n"), Ok(Found::Other("list")));
    assert_eq!(
        probe("schema_version:\n  a: 1\n"),
        Ok(Found::Other("mapping"))
    );
    assert_eq!(probe("- 1\n- 2\n"), Ok(Found::NotAMapping));
    assert_eq!(probe("just text\n"), Ok(Found::NotAMapping));
}

#[test]
fn text_that_is_not_yaml_is_a_parse_error_naming_the_format() {
    let Err(FilesError::Parse { format, .. }) = probe("a: [1\n") else {
        panic!("a malformed document is a parse error");
    };
    assert_eq!(format, "yaml");
    assert_eq!(Yaml.name(), "yaml");
}

#[test]
fn the_read_is_the_strict_decode() {
    // an unknown key is refused, as everywhere in this crate.
    let unknown = Yaml.read::<ConfigV1>("schema_version: 1\na: 5\nextra: 1\n");
    assert!(matches!(unknown, Err(FilesError::Parse { .. })));
    // a scalar the type does not take.
    let wrong = Yaml.read::<ConfigV1>("schema_version: 1\na: five\n");
    assert!(matches!(wrong, Err(FilesError::Parse { .. })));
    // an empty document is an empty mapping: a type with every field
    // defaulted takes it, one with a required field does not.
    #[derive(Deserialize, PartialEq, Debug)]
    struct Loose {
        #[serde(default)]
        a: Vec<String>,
    }
    assert_eq!(Yaml.read::<Loose>("").unwrap(), Loose { a: Vec::new() });
    assert!(Yaml.read::<ConfigV1>("").is_err());
}
