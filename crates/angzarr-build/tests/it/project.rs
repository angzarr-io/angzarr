//! Crates as a workspace has them, each a directory below one of the test's, and what
//! their build scripts generate, one handing its protos on to the next as Cargo does.

use std::path::{Path, PathBuf};

use angzarr_build::{BuildError, Crate, Generation, Out, Told};
use test_dir::TestDir;

use crate::disk;

/// The generator's own fixtures.
pub fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../angzarr-codegen/tests/fixtures")
}

pub struct Project {
    root: TestDir,
}

/// What a crate's build script made: its one file, and what it told Cargo.
pub struct Made {
    pub source: String,
    pub told: Told,
    name: String,
}

impl Made {
    /// The build scripts of the crates that depend on this one read these, of a
    /// crate whose `links` key is its name.
    pub fn handed(&self) -> Vec<(String, String)> {
        let links = self.name.replace('-', "_").to_uppercase();
        let told = self.told.iter();
        told.filter_map(|line| line.strip_prefix("cargo::metadata=")?.split_once('='))
            .map(|(key, value)| (format!("DEP_{links}_{key}"), value.to_string()))
            .collect()
    }

    /// The source, without its spacing.
    pub fn squashed(&self) -> String {
        self.source.split_whitespace().collect()
    }

    pub fn warnings(&self) -> Vec<&String> {
        let told = self.told.iter();
        told.filter(|line| line.starts_with("cargo:warning="))
            .collect()
    }

    /// Whether Cargo runs the build script again when `path` changes.
    pub fn reruns_on(&self, path: &Path) -> bool {
        let line = format!("cargo:rerun-if-changed={}", path.display());
        self.told.contains(&line)
    }
}

impl Project {
    pub fn new() -> Project {
        Project {
            root: TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-project")),
        }
    }

    pub fn path(&self, path: &str) -> PathBuf {
        self.root.join(path)
    }

    /// `text` in the file at `path`.
    pub fn put(&self, path: &str, text: &str) {
        let path = self.path(path);
        disk::create_dir_all(path.parent().unwrap()).unwrap();
        disk::write(path, text).unwrap();
    }

    /// The proto `import` of the package `package` in the crate `krate`: `body` after
    /// what every one begins with.
    pub fn proto(&self, krate: &str, import: &str, package: &str, body: &str) {
        let text = format!(
            "syntax = \"proto3\";\npackage {package};\n\
             import \"io/angzarr/v1/options.proto\";\n{body}\n"
        );
        self.put(&format!("{krate}/proto/{import}"), &text);
    }

    /// The generator's fixtures `imports` as the crate `krate`'s own protos.
    pub fn fixtures(&self, krate: &str, imports: &[&str]) {
        for import in imports {
            let text = disk::read_to_string(fixtures().join(import)).unwrap();
            self.put(&format!("{krate}/proto/{import}"), &text);
        }
    }

    /// What the build script of the crate `krate` makes, its dependencies being
    /// `dependencies`.
    pub fn build(
        &self,
        krate: &str,
        generation: Generation,
        dependencies: &[&Made],
    ) -> Result<Made, BuildError> {
        let fs = file_system::Os::new(os::host(), &self.root).unwrap();
        let out = self.path(&format!("target/{krate}"));
        disk::create_dir_all(&out).unwrap();
        let handed: Vec<_> = dependencies.iter().flat_map(|made| made.handed()).collect();
        let told = generation.generate_into(
            &Out {
                fs: &fs,
                dir: &out,
                protoc: Path::new("protoc"),
            },
            &Crate {
                dir: &self.path(krate),
                name: krate,
                version: "1.2.3",
                links: true,
                handed: &handed,
            },
        )?;
        Ok(Made {
            source: disk::read_to_string(out.join("angzarr.rs")).unwrap(),
            told,
            name: krate.to_string(),
        })
    }

    /// [`Project::build`] of a crate that builds as every crate does by default.
    pub fn generate(&self, krate: &str, dependencies: &[&Made]) -> Made {
        let made = self.build(krate, Generation::new(), dependencies);
        made.unwrap_or_else(|refused| panic!("{krate}: {refused:?}"))
    }

    /// Why that build is refused.
    pub fn refusal(&self, krate: &str, dependencies: &[&Made]) -> BuildError {
        let made = self.build(krate, Generation::new(), dependencies);
        made.map(|_| ()).expect_err(krate)
    }
}

/// An aggregate `Order` that takes `Place` and records `Placed`, whose fields are
/// `fields`, beside `more`.
pub fn order(fields: &str, more: &str) -> String {
    format!(
        r#"
        message Order {{
          option (io.angzarr.v1.component) = {{
            component_name: "order"
            aggregate: {{aggregate: "order"}}
          }};
          message Takes {{ Place place = 1; }}
        }}
        message Place {{
          option (io.angzarr.v1.command) = {{}};
          message Emits {{ Placed placed = 1; }}
        }}
        message Placed {{ {fields} }}
        {more}"#
    )
}
