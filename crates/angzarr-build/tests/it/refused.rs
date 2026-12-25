//! A refused declaration leaves every generated file as it was (C-2140): the
//! build stops before it writes any, for the mistaken component and for the
//! others alike, so an application is never half one generation and half
//! another.

use std::collections::BTreeMap;
use std::path::Path;

use angzarr_build::{BuildError, Includes, Out, app_into};
use angzarr_codegen::{CodegenError, MarkupError};

use test_dir::TestDir;

use crate::disk;

const PROTOS: &[&str] = &[
    "buyin/v1/wallet.proto",
    "buyin/v1/buy_in.proto",
    "buyin/v1/policies.proto",
];

const CONFIG: &str = "\
schema_version: 7
component:
  - name: wallet
    kind: aggregate
    language: rust
  - name: table
    kind: aggregate
    language: rust
  - name: policy-wallet-table
    kind: policy
    language: rust
";

/// An application of the buy-in's protos, its own copy: `root/proto`, its
/// config, and `root/out`, where its layer is generated.
struct Application {
    root: TestDir,
}

impl Application {
    fn new() -> Application {
        let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-refused"));
        disk::create_dir_all(root.join("proto/buyin/v1")).unwrap();
        disk::create_dir_all(root.join("out")).unwrap();
        disk::write(root.join("angzarr.yaml"), CONFIG).unwrap();
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../angzarr-codegen/tests");
        for proto in PROTOS {
            let from = fixtures.join("fixtures").join(proto);
            disk::copy(from, root.join("proto").join(proto)).unwrap();
        }
        Application { root }
    }

    /// The wallet's policy to the table lists an event in its sends.
    fn mistake(&self) {
        let path = self.root.join("proto").join(PROTOS[2]);
        let source = disk::read_to_string(&path).unwrap();
        let sent = "    SeatPlayer seat_player = 1;\n";
        assert_eq!(source.matches(sent).count(), 1, "{source}");
        let mistaken = source.replace(sent, &format!("{sent}    Seated seated = 9;\n"));
        disk::write(&path, mistaken).unwrap();
    }

    fn generate(&self) -> Result<(), BuildError> {
        let fs = file_system::Os::new(os::host(), &self.root).unwrap();
        let out = Out {
            fs: &fs,
            dir: &self.root.join("out"),
            protoc: Path::new("protoc"),
        };
        let proto = self.root.join("proto").display().to_string();
        let includes = [proto.as_str()];
        let includes = Includes::embedded(&includes);
        let config = self.root.join("angzarr.yaml");
        app_into(&out, &config, PROTOS, &includes, "1.0.0").map(|_| ())
    }

    /// Every Rust file generated so far, with what it holds.
    fn files(&self) -> BTreeMap<String, Vec<u8>> {
        disk::entries(self.root.join("out"))
            .unwrap()
            .into_iter()
            .filter(|path| path.extension().is_some_and(|ext| ext == "rs"))
            .map(|path| (path.display().to_string(), disk::read(&path).unwrap()))
            .collect()
    }
}

/// `refused` names the policy and the event in its sends.
fn names_the_mistake(refused: Result<(), BuildError>) {
    assert!(
        matches!(
            &refused,
            Err(BuildError::Codegen(CodegenError::Markup(MarkupError::SendsNotInput { component, sends })))
                if component == "buyin.v1.WalletTablePolicy" && sends == "buyin.v1.Seated"
        ),
        "{refused:?}"
    );
}

#[test]
fn a_refused_declaration_writes_no_file_where_there_was_none() {
    let application = Application::new();
    application.mistake();
    names_the_mistake(application.generate());
    assert_eq!(application.files(), BTreeMap::new());
}

#[test]
fn a_refused_declaration_leaves_an_earlier_generations_files() {
    let application = Application::new();
    application.generate().unwrap();
    let before = application.files();
    assert!(before.len() > 4, "{:?}", before.keys());
    application.mistake();
    names_the_mistake(application.generate());
    assert_eq!(application.files(), before);
}
