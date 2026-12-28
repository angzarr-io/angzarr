//! A refused declaration leaves what was generated as it was (C-2140): the
//! build stops before it writes any, for the mistaken component and for the
//! others alike, so an application is never half one generation and half
//! another.

use std::collections::BTreeMap;

use angzarr_build::{BuildError, Generation};
use angzarr_codegen::{CodegenError, MarkupError};

use crate::disk;
use crate::project::Project;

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

/// An application of the buy-in's protos.
struct Application {
    project: Project,
}

impl Application {
    fn new() -> Application {
        let project = Project::new();
        project.fixtures("app", PROTOS);
        project.put("app/angzarr.yaml", CONFIG);
        project.put("app/Cargo.toml", "[package]\nname = \"app\"\n");
        Application { project }
    }

    /// The wallet's policy to the table lists an event in its sends.
    fn mistake(&self) {
        let path = self.project.path("app/proto").join(PROTOS[2]);
        let source = disk::read_to_string(&path).unwrap();
        let sent = "    SeatPlayer seat_player = 1;\n";
        assert_eq!(source.matches(sent).count(), 1, "{source}");
        let mistaken = source.replace(sent, &format!("{sent}    Seated seated = 9;\n"));
        disk::write(&path, mistaken).unwrap();
    }

    fn generate(&self) -> Result<(), BuildError> {
        let made = self.project.build("app", Generation::new(), &[]);
        made.map(|_| ())
    }

    /// Every Rust file generated so far, with what it holds.
    fn files(&self) -> BTreeMap<String, Vec<u8>> {
        disk::entries(self.project.path("target/app"))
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
    assert_eq!(before.len(), 1, "{:?}", before.keys());
    application.mistake();
    names_the_mistake(application.generate());
    assert_eq!(application.files(), before);
}
