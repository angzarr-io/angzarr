//! What an application's own files say of it when it is written again.

use angzarr_codegen::{Owner, RetrySeed};
use file_system::Rooted;

use super::*;

fn seed(name: &str) -> AppSeed {
    AppSeed {
        name: name.to_string(),
        includes: Vec::new(),
        languages: Vec::new(),
        expose: Vec::new(),
        retry: RetrySeed::default(),
        in_memory: false,
        angzarr_build: None,
        domain: None,
    }
}

/// Why: the folder's name is only the first guess at the package's. A folder that was
/// renamed since would have a second application beside the author's, which nothing starts.
#[test]
fn an_application_that_is_there_keeps_its_package() {
    let fs = Rooted::temp().unwrap();
    let of = |root: &str| {
        of_package(&fs, Path::new(root), &seed("store"))
            .unwrap()
            .name
    };
    assert_eq!(of("/new"), "store");
    write_creating(&fs, Path::new("/old/src/shop/_gen/_main.py"), "").unwrap();
    write_creating(&fs, Path::new("/old/src/tools/main.py"), "").unwrap();
    write_creating(&fs, Path::new("/old/src/_main.py"), "").unwrap();
    assert_eq!(of("/old"), "shop");
}

/// Why: a component that is added to the protos is started by nothing until the author
/// lists it, and no other file says so. What he has changed, or left out of a list that is
/// no component, is his, and told to nobody.
#[test]
fn a_component_that_the_authors_files_do_not_list_is_told() {
    let fs = Rooted::temp().unwrap();
    let file = |path: &str, source: &str| ScaffoldFile {
        component: String::new(),
        path: path.to_string(),
        source: source.to_string(),
        owner: Owner::User,
    };
    let files = [
        file(
            "angzarr.yaml",
            "components:\n  agg-box:\n    launch: [a-b: 1]\n  agg-lid:\nstore:\n  path: x\n",
        ),
        file(
            "src/shop/__main__.py",
            "PARTS = Parts(\n    box=DefaultBox,\n    lid=DefaultLid,\n)\n",
        ),
        file("README.md", "  agg-lid: no\n"),
    ];
    let root = Path::new("/shop");
    assert_eq!(lacks(&fs, root, &files).unwrap(), Vec::new());
    let yaml = "components:\n  # agg-lid:\n  agg-box:\n    env: {}\n";
    write_creating(&fs, &root.join("angzarr.yaml"), yaml).unwrap();
    let main = "PARTS = Parts(box=1)\nPARTS = Parts(\n  box=lambda: DefaultBox(lid=1),\n)\n";
    write_creating(&fs, &root.join("src/shop/__main__.py"), main).unwrap();
    write_creating(&fs, &root.join("README.md"), "mine").unwrap();
    let told = [("angzarr.yaml", "agg-lid"), ("src/shop/__main__.py", "lid")];
    let told = told.map(|(path, lack)| (root.join(path), lack.to_string()));
    assert_eq!(lacks(&fs, root, &files).unwrap(), told);
}
