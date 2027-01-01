//! Every start that goes wrong tells what to mend. The errors of the file and of a launched
//! component are held where they are made; here, that this program tells them.

use crate::program::{ALARMS, folder, program, refused};

/// Why: whoever starts this program writes no Rust, and has only its last line to go by: it
/// says in a sentence what to do, and leaves nothing behind.
#[test]
fn a_wrong_start_tells_what_to_mend() {
    let entry = |entry: &str| format!("components:\n  agg-game:\n    {entry}\n");
    let launched = |line: &str| Some(entry(&format!("launch: {line}")));
    for (file, variables, tells) in [
        (None, vec![], "angzarr-app shop/angzarr.yaml"),
        (Some(String::new()), vec![], "list each under `components:`"),
        (Some("components: {}\n".to_string()), vec![], "list each"),
        (Some("component: []\n".to_string()), vec![], "component"),
        (
            Some("components: {agg-game: {}}".to_string()),
            vec![],
            "say there what starts it",
        ),
        (launched("[]"), vec![], "say there what starts it"),
        (launched("[no-such-program]"), vec![], "on the PATH"),
        (
            launched("[ls]\n    dir: nowhere"),
            vec![],
            "nowhere, is not a folder",
        ),
        (
            launched("[ls]\n    dir: angzarr.yaml"),
            vec![],
            "angzarr.yaml, is not a folder",
        ),
        (
            launched("[sh, -c, 'exit 3']"),
            vec![],
            "ended (status 3) before it was ready",
        ),
        (Some(entry("lunch: [sh]")), vec![], "lunch"),
        (
            Some(ALARMS.replace("{}", "{expose: ip}")),
            vec![],
            "nobody reaches",
        ),
        (
            Some(ALARMS.to_string()),
            vec![("ANGZARR_LOG", "loud")],
            "angzarr-app: the environment variable ANGZARR_LOG holds what its setting does not take, which is: error,warn,info",
        ),
        (
            Some(ALARMS.to_string()),
            vec![("ANGZARR_LISTEN", "50051")],
            "ANGZARR_LISTEN",
        ),
        (
            Some(ALARMS.to_string()),
            vec![("ANGZARR_STORE_PATH", "no/such/x.db")],
            "ANGZARR_STORE_PATH",
        ),
    ] {
        let folder = folder(file.as_deref());
        let told = refused(&mut program(folder.path(), &variables));
        let last = told.lines().last().unwrap_or_default();
        assert!(last.starts_with("angzarr-app: "), "{file:?}: {told}");
        assert!(last.contains(tells), "{file:?} {variables:?}: {told}");
        assert!(!last.contains("30000"), "it was not waited for: {told}");
        let told = last.replace(&folder.path().display().to_string(), "");
        assert!(!told.contains("angzarr-app-program-"), "no code: {told}");
        assert!(!folder.join("angzarr.db").exists(), "{file:?}");
    }
}
