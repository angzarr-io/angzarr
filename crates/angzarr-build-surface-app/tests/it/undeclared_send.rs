//! A policy's reaction compiles only for what its proto's `sends`
//! declares: sending anything else is refused by the compiler with the
//! runtime's `on_unimplemented` message, naming the proto. So is a policy
//! whose commands can be refused, without its refusal callback. Proved by
//! compiling against this crate, as an application's own code would be, with
//! rustc and the libraries cargo built for this test.

use std::path::{Path, PathBuf};
use std::process::Command;

use file_system::{Fs, Perms};
use test_dir::TestDir;

/// The real filesystem, `dir` its working directory: the test's files and
/// cargo's build output are on the disk, where rustc reads them.
fn real(dir: &Path) -> file_system::Os {
    file_system::Os::new(os::host(), dir).expect("an absolute directory")
}

/// The newest `lib<name>-*.rlib` in `deps`: this crate's library, as
/// cargo built it for this test.
fn rlib(deps: &Path, name: &str) -> PathBuf {
    let prefix = format!("lib{name}-");
    let fs = real(deps);
    let mut found: Vec<(std::time::SystemTime, PathBuf)> = fs
        .read_dir(deps)
        .expect("the deps directory reads")
        .into_iter()
        .map(|entry| deps.join(entry.name))
        .filter(|path| {
            let file = path
                .file_name()
                .and_then(|f| f.to_str())
                .unwrap_or_default();
            file.starts_with(&prefix) && file.ends_with(".rlib")
        })
        .filter_map(|path| Some((fs.metadata(&path).ok()?.modified, path)))
        .collect();
    found.sort();
    found.pop().expect("the crate's library is built").1
}

/// rustc on `source`, a library naming this crate: its diagnostics, or
/// `None` if it compiled.
fn compile(source: &str) -> Option<String> {
    let exe = std::env::current_exe().expect("the test's path");
    let deps = exe.parent().expect("the test is in deps");
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-undeclared-send"));
    real(&dir)
        .write_atomic(
            &dir.join("reaction.rs"),
            source.as_bytes(),
            Perms::Exact(os::Mode::FILE),
        )
        .unwrap();
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    let lib = rlib(deps, "angzarr_build_surface_app");
    let out = Command::new(rustc)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "--edition=2024",
            "--crate-type=lib",
            "--crate-name=reaction",
        ])
        .arg("--out-dir")
        .arg(dir.path())
        .arg("-L")
        .arg(format!("dependency={}", deps.display()))
        .arg("--extern")
        .arg(format!("angzarr_build_surface_app={}", lib.display()))
        .arg(dir.join("reaction.rs"))
        .output()
        .expect("rustc runs");
    (!out.status.success()).then(|| String::from_utf8_lossy(&out.stderr).into_owned())
}

/// The reaction of `body`, sending through the buy-in policy's marker.
fn reaction(body: &str) -> String {
    format!(
        "use angzarr_build_surface_app::domain::*;\n\
         pub fn react(wallet: WalletRoot) -> Outputs<BuyInWalletPolicySends> {{\n    \
             {body}\n\
         }}\n"
    )
}

/// The proof is sound: what the proto declares (Hold, sent by its root
/// field) compiles, so a
/// refusal of anything else is the undeclared send's, not the harness's.
#[test]
fn a_declared_send_compiles() {
    let declared = compile(&reaction(
        "Outputs::new().send(Hold { cents: 1, wallet: wallet.uuid().clone() })",
    ));
    assert_eq!(declared, None);
}

/// A type marking a (root) field is sent with no root (decision 14.150;
/// C-1100): its root is its field's, so handing it one, even its own
/// aggregate's, does not compile.
#[test]
fn a_rooted_send_takes_no_root() {
    let rooted = compile(&reaction(
        "Outputs::new().send_to(wallet.clone(), Hold { cents: 1, wallet: wallet.uuid().clone() })",
    ))
    .expect("a root handed to a rooted send is refused");
    assert!(
        rooted.contains("Unrooted") && rooted.contains("Hold"),
        "{rooted}"
    );
}

/// A send the proto does not declare (Payout, a fact of the wallet's the
/// policy's `sends` does not list) does not compile, and the compiler
/// says why: `Sends`' on_unimplemented message and its note pointing at
/// the .proto.
#[test]
fn an_undeclared_send_does_not_compile() {
    let undeclared = compile(&reaction(
        "Outputs::new().send_to(wallet, Payout { cents: 1 })",
    ))
    .expect("an undeclared send is refused");
    assert!(
        undeclared.contains(
            "`angzarr_build_surface_app::domain::BuyInWalletPolicySends` does not list \
             `angzarr_build_surface_app::domain::Payout` in its `sends`"
        ),
        "{undeclared}"
    );
    assert!(
        undeclared.contains(
            "add `angzarr_build_surface_app::domain::Payout` to the policy's `sends` in its .proto"
        ),
        "{undeclared}"
    );
}

/// The buy-in's policy, whose Hold can be refused, with `callback` beside its
/// reaction.
fn policy(callback: &str) -> String {
    format!(
        "use angzarr_build_surface_app::domain::*;\n\
         pub struct Mine;\n\
         impl BuyInWalletPolicy for Mine {{\n    \
             fn buy_in_started(&self, _: &BuyInStarted, _: &PolicyContext)\n        \
                 -> Result<Outputs<BuyInWalletPolicySends>, Bug> {{ Ok(Outputs::new()) }}\n    \
             {callback}\n\
         }}\n"
    )
}

/// Why (C-1042, C-2141): who sends a command that can be refused has to say
/// what a refusal leads to. Found any later than at the build, the first
/// refusal would find it, and be a dead letter. With the callback the same
/// policy compiles, so nothing else is wrong with it.
#[test]
fn a_policy_whose_command_can_be_refused_does_not_compile_without_its_callback() {
    let missing = compile(&policy("")).expect("its refusal callback is required");
    assert!(
        missing.contains("missing: `refused`") && missing.contains("impl BuyInWalletPolicy"),
        "{missing}"
    );
    let callback = "fn refused(&self, _: BuyInWalletPolicyCommand, \
                    _: BuyInWalletPolicyRefusal, _: &Refused) \
                    -> Result<Outputs<BuyInWalletPolicySends>, Bug> { Ok(Outputs::new()) }";
    assert_eq!(compile(&policy(callback)), None);
}
