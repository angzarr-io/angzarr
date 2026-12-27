//! archlint — module-level architecture rules for a Cargo workspace.
//!
//! Builds a module dependency model of every workspace target (source `use`
//! and path references, manifest dependencies) and checks it against the
//! rules in `archlint.toml`, or in the file that `--rules` names (see
//! [`rules`] for the format). Run from the workspace root: it reads the rules
//! and `Cargo.toml` there.
//!
//! ```text
//! archlint [--package NAME]... [--rules FILE | --edges | --duplicate-traits | --cfg-test-fields]
//! ```
//!
//! `--package` (repeatable) limits the model to the named workspace packages; the
//! others are external, as in a workspace that holds more than one product.
//! `--edges` prints the model (one `scope from -> to` line per edge) instead
//! of checking it: the starting point when writing rules for a new repo.
//! `--duplicate-traits` and `--cfg-test-fields` run one of the declaration
//! checks ([`declared`]) instead of the rules: opt-in, in no default run.
//! Exit status: 0 clean, 1 violations, 2 a configuration or scan error.

mod declared;
mod model;
mod rules;
mod scan;
mod workspace;

use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

use file_system::Fs;

use model::{Model, Scope};

/// The rules file, unless another is named, and the workspace manifest, both at
/// the workspace root.
const RULES: &str = "archlint.toml";
const MANIFEST: &str = "Cargo.toml";

struct Args {
    packages: Vec<String>,
    rules: String,
    mode: Mode,
}

/// What a run does with the model.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Check the rules file's rules.
    Rules,
    /// Print the edges.
    Edges,
    /// Report each `pub trait` name more than one crate declares.
    DuplicateTraits,
    /// Report each `#[cfg(test)]` field of a library struct.
    CfgTestFields,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        packages: Vec::new(),
        rules: RULES.to_owned(),
        mode: Mode::Rules,
    };
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--package" => args
                .packages
                .push(it.next().ok_or("--package needs a name")?),
            "--rules" => args.rules = it.next().ok_or("--rules needs a file")?,
            "--edges" => args.mode = Mode::Edges,
            "--duplicate-traits" => args.mode = Mode::DuplicateTraits,
            "--cfg-test-fields" => args.mode = Mode::CfgTestFields,
            other => return Err(format!("unknown argument `{other}`")),
        }
    }
    Ok(args)
}

fn main() -> ExitCode {
    match run() {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(e) => {
            eprintln!("archlint: {e}");
            ExitCode::from(2)
        }
    }
}

/// The operating system's filesystem, its relative paths (the rules file)
/// the process's working directory's: this binary is its own host.
fn host_fs() -> Result<Arc<dyn Fs>, String> {
    let cwd = std::env::current_dir().map_err(|e| format!("the working directory: {e}"))?;
    let fs =
        file_system::Os::new(os::host(), &cwd).map_err(|e| format!("{}: {e}", cwd.display()))?;
    Ok(Arc::new(fs))
}

fn run() -> Result<bool, String> {
    let args = parse_args()?;
    let fs = host_fs()?;
    let meta = workspace::metadata(Path::new(MANIFEST))?;
    let (model, warnings) = workspace::build_model(fs.clone(), &meta, &args.packages)?;
    for w in &warnings {
        eprintln!("archlint: warning: {w}");
    }
    match args.mode {
        Mode::Rules => check_rules(&*fs, &args.rules, &model),
        Mode::Edges => {
            print_edges(&model);
            Ok(true)
        }
        Mode::DuplicateTraits => Ok(report_duplicate_traits(&model)),
        Mode::CfgTestFields => Ok(report_cfg_test_fields(&model)),
    }
}

/// Each `pub trait` name more than one crate declares, every declaration
/// listed; true when there is none.
fn report_duplicate_traits(model: &Model) -> bool {
    let dups = declared::duplicate_traits(model);
    for (name, all) in &dups {
        eprintln!("\n`pub trait {name}` is declared in more than one crate:");
        for d in all {
            eprintln!("  {}:{}  {}", d.file.display(), d.line, d.module);
        }
    }
    println!(
        "archlint: {} pub traits, {} names declared in more than one crate",
        model.pub_traits.len(),
        dups.len()
    );
    dups.is_empty()
}

/// Each `#[cfg(test)]` field of a library struct; true when there is none.
fn report_cfg_test_fields(model: &Model) -> bool {
    for d in &model.cfg_test_fields {
        eprintln!(
            "  {}:{}  {} ({})",
            d.file.display(),
            d.line,
            d.name,
            d.module
        );
    }
    println!(
        "archlint: {} #[cfg(test)] fields in library structs",
        model.cfg_test_fields.len()
    );
    model.cfg_test_fields.is_empty()
}

/// Checks the rules of `path` against `model`.
fn check_rules(fs: &dyn Fs, path: &str, model: &Model) -> Result<bool, String> {
    let file = rules::load(fs, Path::new(path))?;
    let stale = rules::unmatched_from(&file, model);
    if !stale.is_empty() {
        let list: Vec<String> = stale
            .iter()
            .map(|(rule, pattern)| format!("rule `{rule}`: pattern `{pattern}` matches no module"))
            .collect();
        return Err(list.join("\n"));
    }
    let violations = rules::check(&file, model);
    if violations.is_empty() {
        println!(
            "archlint: {} rules, {} modules, {} edges: no violations",
            file.rules.len(),
            model.modules.len(),
            model.edges.len()
        );
        return Ok(true);
    }
    eprintln!("archlint: {} violation(s) of {path}", violations.len());
    for v in &violations {
        let at = match v.edge.line {
            0 => v.edge.file.display().to_string(),
            line => format!("{}:{line}", v.edge.file.display()),
        };
        eprintln!(
            "\n[{}] {}\n  {at}  {} -> {}  (via {})",
            v.rule.name, v.rule.why, v.edge.from, v.edge.to, v.edge.via
        );
    }
    Ok(false)
}

fn print_edges(model: &Model) {
    let lines: std::collections::BTreeSet<String> = model
        .edges
        .iter()
        .map(|e| {
            let scope = match e.scope {
                Scope::Lib => "lib ",
                Scope::Test => "test",
            };
            format!("{scope} {} -> {}", e.from, e.to)
        })
        .collect();
    for line in lines {
        println!("{line}");
    }
}
