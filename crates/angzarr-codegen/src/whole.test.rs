//! The one generated file's modules.

use super::*;

/// A part whose source is one item named `name`.
fn part(package: &str, alone: bool, name: &str) -> (Vec<String>, String) {
    (module(package, alone), format!("pub struct {name};\n"))
}

/// Each module and struct of `source`, a module's before what it holds.
fn items(source: &str) -> Vec<String> {
    fn read(items: Vec<syn::Item>, out: &mut Vec<String>) {
        for item in items {
            match item {
                syn::Item::Mod(module) => {
                    out.push(format!("mod {}", module.ident));
                    read(
                        module.content.map(|(_, items)| items).unwrap_or_default(),
                        out,
                    );
                    out.push("end".to_string());
                }
                syn::Item::Struct(item) => out.push(item.ident.to_string()),
                _ => {}
            }
        }
    }
    let mut out = Vec::new();
    read(syn::parse_file(source).expect("it is Rust").items, &mut out);
    out
}

/// Why: most crates have one package, whose author writes `crate::domain::Order`; the
/// package's name in it says nothing that he does not know.
#[test]
fn one_package_has_the_module_to_itself() {
    let whole = Whole {
        domain: vec![part("shop.v1", true, "Order")],
        root: vec!["pub struct Root;\n".to_string()],
        ..Whole::default()
    };
    assert_eq!(
        items(&whole.source()),
        ["mod domain", "Order", "end", "Root"]
    );
}

/// Why: two packages may each have an `Order`, and prost names one package's type from
/// another by `super::`, which only modules nested as the packages are resolve. A part
/// that is a word of Rust's is escaped, or the module does not parse.
#[test]
fn several_packages_nest_as_their_names_do() {
    let whole = Whole {
        wire: vec![
            part("shop.v1", false, "Order"),
            part("shop.type.v1", false, "Kind"),
            part("shop", false, "Shared"),
        ],
        ..Whole::default()
    };
    let nested = [
        "mod wire",
        "mod shop",
        "Shared",
        "mod r#type",
        "mod v1",
        "Kind",
        "end",
        "end",
        "mod v1",
        "Order",
        "end",
        "end",
        "end",
    ];
    assert_eq!(items(&whole.source()), nested);
}

/// Why: a crate's own lints read the file where it is included, and an author cannot
/// mend what he did not write. And a build tells its own files by the marker.
#[test]
fn the_file_answers_to_no_lint_of_its_size_and_says_that_it_is_generated() {
    let whole = Whole {
        files: vec!["shop/v1/shop.proto".to_string()],
        wire: vec![part("shop.v1", true, "Order")],
        modules: vec![("json".to_string(), String::new())],
        ..Whole::default()
    };
    let source = whole.source();
    assert_eq!(source.matches(ALLOWED).count(), 2, "{source}");
    assert!(crate::is_generated(&source), "{source}");
    assert!(source.contains("from shop/v1/shop.proto."), "{source}");
}
