//! A crate's generated code: what is read, where each type is, what a crate hands on to
//! those that depend on it, and what is refused (`angzarr_build::Generation`). That it
//! compiles is the fixture applications' to show, every one of which builds by it.

use angzarr_build::{BuildError, Generation};
use coded_diagnostic::{Diagnostic, code};

use crate::disk;
use crate::project::{Project, fixtures, order};

const BUYIN: &[&str] = &[
    "buyin/v1/wallet.proto",
    "buyin/v1/buy_in.proto",
    "buyin/v1/policies.proto",
];

/// A crate `shop` whose one aggregate records `fields`.
fn shop(fields: &str) -> Project {
    let project = Project::new();
    let order = order(fields, "");
    project.proto("shop", "shop/v1/shop.proto", "shop.v1", &order);
    project
}

/// A crate `words` of types alone.
fn words(project: &Project) {
    let name = "message Name { string text = 1; }";
    project.proto("words", "words/v1/words.proto", "words.v1", name);
}

const NAMED: &str = "words.v1.Name name = 1;";
const IMPORT: &str = "import \"words/v1/words.proto\";";

/// The proto of an aggregate whose event holds a word of `words`.
fn order_of_words() -> String {
    format!("{IMPORT}\n{}", order(NAMED, ""))
}

// --------------------------------------------------------------- what is read

/// Why: an author who adds a proto to the directory has added it: there is no list
/// to forget it in. Files of angzarr's own and others that are no proto are not his.
#[test]
fn every_proto_below_the_directory_is_generated() {
    let project = shop("");
    let more = "message Note { string text = 1; }";
    project.proto("shop", "shop/v1/deep/note.proto", "shop.v1", more);
    project.put("shop/proto/shop/v1/README.md", "no proto");
    let made = project.generate("shop", &[]).squashed();
    for named in ["pubstructPlaced", "pubstructNote", "pubtraitOrder"] {
        assert!(made.contains(named), "{named}: {made}");
    }
}

/// Why: a team that keeps its protos in one place links them into each crate. A link
/// passed over would leave its types out, and say nothing of it. One that leads back
/// up would be read for ever.
#[cfg(unix)]
#[test]
fn protos_below_a_linked_directory_are_generated() {
    let project = shop("string what = 1;");
    project.proto(
        "kept",
        "words/v1/words.proto",
        "words.v1",
        "message Name {}",
    );
    let link = |to: &str, at: &str| {
        std::os::unix::fs::symlink(project.path(to), project.path(at)).unwrap();
    };
    link("kept/proto/words", "shop/proto/words");
    link("shop/proto", "shop/proto/shop/again");
    let made = project.generate("shop", &[]);
    assert!(made.source.contains("pub struct Name"), "{}", made.source);
    let listed = made
        .source
        .lines()
        .find(|line| line.contains("words.proto"));
    assert_eq!(listed.unwrap().matches(".proto").count(), 2, "{listed:?}");
}

/// Why: a type is found by its package, in this crate and in every other. A proto
/// that names none would be a module without a name, which nobody can import.
#[test]
fn a_proto_without_a_package_is_refused() {
    let project = shop("string what = 1;");
    project.put(
        "shop/proto/bare.proto",
        "syntax = \"proto3\"; message Name {}",
    );
    let refused = BuildError::NoPackage {
        proto: "bare.proto".to_string(),
    };
    assert_eq!(project.refusal("shop", &[]), refused);
}

/// Why: Cargo runs a build script again for what it names and for nothing else. A
/// proto added is in no list yet, so the directory is named; one of another crate's
/// that was read is named by itself. What the build writes is not: it would run at
/// every build.
#[test]
fn the_build_runs_again_when_a_proto_is_added_removed_or_changed() {
    let project = Project::new();
    words(&project);
    let shop = order_of_words();
    project.proto("shop", "shop/v1/shop.proto", "shop.v1", &shop);
    let words = project.generate("words", &[]);
    let made = project.generate("shop", &[&words]);
    let handed = "target/words/proto/words/v1/words.proto";
    for read in ["shop/proto", "shop/proto/shop/v1/shop.proto", handed] {
        assert!(
            made.reruns_on(&project.path(read)),
            "{read}: {:?}",
            made.told
        );
    }
    let own = project.path("target/shop").display().to_string();
    let named = made.told.iter().filter(|line| line.contains("rerun"));
    assert!(
        named.clone().all(|line| !line.contains(&own)),
        "{:?}",
        made.told
    );
}

/// Why: a component is declared in a file that nothing need import: an event's policy,
/// say, or the aggregate whose events stand in a file of their own. Left out, the
/// event would be nobody's.
#[test]
fn a_file_beside_an_import_is_read_too() {
    let project = Project::new();
    project.fixtures(
        "orders",
        &["orders/v1/orders.proto", "orders/v1/events.proto"],
    );
    let orders = project.generate("orders", &[]);
    let view = r#"import "orders/v1/events.proto";
        message Shipped {
          option (io.angzarr.v1.component) = {
            component_name: "projector-shipped"
            projector: {}
          };
          message Follows { orders.v1.OrderShipped order_shipped = 1; }
        }"#;
    project.proto("view", "view/v1/view.proto", "view.v1", view);
    let made = project.generate("view", &[&orders]);
    assert!(made.warnings().is_empty(), "{:?}", made.told);
    assert!(
        made.source.contains("pub struct Shipped<"),
        "{}",
        made.source
    );
}

/// Why: protos kept beside others' are named, and only those are generated: every
/// package of a shared directory would else be in every crate that reads it.
#[test]
fn a_directory_that_holds_others_generates_only_what_is_named() {
    let project = Project::new();
    let generation = Generation::new()
        .include(fixtures())
        .proto("bare/v1/bare.proto");
    let made = project.build("bare", generation, &[]).unwrap();
    assert!(made.source.contains("pub trait Bare"), "{}", made.source);
    assert!(!made.source.contains("Wallet"), "{}", made.source);
}

/// Why: a directory with angzarr's own protos is where they are read, or the options
/// would be declared twice; and they are not the crate's to generate.
#[test]
fn a_directory_that_holds_angzarrs_protos_is_where_they_are_read() {
    let project = shop("");
    let protos = angzarr_proto::protos::FILES.iter();
    let options = protos
        .clone()
        .find(|f| f.path.ends_with("v1/options.proto"));
    let marked = format!("{}\nmessage Marked {{}}\n", options.unwrap().contents);
    for file in protos {
        project.put(&format!("shop/spec/{}", file.path), file.contents);
    }
    project.put("shop/spec/io/angzarr/v1/options.proto", &marked);
    let generation = Generation::new().include("spec");
    let made = project.build("shop", generation, &[]).unwrap();
    let set = disk::read(project.path("target/shop/angzarr.descriptors")).unwrap();
    assert!(String::from_utf8_lossy(&set).contains("Marked"));
    assert!(!made.source.contains("Marked"), "{}", made.source);
    let options = project.path("shop/spec/io/angzarr/v1/options.proto");
    assert!(made.reruns_on(&options), "{:?}", made.told);
}

// ---------------------------------------------------------- where each type is

/// Why: a crate's types refer to one another by where they are, so what an author
/// reads in the documentation of the call is what he writes.
#[test]
fn one_package_is_the_module_and_several_are_below_it() {
    let project = shop("");
    let one = project.generate("shop", &[]).squashed();
    assert!(one.contains("I:crate::domain::Order"), "{one}");
    assert!(one.contains("crate::wire::Placed"), "{one}");
    let words = "message Name { string text = 1; }";
    project.proto("shop", "words/v1/words.proto", "words.v1", words);
    project.proto("shop", "shop/v1/shop.proto", "shop.v1", &order_of_words());
    let several = project.generate("shop", &[]).squashed();
    for named in [
        "crate::wire::shop::v1::Placed",
        "crate::domain::words::v1::Name",
        "usecrate::domain::shop::v1::*;",
        "I:crate::domain::shop::v1::Order",
    ] {
        assert!(several.contains(named), "{named}: {several}");
    }
}

/// Why: two crates with types of their own for one message cannot hand it to one
/// another. So a package of types alone is generated in its crate, domain layer and
/// all, and every other names it there, found by no table of the author's.
#[test]
fn a_package_of_types_alone_is_generated_once_and_named_by_its_users() {
    let project = Project::new();
    words(&project);
    let words = project.generate("words", &[]);
    assert!(words.source.contains("pub struct Name"), "{}", words.source);
    let impls = "markup::DomainMessageforName{";
    assert_eq!(
        words.squashed().matches(impls).count(),
        1,
        "{}",
        words.source
    );
    for absent in ["pub struct Components", "mod adapters", "struct Bug"] {
        assert!(!words.source.contains(absent), "{absent}: {}", words.source);
    }
    for user in ["shop", "till"] {
        let import = format!("{user}/v1/{user}.proto");
        let package = format!("{user}.v1");
        project.proto(user, &import, &package, &order_of_words());
        let made = project.generate(user, &[&words]);
        assert!(
            made.source.contains("::words::domain::Name"),
            "{}",
            made.source
        );
        assert!(
            made.source.contains("::words::wire::Name"),
            "{}",
            made.source
        );
        assert!(!made.source.contains("pub struct Name"), "{}", made.source);
    }
}

/// Why: a crate whose own packages are several hands each on with the path that it has
/// there, which its user cannot work out.
#[test]
fn a_crate_hands_on_where_each_of_its_packages_is() {
    let project = shop("");
    project.proto(
        "shop",
        "words/v1/words.proto",
        "words.v1",
        "message Name {}",
    );
    let shop = project.generate("shop", &[]);
    let user = order_of_words();
    project.proto("till", "till/v1/till.proto", "till.v1", &user);
    let made = project.generate("till", &[&shop]);
    let named = "::shop::domain::words::v1::Name";
    assert!(made.source.contains(named), "{}", made.source);
}

/// Why: a crate depends on those whose types it names, and on no more. What a
/// dependency's protos import, and what stands beside them, has to be found to read
/// them, but is nothing to the author who imports the one file.
#[test]
fn a_dependencys_own_imports_need_no_dependency_of_its_user() {
    let project = Project::new();
    words(&project);
    let words = project.generate("words", &[]);
    project.proto("shop", "shop/v1/shop.proto", "shop.v1", &order("", ""));
    let beside = format!("{IMPORT} message Sign {{ words.v1.Name name = 1; }}");
    project.proto("shop", "shop/v1/sign.proto", "shop.v1", &beside);
    let shop = project.generate("shop", &[&words]);
    let view = |import: &str, event: &str| {
        format!(
            r#"import "{import}";
            message Seen {{
              option (io.angzarr.v1.component) = {{
                component_name: "projector-seen"
                projector: {{}}
              }};
              message Follows {{ shop.v1.{event} event = 1; }}
            }}"#
        )
    };
    let placed = view("shop/v1/shop.proto", "Placed");
    project.proto("view", "view/v1/view.proto", "view.v1", &placed);
    let made = project.generate("view", &[&shop]);
    assert!(
        made.source.contains("::shop::domain::Placed"),
        "{}",
        made.source
    );
    // And on from that crate, to one that depends on it alone.
    project.proto("shop", "shop/v1/shop.proto", "shop.v1", &order_of_words());
    let shop = project.generate("shop", &[&words]);
    let made = project.generate("view", &[&shop]);
    assert!(
        made.source.contains("::shop::domain::Placed"),
        "{}",
        made.source
    );
    // What it names itself is its own to depend on.
    let named = format!(
        "{placed} import \"words/v1/words.proto\"; message Own {{ words.v1.Name name = 1; }}"
    );
    project.proto("view", "view/v1/view.proto", "view.v1", &named);
    let refused = BuildError::ProtoOfNobody {
        proto: "words/v1/words.proto".to_string(),
    };
    assert_eq!(project.refusal("view", &[&shop]), refused);
}

/// Why: a message that holds a dependency's holds what that one holds too, of a package
/// that its author never named and no crate of his `[dependencies]` generates: the
/// dependency says where that is.
#[test]
fn what_a_dependencys_message_holds_of_a_third_crate_is_found_through_it() {
    let project = Project::new();
    words(&project);
    let words = project.generate("words", &[]);
    project.proto("shop", "shop/v1/shop.proto", "shop.v1", &order_of_words());
    let shop = project.generate("shop", &[&words]);
    let own = "import \"shop/v1/shop.proto\"; message Slip { shop.v1.Placed placed = 1; }";
    project.proto("till", "till/v1/till.proto", "till.v1", own);
    let till = project.generate("till", &[&shop]);
    let slip = "pub struct Slip {\n    pub placed: ::shop::domain::Placed,";
    assert!(till.source.contains(slip), "{}", till.source);
}

/// Why: a proto taken out of a crate is no longer its to hand on; a copy left in the
/// output directory, which Cargo keeps, would still be found by another build.
#[test]
fn a_proto_that_is_gone_is_handed_on_no_more() {
    let project = shop("");
    project.proto(
        "shop",
        "words/v1/words.proto",
        "words.v1",
        "message Name {}",
    );
    let handed = project.path("target/shop/proto/words/v1/words.proto");
    project.generate("shop", &[]);
    assert!(disk::exists(&handed));
    disk::remove_file(project.path("shop/proto/words/v1/words.proto")).unwrap();
    project.generate("shop", &[]);
    assert!(!disk::exists(&handed));
}

/// Why: a crate that hands nothing on (one that another tool generates) still has its
/// types, and only its user can say where.
#[test]
fn a_package_is_where_the_build_script_says() {
    let project = Project::new();
    project.proto("shop", "shop/v1/shop.proto", "shop.v1", &order_of_words());
    project.put(
        "protos/words/v1/words.proto",
        "syntax = \"proto3\";\npackage words.v1;\nmessage Name {}\n",
    );
    let generation = Generation::new()
        .include("../protos")
        .package("words.v1", "::other::words");
    let made = project.build("shop", generation, &[]).unwrap();
    let named = "::other::words::domain::Name";
    assert!(made.source.contains(named), "{}", made.source);
    assert!(!made.source.contains("pub struct Name"), "{}", made.source);
}

// ------------------------------------------------------- which components are

/// Why: policies between two crates' aggregates are a crate of their own, or the two
/// would depend on each other. It has no types, its interfaces are in the one module,
/// and nothing of it is left out, so nothing is warned of.
#[test]
fn a_crate_of_policies_alone_has_their_interfaces_and_no_types() {
    let project = Project::new();
    let ends = ["approvals", "scheduler"].map(|end| {
        project.fixtures(end, &[&format!("wiring/{end}/v1/{end}.proto")]);
        project.generate(end, &[])
    });
    project.fixtures("wiring", &["wiring/policies/v1/policies.proto"]);
    let made = project.generate("wiring", &[&ends[0], &ends[1]]);
    for named in [
        "pub trait ApprovalsSchedulerPolicy:",
        "::approvals::domain::ApprovalRequested",
        "pub struct SchedulerApprovalsPolicy<",
        "pub approvals_scheduler_policy: ",
    ] {
        assert!(made.source.contains(named), "{named}: {}", made.source);
    }
    assert!(!made.source.contains("pub mod wire"), "{}", made.source);
    assert!(made.warnings().is_empty(), "{:?}", made.told);
    assert!(made.handed().is_empty(), "{:?}", made.told);
}

/// Why: a component written on the runtime's own traits takes its description from its
/// proto as any other, and an adapter generated beside it would name an
/// implementation that nobody wrote.
#[test]
fn a_component_written_by_hand_is_described_and_not_registered() {
    let project = Project::new();
    project.fixtures("buyin", BUYIN);
    let by_hand = |names: &[&str]| {
        let generation = names
            .iter()
            .fold(Generation::new(), |g, name| g.by_hand(*name));
        project.build("buyin", generation, &[]).unwrap().source
    };
    let one = by_hand(&["wallet"]);
    assert!(one.contains("(\n        \"wallet\","), "{one}");
    assert!(one.contains("pub trait Wallet"), "{one}");
    assert!(!one.contains("default_wallet::"), "{one}");
    assert!(one.contains("pub table: crate::default_table::"), "{one}");
    let all = by_hand(&[
        "wallet",
        "buyin",
        "table",
        "policy-table-buyin",
        "policy-wallet-buyin",
        "policy-buyin-wallet",
        "policy-wallet-table",
    ]);
    assert!(all.contains("pub mod descriptors"), "{all}");
    assert!(
        !all.contains("pub struct Components") && !all.contains("mod adapters"),
        "{all}"
    );
}

/// Why: a name that no component has leaves the component meant generated after all,
/// and its author looking for why there are two.
#[test]
fn a_component_named_by_hand_that_is_not_declared_is_refused() {
    let project = shop("");
    let generation = Generation::new().by_hand("ordre");
    let refused = project.build("shop", generation, &[]).map(|_| ());
    let name = "ordre".to_string();
    assert_eq!(refused, Err(BuildError::NotDeclared { name }));
}

/// Why: a policy whose target no component owns is somebody's forgotten proto, or
/// belongs in a crate of policies: left out, it is said, in a sentence with its name.
#[test]
fn a_policy_that_is_left_out_is_a_cargo_warning() {
    let project = Project::new();
    project.fixtures("shelves", &["naming/elsewhere/v1/elsewhere.proto"]);
    let shelves = project.generate("shelves", &[]);
    project.fixtures(
        "books",
        &["naming/v1/naming.proto", "naming/v1/policy.proto"],
    );
    let made = project.generate("books", &[&shelves]);
    let [warning] = made.warnings()[..] else {
        panic!("{:?}", made.told);
    };
    assert!(
        warning.starts_with(
            "cargo:warning=the policy or reactor naming.v1.BooksNowherePolicy needs the \
             aggregate shelves, which no component of this generation owns, and was left out"
        ),
        "{warning}"
    );
}

/// Why: JSON of the messages costs a dependency, so it is there when asked for.
#[test]
fn json_is_generated_when_asked_for() {
    let project = shop("");
    let plain = project.generate("shop", &[]);
    assert!(!plain.source.contains("JsonMessage"), "{}", plain.source);
    let json = project
        .build("shop", Generation::new().json(), &[])
        .unwrap();
    let written = "impl JsonMessage for crate::wire::Placed";
    assert!(json.source.contains(written), "{}", json.source);
}

/// Why: an author who takes the scheduler's alarm for the first time has never seen the
/// lines that say which events it leads to. The build that stops for them shows them,
/// and with them it goes through.
#[test]
fn the_build_shows_the_lines_that_a_fact_of_another_package_needs() {
    let project = Project::new();
    let ring = "message Ring { option (io.angzarr.v1.fact) = {}; }";
    project.proto("bells", "bells/v1/bells.proto", "bells.v1", ring);
    let bells = project.generate("bells", &[]);
    let door = |declared: &str| {
        format!(
            "import \"bells/v1/bells.proto\";
             message Door {{
               option (io.angzarr.v1.component) =
                 {{component_name: \"door\" aggregate: {{aggregate: \"door\"}}}};
               message Takes {{ bells.v1.Ring ring = 1; }} {declared}
             }}"
        )
    };
    project.proto("shop", "shop/v1/shop.proto", "shop.v1", &door(""));
    let refused = project.refusal("shop", &[&bells]);
    assert_eq!(refused.code(), "ANGZARR_REASON_FACT_EVENTS_UNDECLARED");
    let said = format!("{refused:?}");
    let shown = said.split_once("The lines to add:\n");
    let (_, lines) = shown.unwrap_or_else(|| panic!("{said}"));
    let written: Vec<&str> = lines.lines().map(str::trim).collect();
    let expected = [
        "message Ring {",
        "message Emits {",
        "// Each event that it records, such as",
        "// OrderCancelled order_cancelled = 1;",
        "}",
        "}",
    ];
    assert_eq!(written, expected);
    project.proto("shop", "shop/v1/shop.proto", "shop.v1", &door(lines));
    project.generate("shop", &[&bells]);
}

/// Why: a message may hold what has no domain type, an `Any` for one, and still be sent
/// and stored: its crate has the Protobuf types, and a message of another crate that
/// would hold one is refused by name.
#[test]
fn a_crate_may_have_the_protobuf_types_alone() {
    let project = Project::new();
    let any = "import \"google/protobuf/any.proto\"; \
               message Name { google.protobuf.Any any = 1; }";
    project.proto("words", "words/v1/words.proto", "words.v1", any);
    let refused = project.refusal("words", &[]);
    assert_eq!(refused.code(), "ANGZARR_REASON_WELL_KNOWN_TYPE_UNMAPPED");
    let said = format!("{refused:?}");
    assert!(said.contains("google.protobuf.Any"), "{said}");
    assert!(said.contains("wire_only"), "what to do about it: {said}");
    let words = Generation::new().wire_only().json();
    let words = project.build("words", words, &[]).unwrap();
    assert!(words.source.contains("pub struct Name"), "{}", words.source);
    assert!(words.source.contains("JsonMessage"), "{}", words.source);
    assert!(!words.source.contains("pub mod domain"), "{}", words.source);
    project.proto("shop", "shop/v1/shop.proto", "shop.v1", &order_of_words());
    let refused = project.refusal("shop", &[&words]);
    assert_eq!(refused.code(), "ANGZARR_REASON_WELL_KNOWN_TYPE_UNMAPPED");
    project.proto(
        "words",
        "words/v1/words.proto",
        "words.v1",
        "message Name {}",
    );
    let words = project.build("words", Generation::new().wire_only(), &[]);
    let refused = project.refusal("shop", &[&words.unwrap()]);
    assert_eq!(refused.code(), "angzarr-codegen-no-domain-path");
}

/// Why: what an author wrote of a message in its proto is what the reader of its type
/// wants to know.
#[test]
fn a_messages_comment_is_its_types_documentation() {
    let project = Project::new();
    project.fixtures(
        "kinds",
        &["kinds/v1/kinds.proto", "kinds/v1/one_source.proto"],
    );
    let made = project.generate("kinds", &[]);
    let comment = "/// Two emits types (every handling a list, decision 14.75).";
    assert!(made.source.contains(comment), "{}", made.source);
}

/// Why: a component is told apart from an older build of itself by its program version,
/// its crate's.
#[test]
fn a_description_has_the_crates_version() {
    let made = shop("").generate("shop", &[]);
    assert!(made.source.contains("1.2.3"), "{}", made.source);
}

// --------------------------------------------------------------- what is refused

/// Why: a crate with no protos, or one that keeps them elsewhere, would build with
/// nothing generated, and its author read of a missing module far from the cause.
#[test]
fn a_crate_without_protos_is_refused() {
    let project = Project::new();
    project.put("shop/Cargo.toml", "");
    let path = project.path("shop/proto").display().to_string();
    let refused = BuildError::NoProtos { path };
    assert_eq!(project.refusal("shop", &[]), refused);
    project.put("shop/proto/README.md", "none yet");
    assert_eq!(project.refusal("shop", &[]), refused);
    assert_eq!(refused.code(), code!("no-protos"));
}

/// Why: a proto that is imported has its types somewhere, and generating them here
/// again would make them others. Whether protoc finds the file or not, the author is
/// told of the one thing to do.
#[test]
fn an_import_that_no_crate_has_is_refused() {
    let project = Project::new();
    project.proto("shop", "shop/v1/shop.proto", "shop.v1", &order_of_words());
    let refused = BuildError::ProtoOfNobody {
        proto: "words/v1/words.proto".to_string(),
    };
    assert_eq!(project.refusal("shop", &[]), refused);
    words(&project);
    let include = Generation::new().include("../words/proto");
    let found = project.build("shop", include, &[]).map(|_| ());
    assert_eq!(found, Err(refused));
}

/// Why: of two crates that each have a package, one's types are not the other's, and
/// taking the first would hand a user a type that its other half does not take. It is
/// said of a package that is used, and the build script can choose.
#[test]
fn a_package_that_two_crates_hand_out_is_refused_where_it_is_used() {
    let project = Project::new();
    words(&project);
    project.proto(
        "again",
        "words/v1/words.proto",
        "words.v1",
        "message Name {}",
    );
    let (words, again) = (
        project.generate("words", &[]),
        project.generate("again", &[]),
    );
    project.proto("till", "till/v1/till.proto", "till.v1", &order("", ""));
    project.generate("till", &[&words, &again]);
    project.proto("shop", "shop/v1/shop.proto", "shop.v1", &order_of_words());
    let refused = BuildError::PackageInTwoCrates {
        package: "words.v1".to_string(),
        first: "again".to_string(),
        second: "words".to_string(),
    };
    assert_eq!(project.refusal("shop", &[&words, &again]), refused);
    let chosen = Generation::new().package("words.v1", "::words");
    let made = project.build("shop", chosen, &[&words, &again]).unwrap();
    assert!(
        made.source.contains("::words::domain::Name"),
        "{}",
        made.source
    );
}

/// Why: a package has one crate: half of it here and half in a dependency is two
/// modules that each say that they are it.
#[test]
fn a_package_of_this_crate_that_a_dependency_hands_out_is_refused() {
    let project = Project::new();
    words(&project);
    let words = project.generate("words", &[]);
    let more = format!("{IMPORT} message Title {{ Name name = 1; }}");
    project.proto("shop", "words/v1/title.proto", "words.v1", &more);
    let refused = BuildError::PackageInTwoCrates {
        package: "words.v1".to_string(),
        first: "shop".to_string(),
        second: "words".to_string(),
    };
    assert_eq!(project.refusal("shop", &[&words]), refused);
}

/// Why: what protoc says of a mistaken proto is what its author needs, whole.
#[test]
fn what_protoc_refuses_is_said_as_protoc_said_it() {
    let project = shop("nothing at all");
    let refused = project.refusal("shop", &[]);
    assert!(matches!(refused, BuildError::Protoc { .. }), "{refused:?}");
}
