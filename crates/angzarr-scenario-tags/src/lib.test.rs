//! The scenario tags' rules, held against fixture tiers written under a
//! `Rooted::temp` filesystem, as a host hands the crate its `Fs`: `/tier`
//! (two features, an outline over two examples tables, a rule's scenario
//! and a file that is no feature) and `/unidentified` (a scenario with no
//! ID).

use std::sync::Arc;

use cucumber::event::{ScenarioFinished, StepError};
use file_system::{Perms, Rooted};
use os::Mode;

use super::*;

/// The fixture tier every rule but the ID's is held against.
const TIER_DIR: &str = "/tier";

/// A tier with a scenario that carries no ID.
const UNIDENTIFIED_DIR: &str = "/unidentified";

const ALPHA: &str = "\
Feature: Alpha

  @C-0001
  Scenario: A plain scenario
    Given a thing

  @C-0002
  Scenario Outline: An outline over two tables
    Given a <name> of <some value>

    Examples:
      | name | some value |
      | red  | 1          |
      | blue | 2          |

    Examples:
      | name  | some value |
      | green | 3          |

  Rule: A rule

    @C-0003
    Scenario: A scenario under a rule
      Given a thing
";

const BETA: &str = "\
Feature: Beta

  @C-0004 @slow
  Scenario: Another
    Given a thing
";

const GAMMA: &str = "\
Feature: Gamma

  @C-0005
  Scenario: Identified
    Given a thing

  @slow
  Scenario: Unidentified
    Given a thing
";

/// A temporary filesystem holding the fixture tiers. `beta` is written
/// before `alpha`, so the tier's file order is its own sort, not the order
/// the files were made in.
fn fixture() -> Rooted {
    let fs = Rooted::temp().expect("a temporary filesystem");
    let files = [
        ("/tier/beta.feature", BETA),
        ("/tier/alpha.feature", ALPHA),
        (
            "/tier/notes.txt",
            "Not a feature file, and not gherkin: the tier reads only *.feature.\n",
        ),
        ("/unidentified/gamma.feature", GAMMA),
    ];
    for (path, text) in files {
        let path = Path::new(path);
        let dir = path.parent().expect("a directory");
        fs.create_dir_all(dir, Mode::DIR).expect("the directory");
        fs.write_atomic(path, text.as_bytes(), Perms::Exact(Mode::FILE))
            .expect("the file");
    }
    fs
}

/// The fixture tier's scenarios.
fn tier_scenarios() -> Vec<Scenario> {
    scenarios(&fixture(), Path::new(TIER_DIR))
}

const UNBOUND: Tag = Tag {
    name: "unbound",
    why: "no step binding drives it yet",
};

const DIVERGENCE: Tag = Tag {
    name: "divergence_elsewhere",
    why: "it is done otherwise",
};

const PENDING: Tag = Tag {
    name: "pending_shape",
    why: "not taken yet",
};

/// A tier over the fixture, its rows tagged as `tagged` says.
fn tier(tagged: &'static [(&'static str, Tag)]) -> Tier {
    Tier {
        name: "fixture",
        kinds: &["divergence_", "unbound"],
        tagged,
    }
}

/// The fixture's scenario keyed `wanted`.
fn scenario(wanted: &str) -> Scenario {
    tier_scenarios()
        .into_iter()
        .find(|s| key(s).as_deref() == Some(wanted))
        .unwrap_or_else(|| panic!("{wanted} is in the fixture"))
}

/// The one scenario of `source`, a feature's text.
fn parsed(source: &str) -> Scenario {
    let feature = Feature::parse(source, GherkinEnv::default()).expect("the feature parses");
    feature.scenarios.into_iter().next().expect("a scenario")
}

/// A tag names a scenario by its ID, so a scenario's ID is its one `@C-`
/// tag, other tags aside: one with none has no ID, and one with two has
/// none either, since a tag naming it would be ambiguous.
#[test]
fn a_scenarios_id_is_its_one_c_tag() {
    let one = parsed("Feature: F\n  @slow @C-0001\n  Scenario: S\n    Given a\n");
    let none = parsed("Feature: F\n  @slow\n  Scenario: S\n    Given a\n");
    let two = parsed("Feature: F\n  @C-0001 @C-0002\n  Scenario: S\n    Given a\n");
    assert_eq!(id(&one), Some("C-0001"));
    assert_eq!(id(&none), None);
    assert_eq!(id(&two), None);
}

/// The tier is every `.feature` file of its directory, in file name order,
/// its outlines expanded and its rules' scenarios included, and nothing
/// else (`notes.txt` is not gherkin: reading it would panic), whatever
/// order its files were written in. An outline's
/// rows are keyed by their number counted from 1 across its examples'
/// tables, so a tag can name one row.
#[test]
fn the_tier_is_its_features_scenarios_each_row_keyed() {
    let keys: Vec<String> = tier_scenarios().iter().filter_map(key).collect();
    assert_eq!(
        keys,
        ["C-0001", "C-0002#1", "C-0002#2", "C-0002#3", "C-0003", "C-0004"]
    );
}

/// cucumber leaves a placeholder with a space in its name unfilled, so a
/// step resolves it from its row's values; a scenario that is no row has
/// none.
#[test]
fn a_rows_values_are_its_table_header_and_cells() {
    let green = values(&scenario("C-0002#3"));
    let expected: BTreeMap<String, String> = [("name", "green"), ("some value", "3")]
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .into();
    assert_eq!(green, expected);
    assert_eq!(values(&scenario("C-0002#1"))["name"], "red");
    assert!(values(&scenario("C-0001")).is_empty());
}

/// A row's own tag says why that row is left out, and wins over its
/// outline's, which covers the other rows; an untagged scenario has none.
#[test]
fn a_rows_tag_wins_over_its_outlines() {
    let tier = tier(&[("C-0002#2", DIVERGENCE), ("C-0002", UNBOUND)]);
    assert_eq!(tier.of(&scenario("C-0002#2")), Some(DIVERGENCE));
    assert_eq!(tier.of(&scenario("C-0002#1")), Some(UNBOUND));
    assert_eq!(tier.of(&scenario("C-0001")), None);
}

/// The listing is what a run prints of what it left out: the tier's
/// counts, each tag with why, its scenarios in file order and how they
/// ended when run on their own; and, where the build leaves bound
/// scenarios unrun, which.
#[test]
fn the_listing_counts_and_names_what_was_left_out() {
    let fs = fixture();
    let tier = tier(&[
        ("C-0004", UNBOUND),
        ("C-0002#3", DIVERGENCE),
        ("C-0001", UNBOUND),
    ]);
    let ended = [
        ("C-0001".to_string(), UNBOUND, Ending::Unbound),
        ("C-0004".to_string(), UNBOUND, Ending::Failed),
        ("C-0002#3".to_string(), DIVERGENCE, Ending::Passed),
    ];
    assert_eq!(
        tier.listing(&fs, Path::new(TIER_DIR), &ended, &["C-0003", "C-0002#1"]),
        "fixture: 6 scenarios (outline rows counted), 3 bound (2 not run in this build: C-0003 C-0002#1), 3 tagged\n\
         \x20 @divergence_elsewhere (1): it is done otherwise\n\
         \x20   C-0002#3\n\
         \x20   ran: 0 at a step no binding matches, 0 at a failing step, 1 passed\n\
         \x20 @unbound (2): no step binding drives it yet\n\
         \x20   C-0001 C-0004\n\
         \x20   ran: 1 at a step no binding matches, 1 at a failing step, 0 passed\n"
    );
    assert_eq!(
        tier.listing(&fs, Path::new(TIER_DIR), &[], &[]),
        "fixture: 6 scenarios (outline rows counted), 3 bound, 3 tagged\n\
         \x20 @divergence_elsewhere (1): it is done otherwise\n\
         \x20   C-0002#3\n\
         \x20   ran: 0 at a step no binding matches, 0 at a failing step, 0 passed\n\
         \x20 @unbound (2): no step binding drives it yet\n\
         \x20   C-0001 C-0004\n\
         \x20   ran: 0 at a step no binding matches, 0 at a failing step, 0 passed\n"
    );
}

/// A tagged scenario that passes is named, with the tag to remove: a tag
/// whose scenario passes hides nothing, and left in place it keeps the
/// scenario out of the run that would catch it failing again. One that
/// fails, at a step no binding matches or at a bound step, is not named.
#[test]
fn a_tagged_scenario_that_passes_is_named() {
    let ended = [
        ("C-0001".to_string(), UNBOUND, Ending::Passed),
        ("C-0002".to_string(), UNBOUND, Ending::Unbound),
        ("C-0003#2".to_string(), PENDING, Ending::Failed),
        ("C-0004#1".to_string(), PENDING, Ending::Passed),
    ];
    assert_eq!(
        stale(&ended),
        [
            "C-0001 passes, so its tag @unbound no longer holds: bind it (take its row out of tags::TAGGED)",
            "C-0004#1 passes, so its tag @pending_shape no longer holds: bind it (take its row out of tags::TAGGED)",
        ]
    );
}

/// Only a scenario whose every step passed is a pass, the one ending that
/// makes a tag stale: a skipped step matched no binding, and a failed step
/// or before hook is a failure.
#[test]
fn a_scenarios_ending_is_how_its_run_finished() {
    assert_eq!(Ending::of(&ScenarioFinished::StepPassed), Ending::Passed);
    assert_eq!(Ending::of(&ScenarioFinished::StepSkipped), Ending::Unbound);
    let failed = ScenarioFinished::StepFailed(None, None, StepError::NotFound);
    assert_eq!(Ending::of(&failed), Ending::Failed);
    let hook = ScenarioFinished::BeforeHookFailed(Arc::new(()));
    assert_eq!(Ending::of(&hook), Ending::Failed);
}

/// Every scenario of a tier carries one ID: one without could be neither
/// tagged nor named by a stale tag.
#[test]
fn every_scenario_of_the_fixture_has_one_id() {
    tier(&[]).check_ids(&fixture(), Path::new(TIER_DIR));
}

/// A scenario without an ID fails the check, naming it.
#[test]
#[should_panic(expected = "Unidentified: [\"slow\"]")]
fn a_scenario_without_an_id_fails_the_check() {
    tier(&[]).check_ids(&fixture(), Path::new(UNIDENTIFIED_DIR));
}

/// A tag naming a scenario's ID or one of its rows holds.
#[test]
fn a_tag_naming_a_scenario_or_its_row_holds() {
    tier(&[("C-0001", UNBOUND), ("C-0002#3", UNBOUND)])
        .check_names(&fixture(), Path::new(TIER_DIR));
}

/// A tag naming no scenario hides nothing: it is a typo or a scenario the
/// spec dropped, and fails the check.
#[test]
#[should_panic(expected = "C-9999 is no scenario of the tier")]
fn a_tag_naming_no_scenario_fails_the_check() {
    tier(&[("C-0001", UNBOUND), ("C-9999", UNBOUND)]).check_names(&fixture(), Path::new(TIER_DIR));
}

/// A row past an outline's last fails the check as no scenario.
#[test]
#[should_panic(expected = "C-0002#4 is no scenario of the tier")]
fn a_tag_naming_a_row_past_the_last_fails_the_check() {
    tier(&[("C-0002#4", UNBOUND)]).check_names(&fixture(), Path::new(TIER_DIR));
}

/// A scenario tagged twice has two whys, only one of which is ever read.
#[test]
#[should_panic(expected = "C-0001 is tagged twice")]
fn a_scenario_tagged_twice_fails_the_check() {
    tier(&[
        ("C-0001", UNBOUND),
        ("C-0004", UNBOUND),
        ("C-0001", DIVERGENCE),
    ])
    .check_names(&fixture(), Path::new(TIER_DIR));
}

/// A tag is of one of its tier's kinds, each of which says what the tag
/// means.
#[test]
fn a_tag_of_the_tiers_kinds_holds() {
    tier(&[("C-0001", UNBOUND), ("C-0004", DIVERGENCE)]).check_kinds();
}

/// A tag of a kind its tier does not take fails the check, naming it.
#[test]
#[should_panic(expected = "C-0004: pending_shape")]
fn a_tag_of_another_kind_fails_the_check() {
    tier(&[("C-0001", UNBOUND), ("C-0004", PENDING)]).check_kinds();
}

/// A tier that is not there is a runner pointed at the wrong place: it
/// fails, naming the directory, rather than listing no scenario.
#[test]
#[should_panic(expected = "the tier /missing")]
fn a_missing_tier_fails_naming_it() {
    tier(&[]).check_ids(&fixture(), Path::new("/missing"));
}
