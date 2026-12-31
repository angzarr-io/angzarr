use angzarr_build_alarms_app::adapters;
use angzarr_build_alarms_app::default_offer::DefaultOffer;
use angzarr_build_alarms_app::default_offer_deadline::DefaultOfferDeadline;

use super::*;

/// Why: an alarm that is set where no scheduler is goes nowhere, and only much later does
/// somebody miss what it was to start. The application must not run without it, and one that
/// sets none must run.
#[test]
fn only_what_sets_alarms_needs_the_scheduler() {
    let mut registry = Registry::with_more_to_come();
    registry
        .with(adapters::Offer(DefaultOffer::default()))
        .unwrap();
    assert_eq!(sets_alarms(&registry), None);
    registry
        .with(adapters::OfferDeadline(DefaultOfferDeadline))
        .unwrap();
    assert_eq!(sets_alarms(&registry), Some("policy-offer-deadline"));
}

/// Why: a name that is misspelt starts with nothing said, or with the wrong file, unless
/// what is not known is refused.
#[test]
fn the_file_may_be_named_and_nothing_else_is_taken() {
    let asked = |arguments: &[&str]| {
        let arguments: Vec<OsString> = arguments.iter().map(OsString::from).collect();
        match asked_for(&arguments) {
            Ok(Asked::Started(file)) => file.display().to_string(),
            Ok(Asked::Told(text)) => text,
            Err(why) => format!("refused: {why}"),
        }
    };
    assert_eq!(asked(&[]), "angzarr.yaml");
    assert_eq!(asked(&["shop/angzarr.yaml"]), "shop/angzarr.yaml");
    for help in ["--help", "-h"] {
        assert!(asked(&[help]).contains("Usage: angzarr-app [FILE]"));
    }
    for version in ["--version", "-V"] {
        assert!(asked(&[version]).starts_with("angzarr-app "));
    }
    for wrong in [&["--file"][..], &["a.yaml", "b.yaml"]] {
        let told = asked(wrong);
        assert!(
            told.starts_with("refused: ") && told.contains("--help"),
            "{told}"
        );
        assert!(told.contains(&wrong.join(" ")), "{told}");
    }
}

/// Why: a collector hears from several applications, all of them started by this one
/// program, whose own name would tell none from another.
#[test]
fn measures_are_under_the_name_of_the_file_s_folder() {
    let shop = test_dir::TestDir::new("shop");
    std::fs::write(shop.join(FILE), "").unwrap();
    let fs = Os::new(os::host(), shop.path()).unwrap();
    let own = shop.path().file_name().unwrap().to_string_lossy();
    assert_eq!(folder(&fs, Path::new(FILE)), own);
}
