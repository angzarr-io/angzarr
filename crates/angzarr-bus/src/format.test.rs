use angzarr_proto::v1::{EventPage, Serialization};

use super::{is_said, of};

fn written(format: Option<&str>) -> EventPage {
    EventPage {
        serialization: format.map(|format| Serialization {
            format: format.to_string(),
        }),
        ..EventPage::default()
    }
}

/// Why (PLATFORM-FORMAT-001, ruling 743): whoever reads a broker with other tools has the
/// header alone to go by. So it is never left to him to know what a missing name means.
#[test]
fn every_event_has_a_name_for_its_format() {
    for (format, name) in [
        (None, "protobuf"),
        (Some(""), "protobuf"),
        (Some("protobuf"), "protobuf"),
        (Some("json"), "json"),
        (Some("a format of their own"), "a format of their own"),
    ] {
        assert_eq!(of(&written(format)), name);
    }
}

/// Why: no name means protobuf wherever one is read, so a message without the header is as good
/// as one that says so. Content read in another format than it was written in would be damage
/// that nobody sees, so a header that says something else than its event is never passed over.
#[test]
fn a_header_says_what_its_event_says_or_is_wrong() {
    for protobuf in [None, Some(""), Some("protobuf")] {
        for said in [None, Some(""), Some("protobuf")] {
            assert!(is_said(&written(protobuf), said), "{protobuf:?} {said:?}");
        }
        assert!(!is_said(&written(protobuf), Some("json")));
        assert!(!is_said(&written(Some("json")), protobuf));
    }
    assert!(is_said(&written(Some("json")), Some("json")));
    assert!(!is_said(&written(Some("json")), Some("JSON")));
}
