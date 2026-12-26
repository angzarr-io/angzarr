//! The wire `UUID` boundary helpers and the UUIDv5 derivations
//! (types.proto, `uuid` and `derived_ids` regions). Expected derived values
//! were computed independently with Python's `uuid.uuid5`, and match the
//! examples documented in the proto.

use angzarr_proto::ids::{
    callback_key, callback_output_id, compute_root, external_fact_id, marked_fact_id, reaction_id,
    trigger_key, Placed, UuidError, COMMAND_NAMESPACE, FACT_CORRELATION_NAMESPACE, ROOT_NAMESPACE,
};
use angzarr_proto::uuid::Uuid as RustUuid;
use angzarr_proto::v1::{Cover, EventRef, Sequence, Uuid};

const TEXT: &str = "01920c8e-7b3a-7cc2-9f4e-5a1b2c3d4e5f";
const BYTES: [u8; 16] = [
    0x01, 0x92, 0x0c, 0x8e, 0x7b, 0x3a, 0x7c, 0xc2, 0x9f, 0x4e, 0x5a, 0x1b, 0x2c, 0x3d, 0x4e, 0x5f,
];

#[test]
fn the_namespaces_are_the_documented_values() {
    assert_eq!(
        ROOT_NAMESPACE.to_string(),
        "d4741b1a-52cd-43cf-add1-3dbb9615510b"
    );
    assert_eq!(
        FACT_CORRELATION_NAMESPACE.to_string(),
        "e9ef0ae2-6fc6-4c14-b713-ef03971dd867"
    );
    assert_eq!(
        COMMAND_NAMESPACE.to_string(),
        "e2c9f744-9fe1-4b4b-bfee-ae514dde293b"
    );
    assert_ne!(ROOT_NAMESPACE, FACT_CORRELATION_NAMESPACE);
    assert_ne!(ROOT_NAMESPACE, COMMAND_NAMESPACE);
    assert_ne!(FACT_CORRELATION_NAMESPACE, COMMAND_NAMESPACE);
}

#[test]
fn text_round_trips_through_canonical_lowercase() {
    let id: Uuid = TEXT.parse().unwrap();
    assert_eq!(id.value[..], BYTES);
    assert_eq!(id.to_string(), TEXT);

    // Input accepts either case; output is always lowercase.
    let upper: Uuid = TEXT.to_uppercase().parse().unwrap();
    assert_eq!(upper, id);
    assert_eq!(upper.to_string(), TEXT);
}

#[test]
fn only_the_hyphenated_form_parses() {
    for bad in [
        "",
        "01920c8e7b3a7cc29f4e5a1b2c3d4e5f",              // simple
        "{01920c8e-7b3a-7cc2-9f4e-5a1b2c3d4e5f}",        // braced
        "urn:uuid:01920c8e-7b3a-7cc2-9f4e-5a1b2c3d4e5f", // URN
        "01920c8e-7b3a-7cc2-9f4e-5a1b2c3d4e5g",          // not hex
        "01920c8e7-b3a-7cc2-9f4e-5a1b2c3d4e5f",          // misplaced hyphen
        "invalid-uuid:00",                               // the malformed display
    ] {
        assert_eq!(bad.parse::<Uuid>(), Err(UuidError::Text), "{bad:?}");
    }
}

#[test]
fn bytes_and_uuid_crate_conversions_are_lossless() {
    let id = Uuid::from(BYTES);
    assert_eq!(id, Uuid::from_bytes(BYTES));
    assert_eq!(<[u8; 16]>::try_from(&id), Ok(BYTES));
    assert!(id.is_well_formed());

    let rust = RustUuid::try_from(&id).unwrap();
    assert_eq!(rust.as_bytes(), &BYTES);
    assert_eq!(Uuid::from(rust), id);
}

#[test]
fn a_malformed_wire_value_is_reported_and_never_canonical() {
    for len in [0usize, 15, 17] {
        let id = Uuid {
            value: vec![0xab; len].into(),
        };
        assert!(!id.is_well_formed());
        assert_eq!(id.to_bytes(), Err(UuidError::Length(len)));
        assert_eq!(RustUuid::try_from(&id), Err(UuidError::Length(len)));
        let shown = id.to_string();
        assert_eq!(shown, format!("invalid-uuid:{}", "ab".repeat(len)));
        assert!(shown.parse::<Uuid>().is_err());
    }
}

#[test]
fn compute_root_is_uuidv5_of_aggregate_colon_key() {
    let root = compute_root("player", "alice@example.com").unwrap();
    assert_eq!(root.to_string(), "cfe936c0-2912-5ca9-96e6-f37c0b441759");
    // Version 5, RFC 9562 variant.
    assert_eq!(root.value[6] >> 4, 5);
    assert_eq!(root.value[8] >> 6, 0b10);

    // The key may hold ':'; the aggregate may not.
    assert_eq!(
        compute_root("orders", "a:b").unwrap().to_string(),
        "83100d05-781b-57aa-810f-d03c4de94c2a"
    );
    assert_eq!(
        compute_root("orders:a", "b"),
        Err(UuidError::AggregateContainsColon)
    );

    // Deterministic, and the aggregate separates keys.
    assert_eq!(compute_root("player", "x"), compute_root("player", "x"));
    assert_ne!(compute_root("player", "x"), compute_root("table", "x"));
}

#[test]
fn an_external_facts_id_is_uuidv5_of_external_id_in_its_own_namespace() {
    let id = external_fact_id("pi_1234");
    assert_eq!(id.to_string(), "917f26ae-ea2e-58af-86de-77013a69617e");
    assert_eq!(id.value[6] >> 4, 5);
    assert_ne!(id, external_fact_id("pi_1235"));

    // The same name never yields a root: the namespaces differ.
    let name_also_a_root = external_fact_id("player:alice@example.com");
    assert_eq!(
        name_also_a_root.to_string(),
        "2ec2813e-ec7f-5921-8931-a86b44493ffc"
    );
    assert_ne!(
        Some(name_also_a_root),
        compute_root("player", "alice@example.com").ok()
    );
}

/// Why (C-1720, identity-and-streams.md §3.3): every coordinator, whatever it is
/// written in, must derive one id from the same fact, or a repeat that reaches
/// another release is recorded twice. The values are the encoding's own, worked
/// out apart from this code. A field of each wire type; an unmarked field and one
/// that is not set count for nothing.
#[test]
fn a_fact_without_an_external_id_has_the_id_its_marked_fields_make() {
    let root: Uuid = "01920c8e-7b3a-7cc2-9f4e-5a1b2c3d4e5f".parse().unwrap();
    let id = |payload: &[u8], parts: &[u32]| {
        let id = marked_fact_id("shop", &root, "prices.v1.RecordPriceSeen", payload, parts);
        id.map(|id| id.to_string())
    };
    // Its shop, "north"; its day, 3; when it was sent, 12.
    let seen = [&[0x0a, 5][..], b"north", &[0x10, 3, 0x18, 12]].concat();
    let north_3 = Some("530e377f-0870-5340-a5d0-827948dba81a".to_string());
    assert_eq!(id(&seen, &[1, 2]), north_3);
    assert_eq!(id(&seen, &[1, 2, 7]), north_3, "a field that is not set");
    let north = Some("2f0536ad-d8db-54f8-b025-916ee83b683d".to_string());
    assert_eq!(id(&seen, &[1]), north);
    // A fixed64 of 1, a fixed32 of 2, and the string "ab".
    let mut fixed = vec![0x21, 1, 0, 0, 0, 0, 0, 0, 0, 0x2d, 2, 0, 0, 0];
    fixed.extend([0x32, 2, b'a', b'b']);
    let of_each = Some("ed8e9cd0-81a4-5116-bcce-2f7510c2e75a".to_string());
    assert_eq!(id(&fixed, &[4, 5, 6]), of_each);
    assert_eq!(id(&seen, &[]), None, "its type marks none");
    assert_eq!(id(&seen, &[7]), None, "none is set");
    assert_eq!(id(&[], &[1, 2]), None);
}

/// The id of the shop's fact `payload`, whose type marks `parts`.
fn shops_id(payload: &[u8], parts: &[u32]) -> Option<String> {
    let root: Uuid = TEXT.parse().unwrap();
    let id = marked_fact_id("shop", &root, "prices.v1.RecordPriceSeen", payload, parts);
    id.map(|id| id.to_string())
}

/// Why (identity-and-streams.md section 3.3): the bytes of a list do not say
/// where one element ends, and the order of a map is not fixed. Of a descriptor
/// that marks one all the same, the fact has no id and is refused, rather than
/// lost as the repeat of another or recorded twice.
#[test]
fn a_marked_field_that_is_there_more_than_once_makes_no_id() {
    let north = [&[0x0a, 5][..], b"north"].concat();
    // The strings "ab" and "c", and "a" and "bc".
    let lists = [
        [0x32, 2, b'a', b'b', 0x32, 1, b'c'],
        [0x32, 1, b'a', 0x32, 2, b'b', b'c'],
    ];
    for list in lists {
        let payload = [&north[..], &list].concat();
        assert_eq!(shops_id(&payload, &[1, 6]), None);
        assert!(shops_id(&payload, &[1]).is_some(), "it is not marked");
    }
}

/// Why: a group is a field as any other, and every decoder reads what is after
/// it. Read as the end of the message, it hides the parts behind it: two facts
/// that differ in them have one id, and the second is lost.
#[test]
fn a_group_does_not_hide_the_parts_after_it() {
    let north = [&[0x0a, 5][..], b"north"].concat();
    let north_3 = Some("530e377f-0870-5340-a5d0-827948dba81a".to_string());
    let groups: [&[u8]; 3] = [
        // Field 9: empty; holding a varint; holding a group and a string.
        &[0x4b, 0x4c],
        &[0x4b, 0x10, 4, 0x4c],
        &[0x4b, 0x53, 0x10, 4, 0x54, 0x12, 1, 0x4c, 0x4c],
    ];
    for group in groups {
        let payload = [&north[..], group, &[0x10, 3]].concat();
        assert_eq!(shops_id(&payload, &[1, 2]), north_3, "{group:?}");
    }
    // A part that is one is the bytes that it holds.
    let part = [0x4b, 0x08, 7, 0x4c];
    let id = shops_id(&part, &[9]);
    assert_eq!(id.as_deref(), Some("251098fa-f162-501c-a6f3-3e91a0747d72"));
}

/// Why: the numbers come from a descriptor that may be of another language's
/// making. A coordinator that is given them in another order, or one twice, makes
/// the same id.
#[test]
fn the_parts_make_one_id_in_whatever_order_they_are_listed() {
    let seen = [&[0x0a, 5][..], b"north", &[0x10, 3]].concat();
    let id = shops_id(&seen, &[1, 2]);
    assert!(id.is_some());
    assert_eq!(shops_id(&seen, &[2, 1]), id);
    assert_eq!(shops_id(&seen, &[1, 2, 1]), id);
}

const SCHEDULE: &str = "reminders.v1.ScheduleReminder";
const CANCEL: &str = "reminders.v1.CancelReminder";

/// The worked example's trigger: the list stream, sequence 7.
fn trigger() -> EventRef {
    EventRef {
        stream: Some(Cover {
            aggregate: "list".into(),
            root: Some(TEXT.parse().unwrap()),
            edition: None,
        }),
        sequence: Some(Sequence::at(7)),
    }
}

/// The worked example's target root.
fn target() -> Uuid {
    "0192a6b0-0000-7000-8000-000000000001".parse().unwrap()
}

/// The worked example's command: [`trigger`]'s first `ScheduleReminder`.
fn command() -> Uuid {
    "873812ef-90f2-55d2-af5f-5382ea3aaacc".parse().unwrap()
}

/// The message of `type_name` at `place` to the reminder `root`.
fn placed<'a>(root: &'a Uuid, type_name: &'a str, place: u32) -> Placed<'a> {
    Placed {
        aggregate: "reminder",
        root,
        type_name,
        place,
    }
}

fn v5(name: &str) -> Uuid {
    RustUuid::new_v5(&COMMAND_NAMESPACE, name.as_bytes()).into()
}

/// Why: every runtime derives the same id from the same message, or one sent
/// again by another runtime is recorded twice. The values are the
/// specification's own (identity-and-streams.md §3.2).
#[test]
fn reaction_id_matches_the_documented_worked_examples() {
    let root = target();
    let id = reaction_id(&trigger(), "reminders", placed(&root, SCHEDULE, 0)).unwrap();
    assert_eq!(id, command());
    assert_eq!(id.value[6] >> 4, 5);
    assert_eq!(id.value[8] >> 6, 0b10);

    // It is UUIDv5 of exactly the documented 151-byte name.
    let name = "4:list,36:01920c8e-7b3a-7cc2-9f4e-5a1b2c3d4e5f,1:7,9:reminders,\
        8:reminder,36:0192a6b0-0000-7000-8000-000000000001,\
        29:reminders.v1.ScheduleReminder,1:0,";
    assert_eq!(name.len(), 151);
    assert_eq!(id, v5(name));

    for (component, type_name, place, expected) in [
        (
            "reminders",
            SCHEDULE,
            1,
            "909ab22a-dfdc-5e1d-afdd-6fd131212a5e",
        ),
        (
            "reminders",
            CANCEL,
            0,
            "1701e540-0851-5fc4-bc9f-b192fa035f3a",
        ),
        // Netstrings: ':' and ',' in a component need no escaping.
        ("a,b:c", SCHEDULE, 0, "77efeb47-9c6d-5419-b81f-9d15dbaae45d"),
    ] {
        let id = reaction_id(&trigger(), component, placed(&root, type_name, place)).unwrap();
        assert_eq!(id.to_string(), expected, "{component} {type_name} {place}");
    }

    // Widest values: u64::MAX sequence, u32::MAX place.
    let mut wide = trigger();
    wide.sequence = Some(Sequence::at(u64::MAX));
    let id = reaction_id(&wide, "reminders", placed(&root, SCHEDULE, u32::MAX)).unwrap();
    assert_eq!(id.to_string(), "237c0328-45e2-5276-812d-4ac35d26416f");
}

/// A refusal callback's outputs take their ids from the command that came back
/// (decision 14.145, identity-and-streams.md §3.3): under the trigger, a
/// compensation of the type and to the stream of React's own output would be
/// answered DUPLICATE and never recorded.
#[test]
fn a_refusals_output_id_matches_the_documented_worked_examples() {
    let (root, refused) = (target(), command());
    let id = |place| {
        let output = placed(&root, CANCEL, place);
        callback_output_id(&refused, "reminders", output).unwrap()
    };
    assert_eq!(id(0).to_string(), "e4d8f882-2c8a-5f6a-9cd5-162fa0095f61");
    assert_eq!(id(1).to_string(), "b22ac24f-8854-5665-85d1-2eaf10d34ee2");
    // It is UUIDv5 of exactly the documented 138-byte name.
    let name = "36:873812ef-90f2-55d2-af5f-5382ea3aaacc,9:reminders,\
        8:reminder,36:0192a6b0-0000-7000-8000-000000000001,\
        27:reminders.v1.CancelReminder,1:0,";
    assert_eq!(name.len(), 138);
    assert_eq!(id(0), v5(name));
}

/// Why: a reactor hands the stable key of an event, or of a command that came
/// back, to the outside as its idempotency key: the output names with no
/// output, so the key is never the id of anything the reactor sends.
#[test]
fn a_reactors_key_is_its_output_name_without_the_output() {
    let id = trigger_key(&trigger(), "reminders").unwrap();
    let name = "4:list,36:01920c8e-7b3a-7cc2-9f4e-5a1b2c3d4e5f,1:7,9:reminders,";
    assert_eq!(id, v5(name));
    let refusal = callback_key(&command(), "reminders").unwrap();
    let name = "36:873812ef-90f2-55d2-af5f-5382ea3aaacc,9:reminders,";
    assert_eq!(refusal, v5(name));
    assert_eq!(trigger_key(&trigger(), ""), Err(UuidError::EmptyComponent));
    assert_eq!(callback_key(&command(), ""), Err(UuidError::EmptyComponent));
}

/// A command id or a target root that is not 16 bytes, or an empty component,
/// names no output.
#[test]
fn an_output_id_refuses_a_malformed_id_and_an_empty_component() {
    let short = Uuid {
        value: vec![1; 15].into(),
    };
    let (root, came_back) = (target(), command());
    let of = |command, component, root| {
        let output = placed(root, CANCEL, 0);
        callback_output_id(command, component, output)
    };
    assert_eq!(of(&short, "reminders", &root), Err(UuidError::Length(15)));
    assert_eq!(
        of(&came_back, "reminders", &short),
        Err(UuidError::Length(15))
    );
    assert_eq!(of(&came_back, "", &root), Err(UuidError::EmptyComponent));
    assert_eq!(
        reaction_id(&trigger(), "reminders", placed(&short, CANCEL, 0)),
        Err(UuidError::Length(15))
    );
}

/// Why: two different messages of one event with one id are one message to
/// their target, and the second is lost without a word.
#[test]
fn reaction_id_separates_every_input() {
    let root = target();
    let other_root: Uuid = TEXT.parse().unwrap();
    let first = placed(&root, SCHEDULE, 0);
    let base = reaction_id(&trigger(), "reminders", first).unwrap();
    let mut later = trigger();
    later.sequence = Some(Sequence::at(8));
    let mut other_aggregate = trigger();
    other_aggregate.stream.as_mut().unwrap().aggregate = "lists".into();
    let elsewhere = Placed {
        aggregate: "alarm",
        ..first
    };
    for other in [
        reaction_id(&later, "reminders", first),
        reaction_id(&other_aggregate, "reminders", first),
        reaction_id(&trigger(), "reminder", first),
        reaction_id(&trigger(), "reminders", elsewhere),
        reaction_id(&trigger(), "reminders", placed(&other_root, SCHEDULE, 0)),
        reaction_id(&trigger(), "reminders", placed(&root, CANCEL, 0)),
        reaction_id(&trigger(), "reminders", placed(&root, SCHEDULE, 1)),
    ] {
        assert_ne!(other.unwrap(), base);
    }
    // Deterministic, and never the fact id or root of the same text.
    assert_eq!(reaction_id(&trigger(), "reminders", first).unwrap(), base);
    assert_ne!(base, external_fact_id("reminders"));
}

#[test]
fn a_key_refuses_a_malformed_trigger() {
    assert_eq!(
        trigger_key(&EventRef::default(), "reminders"),
        Err(UuidError::MissingCause)
    );
    let mut unplaced = trigger();
    unplaced.sequence = None;
    assert_eq!(
        trigger_key(&unplaced, "reminders"),
        Err(UuidError::MissingCause)
    );
    let mut rootless = trigger();
    rootless.stream.as_mut().unwrap().root = None;
    assert_eq!(
        trigger_key(&rootless, "reminders"),
        Err(UuidError::MissingCause)
    );
    let mut short = trigger();
    short.stream.as_mut().unwrap().root = Some(Uuid {
        value: vec![1; 15].into(),
    });
    assert_eq!(trigger_key(&short, "reminders"), Err(UuidError::Length(15)));
}
