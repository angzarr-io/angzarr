use super::*;

const REACHES: [Reach; 3] = [Reach::None, Reach::Loopback, Reach::Ip];

fn admitting(arrival: Arrival) -> Vec<Reach> {
    REACHES
        .into_iter()
        .filter(|reach| arrival.admitted_by(*reach))
        .collect()
}

/// This machine reaches what is served to this machine or to the network,
/// and nothing served to none.
#[test]
fn a_loopback_arrival_is_admitted_by_loopback_and_ip_reach_and_not_by_none() {
    assert_eq!(admitting(Arrival::Loopback), [Reach::Loopback, Reach::Ip]);
    assert!(!Arrival::Loopback.admitted_by(Reach::None));
}

/// The network reaches only what is served to the network.
#[test]
fn an_ip_arrival_is_admitted_by_ip_reach_alone() {
    assert_eq!(admitting(Arrival::Ip), [Reach::Ip]);
}

/// Reach is ordered by how far it goes, and an aggregate nothing names is not
/// served.
#[test]
fn reach_is_ordered_and_defaults_to_none() {
    assert!(Reach::None < Reach::Loopback && Reach::Loopback < Reach::Ip);
    assert_eq!(Reach::default(), Reach::None);
}

#[test]
fn arrival_and_reach_are_their_args() {
    assert_eq!(Arrival::Loopback.as_str(), "loopback");
    assert_eq!(Arrival::Ip.as_str(), "ip");
    assert_eq!(Reach::None.as_str(), "none");
    assert_eq!(Reach::Loopback.as_str(), "loopback");
    assert_eq!(Reach::Ip.as_str(), "ip");
}

/// The log line names the aggregate, where the request arrived from and how
/// far the aggregate is served, as code and args.
#[test]
fn hidden_carries_aggregate_arrival_and_reach_for_the_log() {
    let hidden = Hidden {
        aggregate: "table".to_string(),
        arrival: Arrival::Ip,
        reach: Reach::None,
    };
    assert_eq!(hidden.code(), "angzarr-coordinator-hidden");
    assert_eq!(
        hidden.to_string(),
        "angzarr-coordinator-hidden aggregate=table arrival=ip reach=none"
    );
    let args: Vec<_> = hidden.args().into_iter().map(|(name, _)| name).collect();
    assert_eq!(args, ["aggregate", "arrival", "reach"]);
}

/// Why: an application's exposure is compared and listed: an aggregate
/// served to nobody is one never named, however it was written.
#[test]
fn an_aggregate_given_no_reach_is_one_never_named() {
    assert_eq!(
        Exposure::new([("hidden", Reach::None)]),
        Exposure::default()
    );
    assert_ne!(Exposure::new([("public", Reach::Ip)]), Exposure::default());
}

/// Why: this is the one decision of who may reach an aggregate, so it is
/// tested whole: every reach against every arrival, an aggregate given no
/// reach and one never named alike. A refusal says why, for the log: how
/// far the aggregate is served and where the call arrived.
#[test]
fn an_exposure_admits_an_arrival_as_far_as_the_aggregate_is_served() {
    let exposure = Exposure::new([
        ("public", Reach::Ip),
        ("inside", Reach::Loopback),
        ("hidden", Reach::None),
    ]);
    let table = [
        ("public", Arrival::Loopback, None),
        ("public", Arrival::Ip, None),
        ("inside", Arrival::Loopback, None),
        ("inside", Arrival::Ip, Some(Reach::Loopback)),
        ("hidden", Arrival::Loopback, Some(Reach::None)),
        ("hidden", Arrival::Ip, Some(Reach::None)),
        ("nobody", Arrival::Loopback, Some(Reach::None)),
        ("nobody", Arrival::Ip, Some(Reach::None)),
        ("", Arrival::Loopback, Some(Reach::None)),
    ];
    for (aggregate, arrival, refused_at) in table {
        let refused = refused_at.map(|reach| Hidden {
            aggregate: aggregate.to_string(),
            arrival,
            reach,
        });
        assert_eq!(
            exposure.admits(aggregate, arrival).err(),
            refused,
            "{aggregate} from {arrival:?}"
        );
    }
}
