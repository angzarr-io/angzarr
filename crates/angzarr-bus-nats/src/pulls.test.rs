//! What ends a feed and what does not. That it asks for no more than it has room for is
//! the contract's (`tests/it/contract.rs`).

use super::goes_on;

/// Why: a server that is upgraded or a consumer that is led by another node now is there
/// again at once, and a feed that failed for it would make every host open every feed
/// again. A consumer that is gone never answers, and a feed that asked on would hide it.
#[test]
fn a_feed_goes_on_after_what_passes_and_ends_with_what_does_not() {
    let ended = |why: &str| goes_on(Err(format!("409, Some({why:?})").into()));
    for why in ["Leadership Change", "Server Shutdown"] {
        assert_eq!(ended(why), Ok(()));
    }
    assert_eq!(goes_on(Ok(())), Ok(()));
    let gone = ended("Consumer Deleted").expect_err("it is gone");
    assert!(gone.contains("Consumer Deleted"), "{gone}");
}
