//! The harness's own pipeline: it exists so a broken fixture build (the
//! fixture protos compiled, the framework types extern-pathed to the
//! router's, the descriptor pool, the txtpb parse) fails here, at its
//! cause, rather than as every scenario's step failing at once.

use super::*;

/// The request skeleton parses into the router's own HandleRequest: its
/// cover, its client provenance and its IncreaseBy payload.
#[test]
fn parses_the_increase_request_skeleton() {
    let req: cpb::HandleRequest = parse_txtpb(HANDLE_REQUEST, SKEL_INCREASE);
    let book = req.command.expect("a command book");
    assert_eq!(book.cover.as_ref().expect("cover").aggregate, "counter");
    let page = book.page.expect("page");
    assert!(matches!(
        page.provenance,
        Some(pb::command_page::Provenance::Client(_))
    ));
    let any = page.payload.expect("command any");
    assert!(any.type_url.ends_with("test.counter.IncreaseBy"));
}
