use super::*;

/// The default keeps the host's output as it was: a child's stdout copied
/// to the host process's stderr (never its stdout, the application's
/// own), its stderr the host process's, for every component.
#[test]
fn the_default_copies_stdout_to_stderr_and_shares_stderr() {
    assert!(matches!(
        ToStderr.route("player", Stream::Stdout),
        Route::Into(_)
    ));
    assert!(matches!(
        ToStderr.route("player", Stream::Stderr),
        Route::Inherit
    ));
}

/// A route is the child's end of its stream: only a copied one is piped,
/// and only it has a writer to copy into.
#[test]
fn only_a_copied_stream_is_piped() {
    assert!(stdio(Route::Inherit).1.is_none());
    assert!(stdio(Route::Discard).1.is_none());
    assert!(stdio(Route::Into(Box::pin(tokio::io::sink()))).1.is_some());
}
