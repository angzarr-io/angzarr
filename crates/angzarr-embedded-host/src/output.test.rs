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

/// A spawner that keeps each task it is handed, for the test to run.
#[derive(Default)]
struct Kept(std::sync::Mutex<Vec<angzarr_embedded::angzarr_ports::BoxFuture<'static, ()>>>);

impl Spawn for Kept {
    fn spawn(&self, task: angzarr_embedded::angzarr_ports::BoxFuture<'static, ()>) {
        self.0.lock().unwrap().push(task);
    }
}

/// A writer that refuses every write, as a full disk does.
struct Full;

impl AsyncWrite for Full {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        _: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::task::Poll::Ready(Err(std::io::Error::other("toy-disk-full")))
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

/// Why (silent-error audit F6): a copy of a child's output that fails
/// (the host's writer refuses, its disk full) ends the copy, and the pipe's
/// read end with it, so the child's next write may kill it; the supervisor
/// relaunches it, and the cause was never said. The failure is logged at
/// error under the child target, with the writer's text.
#[tokio::test]
async fn a_copy_of_a_childs_output_that_fails_is_logged() {
    let spawn = Kept::default();
    let read: &'static [u8] = b"a line of the child's\n";
    copied(
        &spawn,
        ("player", Stream::Stdout),
        Some(read),
        Some(Box::pin(Full)),
    );
    let task = spawn.0.lock().unwrap().pop().expect("a copy spawned");
    let logged = angzarr_embedded::testing::Logged::new();
    logged.during(task).await;

    let failed = logged.of(angzarr_embedded::log::CHILD);
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(failed[0].level.to_string(), "ERROR");
    assert_eq!(failed[0].field("component"), Some("player"));
    assert_eq!(failed[0].field("output"), Some("stdout"));
    assert!(
        failed[0]
            .field("ext_err_txt")
            .is_some_and(|t| t.contains("toy-disk-full")),
        "{failed:?}"
    );
}
