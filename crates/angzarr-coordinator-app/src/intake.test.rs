use angzarr_component_serve::coordinator;
use angzarr_embedded::testing::Intake as Ingester;
use angzarr_embedded_host::{TokioSpawn, TokioTime};
use test_dir::TestDir;

use super::*;

/// Why: the program asks where its feed stands as soon as it runs, before the coordinator
/// has its database or knows what the program is. Refused, the program would end, and
/// Kubernetes would wait longer each time before it started it again.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_that_comes_before_the_ingester_is_there_waits_for_it() {
    let dir = TestDir::new("coordinator-intake");
    let at = dir.path().join("coordinator").join("c.sock");
    let (spawn, time) = (Arc::new(TokioSpawn::current()), Arc::new(TokioTime::new()));
    let intake = Intake::bound(&at, spawn, time).await.expect("bound");
    let calls = coordinator(Some(at.clone().into())).expect("a path");
    let asked = PositionRequest {
        feed: "statement".to_string(),
    };
    let early = calls.clone();
    let brief = Deadline::within(Duration::from_millis(50));
    early.position(&asked, brief).await.expect_err("given up");
    let waits = tokio::spawn({
        let asked = asked.clone();
        async move { early.position(&asked, Deadline::NONE).await }
    });
    while intake.behind.receiver_count() < 2 {
        tokio::task::yield_now().await;
    }
    intake.answers(Ingester::new().standing_at("statement", 3_u64));
    let told = waits.await.expect("ran").expect("told");
    assert_eq!(told.position.expect("it stands").cursor, "3".as_bytes());

    intake.closed(Duration::ZERO).await.expect("closed");
    assert!(!at.exists());
    calls
        .position(&asked, Deadline::NONE)
        .await
        .expect_err("nobody is there");
}
