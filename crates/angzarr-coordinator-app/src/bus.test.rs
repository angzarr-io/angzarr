use angzarr_embedded::angzarr_ports::metrics::{Measure, Recorder};

use super::*;

/// Why: a full place stops the handler for every stream, so the word of it comes while
/// there is time to mend the streams that wait, and not before there is a reason.
#[test]
fn the_alert_comes_at_half() {
    let taken = [0, 49_999, 50_000, 100_000].map(|unanswered| half_taken(unanswered, 100_000));
    assert_eq!(taken, [false, false, true, true]);
}

/// Why (C-2500): a server that is started again calls nobody at night, and one that stays
/// away does, from the first try on that fails after that.
// @spec BUS-AWAY-001
#[test]
fn rabbitmq_is_away_once_the_quick_tries_are_spent() {
    let mut away = Away::default();
    let tried = [100_000, 104_999, 105_000, 200_000];
    let stays = tried.map(|now| away.stays(Duration::from_millis(now)));
    assert_eq!(stays, [false, false, true, true]);
}

/// What is measured of `system` once it was told all of `changes`.
async fn measured(changes: Changes) -> Vec<Measure> {
    let recorder = Arc::new(Recorder::new());
    let metrics = Arc::clone(&recorder) as Arc<dyn Metrics>;
    let time = Arc::new(angzarr_embedded_host::TokioTime::new());
    changes.measured(metrics, time).await;
    recorder.measures()
}

/// Why: the program knows what it is called, and so what it measures as, only from its
/// business process, which may come long after the broker. An outage before that is one
/// that an operator looks for too; and one that never stood was not lost.
// @spec MANAGE-MEASURE-005
#[tokio::test]
async fn a_loss_before_anything_is_measured_is_measured_too() {
    let (told, stands) = mpsc::unbounded_channel();
    for stands in [true, false, true] {
        told.send(stands).expect("open");
    }
    drop(told);
    let rabbit = measured(Changes::OfRabbit(stands)).await;
    let (told, events) = mpsc::unbounded_channel();
    use async_nats::Event::{Connected, Disconnected};
    for event in [Connected, Disconnected, Connected] {
        told.send(event).expect("open");
    }
    drop(told);
    let nats = measured(Changes::OfNats(events)).await;
    for (measures, system, why) in [
        (rabbit, "rabbitmq", "angzarr-bus-rabbitmq-lost"),
        (nats, "nats", "angzarr-bus-nats-disconnected"),
    ] {
        let system = system.to_string();
        let connected = |connected| Measure::BusConnected {
            system: system.clone(),
            connected,
        };
        let lost = Measure::BusDisconnected {
            system: system.clone(),
            why: why.to_string(),
        };
        let expected = [
            connected(false),
            connected(true),
            connected(false),
            lost,
            connected(true),
        ];
        assert_eq!(measures, expected);
    }
}

/// What a program leaves with a server when it leaves NATS: one message handed to the
/// client, and then at once its end, the runtime with it.
fn sent_at_the_end(at: std::net::SocketAddr) {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_all().build().expect("a runtime");
    runtime.block_on(async {
        let client = async_nats::connect(at.to_string()).await;
        let client = client.expect("connected");
        let transport = NatsTransport::new(client.clone(), <_>::default());
        let joined = Joined {
            publishes: Arc::new(transport.clone()),
            feeds: Arc::new(transport.clone()),
            keeper: tokio::spawn(async {}),
            nats: Some((client.clone(), transport)),
            watch: None,
            changes: None,
            measures: None,
            time: Arc::new(angzarr_embedded_host::TokioTime::new()),
        };
        let sent = client.publish("done", "last".into()).await;
        sent.expect("handed over");
        joined.left(WITHIN).await;
    });
}

/// Why: an answer to the broker is only handed to the client. Were the program to end at
/// once, the broker would never have it and would bring the event again.
#[test]
fn what_is_answered_last_reaches_nats() {
    use std::io::{BufRead as _, BufReader, Write as _};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bound");
    let at = listener.local_addr().expect("an address");
    let server = std::thread::spawn(move || {
        let (mut connection, _) = listener.accept().expect("accepted");
        let info = "INFO {\"server_id\":\"x\",\"version\":\"2.14.0\",\"max_payload\":1024}\r\n";
        connection.write_all(info.as_bytes()).expect("sent");
        let lines = BufReader::new(connection.try_clone().expect("the same")).lines();
        let mut heard = Vec::new();
        for line in lines.map_while(Result::ok) {
            if line == "PING" {
                // Closed where the client has gone.
                let _ = connection.write_all(b"PONG\r\n");
            }
            heard.push(line);
        }
        heard
    });
    sent_at_the_end(at);
    let heard = server.join().expect("served");
    assert!(heard.iter().any(|line| line == "last"), "{heard:?}");
}
