use super::*;

/// Why: a full place stops the handler for every stream, so the word of it comes while
/// there is time to mend the streams that wait, and not before there is a reason.
#[test]
fn the_alert_comes_at_half() {
    let taken = [0, 49_999, 50_000, 100_000].map(|unanswered| half_taken(unanswered, 100_000));
    assert_eq!(taken, [false, false, true, true]);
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
