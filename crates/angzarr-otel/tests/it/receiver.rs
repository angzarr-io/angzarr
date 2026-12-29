//! A collector: a server that takes what OpenTelemetry sends, over gRPC and over HTTP, and
//! shows what it was sent. It reads the messages by the numbers of their fields, as no
//! crate here has their types.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use prost::bytes::{Buf as _, BufMut as _};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::body::Body;
use tonic::codec::{
    Codec, CompressionEncoding, DecodeBuf, Decoder, EnabledCompressionEncodings, EncodeBuf, Encoder,
};
use tonic::codegen::{Service, http};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::transport::Server;
use tonic::{Code, Request, Response, Status};

/// Longer than anything here takes: how a broken build fails, never how a test passes.
const SAFETY_NET: Duration = Duration::from_secs(100);

/// What `seen` sees, once it does; `what` it is.
pub async fn until<T>(what: &str, seen: impl Fn() -> Option<T>) -> T {
    let looked = async {
        loop {
            if let Some(seen) = seen() {
                return seen;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let seen = tokio::time::timeout(SAFETY_NET, looked).await;
    seen.unwrap_or_else(|_| panic!("not in time: {what}"))
}

/// One message that was sent.
#[derive(Clone, Debug)]
pub struct Got {
    pub is_traces: bool,
    pub authorization: Option<String>,
    pub was_zipped: bool,
    body: Vec<u8>,
}

/// What it does with a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Does {
    Take,
    /// It answers that whoever sends may not, and quotes what he showed.
    Refuse,
    /// It never answers.
    Hang,
}

#[derive(Clone)]
pub struct Collector {
    pub at: SocketAddr,
    pub is_grpc: bool,
    got: Arc<Mutex<Vec<Got>>>,
    does: Arc<Mutex<Does>>,
}

impl Collector {
    fn on(listener: &TcpListener, is_grpc: bool) -> Collector {
        Collector {
            at: listener.local_addr().expect("bound"),
            is_grpc,
            got: Arc::default(),
            does: Arc::new(Mutex::new(Does::Take)),
        }
    }

    /// One that is sent to over gRPC, by a server that `with` makes its own.
    pub async fn grpc(with: impl FnOnce(Server) -> Server) -> Collector {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bound");
        Collector::grpc_on(listener, with)
    }

    pub fn grpc_on(listener: TcpListener, with: impl FnOnce(Server) -> Server) -> Collector {
        let collector = Collector::on(&listener, true);
        let served = with(Server::builder())
            .add_service(Of::<true>(collector.clone()))
            .add_service(Of::<false>(collector.clone()))
            .serve_with_incoming(TcpListenerStream::new(listener));
        tokio::spawn(async move { served.await.expect("served") });
        collector
    }

    /// One that is sent to over HTTP.
    pub async fn http() -> Collector {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bound");
        let collector = Collector::on(&listener, false);
        let serves = collector.clone();
        tokio::spawn(async move {
            while let Ok((caller, _)) = listener.accept().await {
                tokio::spawn(serves.clone().answers(caller));
            }
        });
        collector
    }

    pub fn does(&self, does: Does) {
        *self.does.lock().expect("no test panics here") = does;
    }

    /// All that it was sent, whatever it did with it.
    pub fn got(&self) -> Vec<Got> {
        self.got.lock().expect("no test panics here").clone()
    }

    /// What `seen` sees in what it was sent, once it does.
    pub async fn sees<T>(&self, what: &str, seen: impl Fn(&[Got]) -> Option<T>) -> T {
        until(what, || seen(&self.got())).await
    }

    /// `got` kept, and what is done with it.
    async fn keeps(&self, got: Got) -> Does {
        let does = *self.does.lock().expect("no test panics here");
        self.got.lock().expect("no test panics here").push(got);
        if does == Does::Hang {
            std::future::pending::<()>().await;
        }
        does
    }

    /// The requests of one connection, each answered.
    async fn answers(self, caller: TcpStream) {
        let mut caller = BufReader::new(caller);
        loop {
            let mut head = Vec::new();
            loop {
                let mut line = String::new();
                if caller.read_line(&mut line).await.unwrap_or(0) == 0 {
                    return;
                }
                match line.trim_end() {
                    "" => break,
                    line => head.push(line.to_string()),
                }
            }
            let header = |name: &str| {
                let of = |line: &String| {
                    let (known, value) = line.split_once(':')?;
                    let is_it = known.eq_ignore_ascii_case(name);
                    is_it.then(|| value.trim().to_string())
                };
                head.iter().find_map(of)
            };
            let length = header("content-length").expect("one that says its length");
            let mut body = vec![0; length.parse().expect("a number")];
            caller.read_exact(&mut body).await.expect("the whole of it");
            let got = Got {
                is_traces: match head[0].as_str() {
                    "POST /v1/traces HTTP/1.1" => true,
                    "POST /v1/metrics HTTP/1.1" => false,
                    other => panic!("{other}"),
                },
                authorization: header("authorization"),
                was_zipped: header("content-encoding").is_some(),
                body,
            };
            let quoted = format!("{:?}", got.authorization);
            let (status, answer) = match self.keeps(got).await {
                Does::Refuse => ("401 Unauthorized", quoted),
                _ => ("200 OK", String::new()),
            };
            let length = answer.len();
            let answer = format!("HTTP/1.1 {status}\r\ncontent-length: {length}\r\n\r\n{answer}");
            caller.write_all(answer.as_bytes()).await.expect("answered");
        }
    }
}

/// The one service of OpenTelemetry's for traces, or for measures.
#[derive(Clone)]
struct Of<const TRACES: bool>(Collector);

impl NamedService for Of<true> {
    const NAME: &'static str = "opentelemetry.proto.collector.trace.v1.TraceService";
}

impl NamedService for Of<false> {
    const NAME: &'static str = "opentelemetry.proto.collector.metrics.v1.MetricsService";
}

type Answered<T> = Pin<Box<dyn Future<Output = T> + Send>>;

impl<const TRACES: bool> Service<http::Request<Body>> for Of<TRACES> {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Answered<Result<Self::Response, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, asked: http::Request<Body>) -> Self::Future {
        let of = self.clone();
        let mut zipped = EnabledCompressionEncodings::default();
        zipped.enable(CompressionEncoding::Gzip);
        let was_zipped = asked.headers().contains_key("grpc-encoding");
        Box::pin(async move {
            let mut grpc = Grpc::new(Raw).apply_compression_config(zipped, zipped);
            Ok(grpc
                .unary(
                    Keeps::<TRACES> {
                        of: of.0,
                        was_zipped,
                    },
                    asked,
                )
                .await)
        })
    }
}

struct Keeps<const TRACES: bool> {
    of: Collector,
    was_zipped: bool,
}

impl<const TRACES: bool> UnaryService<Vec<u8>> for Keeps<TRACES> {
    type Response = Vec<u8>;
    type Future = Answered<Result<Response<Vec<u8>>, Status>>;

    fn call(&mut self, sent: Request<Vec<u8>>) -> Self::Future {
        let shown = sent.metadata().get_all("authorization").iter();
        let shown: Vec<_> = shown.map(|one| one.to_str().expect("text")).collect();
        assert!(shown.len() < 2, "sent twice");
        let got = Got {
            is_traces: TRACES,
            authorization: shown.first().map(ToString::to_string),
            was_zipped: self.was_zipped,
            body: sent.into_inner(),
        };
        let quoted = format!("{:?}", got.authorization);
        let of = self.of.clone();
        Box::pin(async move {
            match of.keeps(got).await {
                Does::Refuse => Err(Status::new(Code::Unauthenticated, quoted)),
                _ => Ok(Response::new(Vec::new())),
            }
        })
    }
}

/// A message as its bytes.
struct Raw;

impl Codec for Raw {
    type Encode = Vec<u8>;
    type Decode = Vec<u8>;
    type Encoder = Raw;
    type Decoder = Raw;

    fn encoder(&mut self) -> Raw {
        Raw
    }

    fn decoder(&mut self) -> Raw {
        Raw
    }
}

impl Encoder for Raw {
    type Item = Vec<u8>;
    type Error = Status;

    fn encode(&mut self, message: Vec<u8>, into: &mut EncodeBuf<'_>) -> Result<(), Status> {
        into.put_slice(&message);
        Ok(())
    }
}

impl Decoder for Raw {
    type Item = Vec<u8>;
    type Error = Status;

    fn decode(&mut self, from: &mut DecodeBuf<'_>) -> Result<Option<Vec<u8>>, Status> {
        let mut message = vec![0; from.remaining()];
        from.copy_to_slice(&mut message);
        Ok(Some(message))
    }
}

/// A step that was sent.
#[derive(Clone, Debug)]
pub struct Step {
    pub name: String,
    pub attributes: BTreeMap<String, String>,
    /// How many lines of the log came with it.
    pub lines: usize,
}

/// One value of a measure, or what a histogram counted.
#[derive(Clone, Debug)]
pub struct Point {
    pub measure: String,
    pub attributes: BTreeMap<String, String>,
    pub value: u64,
}

impl Got {
    /// Who sent it: his attributes.
    pub fn sender(&self) -> BTreeMap<String, String> {
        // resource_spans or resource_metrics, its resource.
        let sender = all(&self.body, &[1, 1]);
        attributes(&sender[0], 1)
    }

    pub fn steps(&self) -> Vec<Step> {
        if !self.is_traces {
            return Vec::new();
        }
        // resource_spans, scope_spans, spans.
        let steps = all(&self.body, &[1, 2, 2]);
        let step = |step: &Vec<u8>| Step {
            name: text(step, 5),
            attributes: attributes(step, 9),
            lines: all(step, &[11]).len(),
        };
        steps.iter().map(step).collect()
    }

    pub fn points(&self) -> Vec<Point> {
        if self.is_traces {
            return Vec::new();
        }
        // resource_metrics, scope_metrics, metrics.
        let measures = all(&self.body, &[1, 2, 2]);
        let points = measures.iter().flat_map(|measure| {
            // A gauge's or a sum's as_int, or a histogram's count, and its attributes.
            [(5, 6, 7), (7, 6, 7), (9, 4, 9)]
                .into_iter()
                .flat_map(move |(kind, value, said)| {
                    all(measure, &[kind, 1])
                        .into_iter()
                        .map(move |point| Point {
                            measure: text(measure, 1),
                            attributes: attributes(&point, said),
                            value: number_of(&point, value),
                        })
                })
        });
        points.collect()
    }

    /// Whether `text` is in it anywhere.
    pub fn holds(&self, text: &str) -> bool {
        self.body
            .windows(text.len())
            .any(|part| part == text.as_bytes())
    }
}

/// The messages in `message` that `path`, the numbers of fields one in the other, leads to.
fn all(message: &[u8], path: &[u64]) -> Vec<Vec<u8>> {
    let mut found = vec![message.to_vec()];
    for number in path {
        let within = found.iter().flat_map(|message| fields(message));
        let named = within.filter_map(|(field, value)| match value {
            Value::Bytes(bytes) if field == *number => Some(bytes),
            _ => None,
        });
        found = named.collect();
    }
    found
}

fn text(message: &[u8], number: u64) -> String {
    let text = all(message, &[number]).pop().unwrap_or_default();
    String::from_utf8(text).expect("text")
}

fn number_of(message: &[u8], number: u64) -> u64 {
    let found = fields(message).into_iter().find_map(|field| match field {
        (field, Value::Number(value)) if field == number => Some(value),
        _ => None,
    });
    found.unwrap_or_default()
}

/// The attributes in the field `number` that are texts.
fn attributes(message: &[u8], number: u64) -> BTreeMap<String, String> {
    let all = all(message, &[number]);
    let one = |one: &Vec<u8>| {
        let value = self::all(one, &[2]).pop().unwrap_or_default();
        (text(one, 1), text(&value, 1))
    };
    all.iter().map(one).collect()
}

/// One number or one text of a message.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Value {
    Number(u64),
    Bytes(Vec<u8>),
}

/// The fields of `message`, each with its number.
fn fields(mut message: &[u8]) -> Vec<(u64, Value)> {
    fn taken<'a>(message: &mut &'a [u8], count: usize) -> &'a [u8] {
        let (taken, rest) = message.split_at(count);
        *message = rest;
        taken
    }
    fn number(message: &mut &[u8]) -> u64 {
        let mut number = 0;
        for place in 0.. {
            let byte = taken(message, 1)[0];
            number |= u64::from(byte & 0x7f) << (7 * place);
            if byte < 0x80 {
                break;
            }
        }
        number
    }
    let mut fields = Vec::new();
    while !message.is_empty() {
        let key = number(&mut message);
        let value = match key & 7 {
            0 => Value::Number(number(&mut message)),
            1 => {
                let eight = taken(&mut message, 8).try_into().expect("eight");
                Value::Number(u64::from_le_bytes(eight))
            }
            2 => {
                let length = usize::try_from(number(&mut message)).expect("a length");
                Value::Bytes(taken(&mut message, length).to_vec())
            }
            5 => {
                let four = taken(&mut message, 4).try_into().expect("four");
                Value::Number(u64::from(u32::from_le_bytes(four)))
            }
            other => panic!("no such field: {other}"),
        };
        fields.push((key >> 3, value));
    }
    fields
}
