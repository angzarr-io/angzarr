//! A collector: a server that takes what OpenTelemetry sends, over gRPC and over HTTP, and
//! shows what it was sent ([`received`](crate::received)).

use std::convert::Infallible;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use prost::bytes::{Buf as _, BufMut as _};
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::body::Body;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::{Service, http};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::transport::Server;
use tonic::{Code, Request, Response, Status};

use crate::received::{Got, requests};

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
        let keeps = |got: Got| {
            let of = self.clone();
            async move {
                let quoted = format!("{:?}", got.authorization);
                match of.keeps(got).await {
                    Does::Refuse => ("401 Unauthorized", quoted),
                    _ => ("200 OK", String::new()),
                }
            }
        };
        requests(caller, keeps).await;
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
        Box::pin(async move {
            let mut grpc = Grpc::new(Raw);
            Ok(grpc.unary(Keeps::<TRACES> { of: of.0 }, asked).await)
        })
    }
}

struct Keeps<const TRACES: bool> {
    of: Collector,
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
