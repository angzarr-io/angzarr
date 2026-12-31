//! What the build script of each proto crate with services shares
//! (`#[path]`): the Rust side of a service, written beside its messages.
//!
//! For each service of one answer to one thing:
//!
//! - **its trait**, named as the service is, in the package's own module: a
//!   method for each call, the spec's message in with a
//!   `angzarr_proto::Deadline`, the message or a `CodedError` out. It names
//!   no tonic and is always written. A component, a client in this process
//!   and a gRPC client implement the one trait, so what calls a service
//!   never knows where it is. A call every implementation must answer has
//!   no default; one the spec asks of some alone ([`CONDITIONAL`]) answers
//!   that it is missing;
//! - **its calls' names**, module `<service>_calls`: a constant for each
//!   call, its gRPC path, which is how a missing call is named;
//! - **its gRPC side**, module `<service>_grpc`, written only with the
//!   service's tonic stubs: `Client`, the trait over tonic's client, and
//!   `Server`, tonic's server over the trait. Both turn an error into a
//!   status and back in one place, angzarr-proto-status. Each measures what it
//!   sends, which encodes every payload that is still an object: tonic would do
//!   it in the connection's own task, where a panic ends every call on the
//!   connection. Here it is a crash of the one call.
//!
//! A call that is a stream in the spec for one thing has a method as any other
//! has: the thing whole in, one message or a list ([`GATHERED`]). Its parts are
//! the gRPC side's, which sends them, takes nothing of a stream that broke
//! off with its connection, and says of one that broke off whether anything had
//! been sent (angzarr-proto-status).
//!
//! A service's stubs take a message of any size, whoever makes them: an event may
//! be larger than tonic's 4 MiB, and one end that did not know would refuse it.
//! One that wants a limit sets it on the stub (`max_decoding_message_size`).
//!
//! A call that takes several things in one stream has a method for one of them
//! ([`EACH`]): its gRPC side keeps the stream from one to the next.
//!
//! An answer counts once it is there whole, however its call then ends, so the client
//! reads the one answer to a stream as a stream's first message ([`Stubs`]).
//!
//! A call marked deprecated has no method: a client never makes it, and a
//! server answers it UNIMPLEMENTED. A service with a stream that stays open
//! ([`OPEN`]) has its tonic stubs alone.

use std::fmt::Write as _;

use prost_build::{Config, Method, Service, ServiceGenerator};

/// The calls an implementation may leave out, by service: the spec makes each
/// conditional on what the component is or declares. A refusal callback is
/// optional; an idempotent reactor is never asked its verdict.
const CONDITIONAL: [(&str, &[&str]); 3] = [
    ("io.angzarr.component.v1.CommandHandlerService", &["Handle"]),
    ("io.angzarr.component.v1.PolicyService", &["HandleRefusal"]),
    (
        "io.angzarr.component.v1.ReactorService",
        &["Verdict", "HandleRefusal"],
    ),
];

/// The calls that take one thing in several parts, by service, each with the
/// type that they are gathered as (`Parts` of the crate's own `calls`): every
/// other stream to a service is of exactly one message.
const GATHERED: [(&str, &[(&str, &str)]); 2] = [
    (
        "io.angzarr.component.v1.CommandHandlerService",
        &[("Handle", "HandleCall"), ("Record", "RecordCall")],
    ),
    (
        "io.angzarr.component.v1.UpcasterService",
        &[("Upcast", "UpcastCall")],
    ),
];

/// The calls that take several things in one stream, each answered before the next is
/// sent, by service: the trait's method is called once for each (`EventCall` of the
/// crate's own `calls`).
const EACH: [(&str, &str); 2] = [
    ("io.angzarr.component.v1.PolicyService", "React"),
    ("io.angzarr.component.v1.ProjectorService", "Project"),
];

/// Whose logic each service is asked of: an aggregate's, by the name of its streams, or
/// a component's, by its own name.
const ASKED_OF: [(&str, Asked); 14] = [
    (
        "io.angzarr.component.v1.CommandHandlerService",
        Asked::Aggregate,
    ),
    (
        "io.angzarr.transport.distributed.v1.CommandHandlerCoordinatorService",
        Asked::Aggregate,
    ),
    (
        "io.angzarr.transport.distributed.v1.EventQueryService",
        Asked::Aggregate,
    ),
    (
        "io.angzarr.transport.distributed.v1.StreamAdminService",
        Asked::Aggregate,
    ),
    ("io.angzarr.component.v1.ComponentService", Asked::Component),
    ("io.angzarr.component.v1.PolicyService", Asked::Component),
    ("io.angzarr.component.v1.ProjectorService", Asked::Component),
    ("io.angzarr.component.v1.ReactorService", Asked::Component),
    ("io.angzarr.component.v1.UpcasterService", Asked::Component),
    (
        "io.angzarr.transport.distributed.v1.AdminRegistryService",
        Asked::Component,
    ),
    (
        "io.angzarr.transport.distributed.v1.DeadLetterQueueService",
        Asked::Component,
    ),
    (
        "io.angzarr.transport.distributed.v1.IngestService",
        Asked::Component,
    ),
    (
        "io.angzarr.transport.distributed.v1.ReadinessAdminService",
        Asked::Component,
    ),
    (
        "io.angzarr.transport.distributed.v1.SuspensionAdminService",
        Asked::Component,
    ),
];

/// Whose logic a service is asked of.
#[derive(Clone, Copy)]
enum Asked {
    Aggregate,
    Component,
}

/// Whose logic `service` is asked of: the variant of `Logic`, and in words. A service
/// that [`ASKED_OF`] does not list fails the build, for its client would name the wrong
/// thing in every error.
fn logic(service: &Service) -> (&'static str, &'static str) {
    let full = full_name(service);
    let listed = ASKED_OF.iter().find(|(name, _)| *name == full);
    match listed {
        Some((_, Asked::Aggregate)) => ("Aggregate", "an aggregate"),
        Some((_, Asked::Component)) => ("Component", "a component"),
        None => panic!("{full} is not in ASKED_OF (build_services.rs): say whose logic it asks"),
    }
}

/// Whether `method` is one of [`EACH`].
fn is_each(service: &Service, method: &Method) -> bool {
    let full = full_name(service);
    EACH.contains(&(full.as_str(), method.proto_name.as_str()))
}

/// The packages whose streams stay open: no answer to one thing.
const OPEN: [&str; 1] = ["io.angzarr.transport.distributed.v1"];

/// The type that the parts of `method`'s one thing are gathered as.
fn gathered(service: &Service, method: &Method) -> Option<&'static str> {
    let full = full_name(service);
    let (_, calls) = GATHERED.iter().find(|(name, _)| *name == full)?;
    let (_, whole) = (calls.iter()).find(|(call, _)| *call == method.proto_name)?;
    Some(whole)
}

/// What the trait's method takes: the call's message, or its parts gathered.
fn taken<'a>(service: &Service, method: &'a Method) -> &'a str {
    match is_each(service, method) {
        true => "EventCall",
        false => gathered(service, method).unwrap_or(&method.input_type),
    }
}

/// What the trait's method answers: the call's message, or a list of them.
fn given(service: &Service, method: &Method, output: &str) -> String {
    match method.server_streaming && !is_each(service, method) {
        true => format!("::std::vec::Vec<{output}>"),
        false => output.to_string(),
    }
}

/// The calls of `service` an implementation may leave out, each one of its
/// own.
fn conditional(service: &Service) -> &'static [&'static str] {
    let full = full_name(service);
    let calls = (CONDITIONAL.iter())
        .find(|(name, _)| *name == full)
        .map_or(&[][..], |(_, calls)| calls);
    for call in calls {
        let has = service.methods.iter().any(|m| m.proto_name == *call);
        assert!(has, "{full} has no call {call}");
    }
    calls
}

/// The service's full protobuf name.
fn full_name(service: &Service) -> String {
    format!("{}.{}", service.package, service.proto_name)
}

/// The constant naming `method`'s path, from inside the package's module.
fn path_of(service: &Service, method: &Method) -> String {
    let calls = module(service, "calls");
    format!("{calls}::{}", method.name.to_uppercase())
}

/// Writes a service's trait after `stubs`' own output, and its gRPC side
/// when there are stubs.
struct Services {
    /// tonic's generator; none writes no stub, and so no gRPC side.
    stubs: Option<Box<dyn ServiceGenerator>>,
}

/// `config`, writing each service's trait and, with `stubs`, tonic's client
/// and server of it with the gRPC side over them. No `connect` is
/// generated (`build_transport(false)`): the caller picks the transport.
pub fn write_services(config: &mut Config, stubs: bool) {
    let stubs = stubs.then(|| {
        let only = |client| {
            tonic_prost_build::configure()
                .build_transport(false)
                .build_client(client)
                .build_server(!client)
                .service_generator()
        };
        let (client, server) = (only(true), only(false));
        Box::new(Stubs { client, server }) as Box<dyn ServiceGenerator>
    });
    // The generated messages carry what tonic-prost-build's own pass gives
    // them.
    config.type_attribute(".", "#[allow(clippy::all)]");
    config.service_generator(Box::new(Services { stubs }));
}

/// tonic's client and server of a service, written apart: tonic's client of a call with
/// one answer to a stream gives that answer only with the call's proper end, so here it
/// is written as one whose answers are a stream, which is the same on the wire.
struct Stubs {
    client: Box<dyn ServiceGenerator>,
    server: Box<dyn ServiceGenerator>,
}

impl ServiceGenerator for Stubs {
    fn generate(&mut self, service: Service, buf: &mut String) {
        let mut asked = service.clone();
        if !OPEN.contains(&asked.package.as_str()) {
            for method in &mut asked.methods {
                method.server_streaming |= method.client_streaming;
            }
        }
        self.client.generate(asked, buf);
        self.server.generate(service, buf);
    }
}

impl ServiceGenerator for Services {
    fn generate(&mut self, service: Service, buf: &mut String) {
        if let Some(stubs) = &mut self.stubs {
            let mut written = String::new();
            stubs.generate(service.clone(), &mut written);
            buf.push_str(&of_any_size(&written));
        }
        if OPEN.contains(&service.package.as_str()) && service.methods.iter().any(streams) {
            return;
        }
        buf.push_str(&calls_of(&service));
        buf.push_str(&trait_of(&service));
        if self.stubs.is_some() {
            buf.push_str(&grpc_of(&service));
        }
    }
}

/// `stubs`, tonic's client and server of a service, taking a message of any size
/// where tonic's own take 4 MiB.
fn of_any_size(stubs: &str) -> String {
    const LIFTED: [(&str, &str); 2] = [
        (
            "let inner = tonic::client::Grpc::new(inner);",
            "let inner = tonic::client::Grpc::new(inner)\
             .max_decoding_message_size(usize::MAX);",
        ),
        (
            "max_decoding_message_size: None,",
            "max_decoding_message_size: Some(usize::MAX),",
        ),
    ];
    LIFTED
        .iter()
        .fold(stubs.to_string(), |stubs, (limited, lifted)| {
            let found = stubs.matches(limited).count();
            assert_eq!(
                found, 1,
                "tonic writes `{limited}` once: its size limit stays"
            );
            stubs.replace(limited, lifted)
        })
}

fn streams(method: &Method) -> bool {
    method.client_streaming || method.server_streaming
}

fn is_deprecated(method: &Method) -> bool {
    method.options.deprecated()
}

/// The calls the trait has a method for.
fn live(service: &Service) -> impl Iterator<Item = &Method> {
    service
        .methods
        .iter()
        .filter(|method| !is_deprecated(method))
}

/// `text` as doc comments at `indent`.
fn docs(indent: &str, text: &[String]) -> String {
    let blocks: Vec<String> = (text.iter())
        .map(|block| {
            let lines = block.lines();
            lines.map(|line| format!("{indent}///{line}\n")).collect()
        })
        .collect();
    blocks.join(&format!("{indent}///\n"))
}

/// A method's signature, from its name to its answer.
fn signature(service: &Service, method: &Method) -> String {
    format!(
        "fn {}<'a>(&'a self, request: &'a {}, deadline: ::angzarr_proto::Deadline) \
         -> ::angzarr_proto::BoxFuture<'a, Result<{}, ::angzarr_proto::CodedError>>",
        method.name,
        taken(service, method),
        given(service, method, &method.output_type)
    )
}

/// The names of the service's calls: their gRPC paths.
fn calls_of(service: &Service) -> String {
    let (calls, full) = (module(service, "calls"), full_name(service));
    let mut out = format!("/// The calls of `{full}`, by their gRPC paths.\npub mod {calls} {{\n");
    for method in live(service) {
        let (name, call) = (method.name.to_uppercase(), &method.proto_name);
        let _ = writeln!(
            out,
            "    /// `{call}`.\n    pub const {name}: &str = \"{full}/{call}\";"
        );
    }
    out.push_str("}\n");
    out
}

/// The service's trait, and the pointers that are what they point to.
fn trait_of(service: &Service) -> String {
    let name = &service.name;
    let conditional = conditional(service);
    let mut out = docs("", &service.comments.leading);
    let _ = writeln!(
        out,
        "///\n/// Generated from the service. A call with a default is one the spec\n\
         /// asks of some implementations alone; left out, it answers that it is\n\
         /// missing, UNIMPLEMENTED, as a gRPC server without it does. Its\n\
         /// futures are `Send` on every target but wasm32.\n\
         pub trait {name}: ::angzarr_proto::MaybeSend + ::angzarr_proto::MaybeSync {{"
    );
    for method in live(service) {
        out.push_str(&docs("    ", &method.comments.leading));
        let signature = signature(service, method);
        let _ = match conditional.contains(&method.proto_name.as_str()) {
            false => writeln!(out, "    {signature};"),
            true => writeln!(
                out,
                "    {signature} {{\n        let _ = (request, deadline);\n        \
                 Box::pin(::core::future::ready(Err(::angzarr_proto::CodedError::missing({}))))\n    }}",
                path_of(service, method)
            ),
        };
    }
    out.push_str("}\n");
    for pointer in ["::std::sync::Arc", "::std::boxed::Box"] {
        out.push_str(&pointer_impl(service, pointer));
    }
    out
}

/// `pointer` to a service is the service it points to.
fn pointer_impl(service: &Service, pointer: &str) -> String {
    let name = &service.name;
    let mut out = format!("impl<T: {name} + ?Sized> {name} for {pointer}<T> {{\n");
    for method in live(service) {
        let _ = writeln!(
            out,
            "    {} {{\n        (**self).{}(request, deadline)\n    }}",
            signature(service, method),
            method.name
        );
    }
    out.push_str("}\n");
    out
}

/// The service's module of tonic's `suffix` (`client`, `server`) or ours.
fn module(service: &Service, suffix: &str) -> String {
    let mut snake = String::new();
    for (at, letter) in service.name.char_indices() {
        if letter.is_ascii_uppercase() && at > 0 {
            snake.push('_');
        }
        snake.push(letter.to_ascii_lowercase());
    }
    format!("{snake}_{suffix}")
}

/// A message's path from inside a module of the package's.
fn from_inside(path: &str) -> String {
    match path.starts_with("::") || path.starts_with("crate::") || path == "()" {
        true => path.to_string(),
        false => format!("super::{path}"),
    }
}

/// The service's gRPC side: its client and its server over the trait.
fn grpc_of(service: &Service) -> String {
    let name = &service.name;
    let (grpc, client, server) = (
        module(service, "grpc"),
        module(service, "client"),
        module(service, "server"),
    );
    let full = full_name(service);
    let (_, asked_of) = logic(service);
    let (mut asks, mut answers) = (String::new(), String::new());
    for method in &service.methods {
        let (input, output) = (
            from_inside(&method.input_type),
            from_inside(&method.output_type),
        );
        answers.push_str(&answer(service, method, &input, &output));
        if !is_deprecated(method) {
            asks.push_str(&ask(service, method, &input, &output));
        }
    }
    format!(
        r#"/// `{full}` over gRPC: [`Client`]({grpc}::Client) and
/// [`Server`]({grpc}::Server) of its trait.
#[cfg(not(target_arch = "wasm32"))]
pub mod {grpc} {{
    use ::angzarr_proto_status::call;
    use tonic::codegen::{{async_trait, Body, Bytes, StdError}};

    /// The service of a component elsewhere, reached through tonic's
    /// client, each call timed on the host's time. A clone reaches the
    /// same one.
    #[derive(Clone)]
    pub struct Client<T> {{
        name: String,
        client: super::{client}::{name}Client<T>,
        time: ::std::sync::Arc<dyn call::Time>,
    }}

    impl<T> Client<T> {{
        /// The service of `name`, {asked_of} (what an error that it cannot
        /// be reached names), that `client` reaches: the channel and what
        /// intercepts it are the caller's.
        pub fn new(
            name: impl Into<String>,
            client: super::{client}::{name}Client<T>,
            time: ::std::sync::Arc<dyn call::Time>,
        ) -> Self {{
            Client {{
                name: name.into(),
                client,
                time,
            }}
        }}
    }}

    impl<T> super::{name} for Client<T>
    where
        T: tonic::client::GrpcService<tonic::body::Body> + Clone + Send + Sync + 'static,
        T::Error: Into<StdError>,
        T::Future: Send,
        T::ResponseBody: Body<Data = Bytes> + Send + 'static,
        <T::ResponseBody as Body>::Error: Into<StdError> + Send,
    {{
{asks}    }}

    /// The service `T`, as tonic serves it (in tonic's own
    /// `{name}Server`).
    pub struct Server<T: ?Sized>(pub ::std::sync::Arc<T>);

    #[async_trait]
    impl<T: super::{name} + ?Sized + 'static> super::{server}::{name} for Server<T> {{
{answers}    }}
}}
"#
    )
}

/// A call made through tonic's client.
fn ask(service: &Service, method: &Method, input: &str, output: &str) -> String {
    let name = &method.name;
    let path = from_inside(&path_of(service, method));
    let (takes, gives) = (
        from_inside(taken(service, method)),
        given(service, method, output),
    );
    let (logic, _) = logic(service);
    let asked = match (method.client_streaming, gathered(service, method)) {
        _ if is_each(service, method) => format!(
            r#"let delivery = request.delivery.clone();
            let next = call::Next {{
                opening: crate::calls::EventPart::opening(request),
                sequence: request.event.plain_sequence(),
                goes_on: delivery.goes_on(),
                open: delivery.take(),
                answers: |answer| {{
                    let named = <{input} as crate::calls::EventPart>::answers(answer);
                    named.as_ref().map(|at| at.sequence)
                }},
            }};
            let keep = move |open| delivery.keep(open);
            call::converse(&*self.time, to, deadline, next, keep, move |request| async move {{
                client.{name}(request).await
            }})"#
        ),
        (false, _) => format!(
            r#"call::ask(&*self.time, to, deadline, request, move |request| async move {{
                client.{name}(request).await
            }})"#
        ),
        (true, whole) => {
            let parts = match whole {
                Some(_) => format!("crate::calls::Parts::<{input}>::parts(request)"),
                None => "::std::vec![request.clone()]".to_string(),
            };
            let answer = match method.server_streaming {
                true => "call::every(answer, sent)",
                false => "call::only(answer)",
            };
            let sent = match method.server_streaming {
                true => "let sent = parts.len();\n            ",
                false => "",
            };
            format!(
                r#"let parts = {parts};
            {sent}call::send(&*self.time, to, deadline, parts, move |request| async move {{
                let answer = client.{name}(request).await;
                {answer}.await
            }})"#
            )
        }
    };
    format!(
        r#"        fn {name}<'a>(
            &'a self,
            request: &'a {takes},
            deadline: ::angzarr_proto::Deadline,
        ) -> ::angzarr_proto::BoxFuture<'a, Result<{gives}, ::angzarr_proto::CodedError>> {{
            let mut client = self.client.clone();
            let to = call::Call {{ of: call::Logic::{logic}(&self.name), path: {path} }};
            {asked}
        }}
"#
    )
}

/// A call answered through the trait, one thing of its stream after the other.
fn answer_each(method: &Method, input: &str, output: &str) -> String {
    let (name, call) = (&method.name, &method.proto_name);
    format!(
        r#"        type {call}Stream = call::Each<{output}>;
        async fn {name}(
            &self,
            request: tonic::Request<tonic::Streaming<{input}>>,
        ) -> Result<tonic::Response<Self::{call}Stream>, tonic::Status> {{
            use crate::calls::EventPart;
            let deadline = call::deadline_of(&request);
            let service = ::std::sync::Arc::clone(&self.0);
            let mut cover = None;
            let taken = move |part: {input}| part.taken(&mut cover).map_err(|_| ());
            let serve = move |event: super::EventCall| {{
                let service = ::std::sync::Arc::clone(&service);
                async move {{
                    let mut answer = service.{name}(&event, deadline).await?;
                    let at = || ::angzarr_proto::v1::Sequence::at(event.event.plain_sequence());
                    {input}::answers(&mut answer).get_or_insert_with(at);
                    call::measure(&answer);
                    Ok(answer)
                }}
            }};
            let answers = call::each(request.into_inner(), taken, serve);
            Ok(tonic::Response::new(answers))
        }}
"#
    )
}

/// A call answered through the trait, or a deprecated one refused.
fn answer(service: &Service, method: &Method, input: &str, output: &str) -> String {
    let name = &method.name;
    let taken = match method.client_streaming {
        true => format!("tonic::Streaming<{input}>"),
        false => input.to_string(),
    };
    if is_each(service, method) {
        return answer_each(method, input, output);
    }
    let request = match (method.client_streaming, gathered(service, method)) {
        (false, _) => "request.into_inner()".to_string(),
        (true, None) => "call::one(request.into_inner()).await?".to_string(),
        (true, Some(whole)) => format!(
            "call::whole(request.into_inner(), \
             <super::{whole} as crate::calls::Parts<{input}>>::gathered).await?"
        ),
    };
    let (stream, gives, answered) = match method.server_streaming {
        false => (String::new(), output.to_string(), "answer"),
        true => (
            format!(
                "        type {}Stream = call::Answers<{output}>;\n",
                method.proto_name
            ),
            format!("Self::{}Stream", method.proto_name),
            "answer.map(call::answers)",
        ),
    };
    let measured = match method.server_streaming {
        false => "call::measure(&answer)",
        true => "answer.iter().for_each(call::measure)",
    };
    let body = match is_deprecated(method) {
        true => "            let _ = request;\n            \
                 Err(tonic::Status::unimplemented(\"\"))"
            .to_string(),
        false => format!(
            "            let deadline = call::deadline_of(&request);\n            \
             let request = {request};\n            \
             let answer = call::answered(async {{\n                \
             let answer = self.0.{name}(&request, deadline).await?;\n                \
             {measured};\n                \
             Ok(answer)\n            \
             }})\n            .await;\n            \
             {answered}"
        ),
    };
    format!(
        r#"{stream}        async fn {name}(
            &self,
            request: tonic::Request<{taken}>,
        ) -> Result<tonic::Response<{gives}>, tonic::Status> {{
{body}
        }}
"#
    )
}
