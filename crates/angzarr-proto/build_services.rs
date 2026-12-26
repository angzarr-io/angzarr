//! What the build script of each proto crate with services shares
//! (`#[path]`): the Rust side of a service, written beside its messages.
//!
//! For each service of unary calls:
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
//! A call marked deprecated has no method: a client never makes it, and a
//! server answers it UNIMPLEMENTED. A service with a streaming call has its
//! tonic stubs alone.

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
        tonic_prost_build::configure()
            .build_transport(false)
            .service_generator()
    });
    // The generated messages carry what tonic-prost-build's own pass gives
    // them.
    config.type_attribute(".", "#[allow(clippy::all)]");
    config.service_generator(Box::new(Services { stubs }));
}

impl ServiceGenerator for Services {
    fn generate(&mut self, service: Service, buf: &mut String) {
        if let Some(stubs) = &mut self.stubs {
            stubs.generate(service.clone(), buf);
        }
        if service.methods.iter().any(streams) {
            return;
        }
        buf.push_str(&calls_of(&service));
        buf.push_str(&trait_of(&service));
        if self.stubs.is_some() {
            buf.push_str(&grpc_of(&service));
        }
    }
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
fn signature(method: &Method) -> String {
    format!(
        "fn {}<'a>(&'a self, request: &'a {}, deadline: ::angzarr_proto::Deadline) \
         -> ::angzarr_proto::BoxFuture<'a, Result<{}, ::angzarr_proto::CodedError>>",
        method.name, method.input_type, method.output_type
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
        let signature = signature(method);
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
            signature(method),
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
    let (mut asks, mut answers) = (String::new(), String::new());
    for method in &service.methods {
        let (input, output) = (
            from_inside(&method.input_type),
            from_inside(&method.output_type),
        );
        answers.push_str(&answer(method, &input, &output));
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
        component: String,
        client: super::{client}::{name}Client<T>,
        time: ::std::sync::Arc<dyn call::Time>,
    }}

    impl<T> Client<T> {{
        /// The service of `component` (what an error that it cannot be
        /// reached names) that `client` reaches: the channel and what
        /// intercepts it are the caller's.
        pub fn new(
            component: impl Into<String>,
            client: super::{client}::{name}Client<T>,
            time: ::std::sync::Arc<dyn call::Time>,
        ) -> Self {{
            Client {{
                component: component.into(),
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
    format!(
        r#"        fn {name}<'a>(
            &'a self,
            request: &'a {input},
            deadline: ::angzarr_proto::Deadline,
        ) -> ::angzarr_proto::BoxFuture<'a, Result<{output}, ::angzarr_proto::CodedError>> {{
            let mut client = self.client.clone();
            let to = call::Call {{ component: &self.component, path: {path} }};
            call::ask(&*self.time, to, deadline, request, move |request| async move {{
                let written = async {{
                    let _ = ::prost::Message::encoded_len(request.get_ref());
                    Ok(request)
                }};
                let request = call::answered(written).await?.into_inner();
                client.{name}(request).await
            }})
        }}
"#
    )
}

/// A call answered through the trait, or a deprecated one refused.
fn answer(method: &Method, input: &str, output: &str) -> String {
    let name = &method.name;
    let body = match is_deprecated(method) {
        true => "            let _ = request;\n            \
                 Err(tonic::Status::unimplemented(\"\"))"
            .to_string(),
        false => format!(
            "            let deadline = call::deadline_of(&request);\n            \
             call::answered(async {{\n                \
             let answer = self.0.{name}(request.get_ref(), deadline).await?;\n                \
             let _ = ::prost::Message::encoded_len(&answer);\n                \
             Ok(answer)\n            \
             }})\n            .await"
        ),
    };
    format!(
        r#"        async fn {name}(
            &self,
            request: tonic::Request<{input}>,
        ) -> Result<tonic::Response<{output}>, tonic::Status> {{
{body}
        }}
"#
    )
}
