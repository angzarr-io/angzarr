//! A tonic client and server stub for every service of the distributed
//! transport (decision 14.64). Each row below names a service's generated
//! server trait and its methods, so a renamed RPC fails the build; the test
//! then checks the rows against the package's descriptor set, so a service
//! or method the spec adds fails the test.

use std::collections::BTreeMap;

use angzarr_proto_transport_distributed::v1;
use prost::Message;
use tonic::server::NamedService;

/// One row per service: `Trait, its server and client modules, the server
/// and client types { rust_method => "SpecMethod", ... }`. Each expands to
/// a check that the server trait has the methods and the client type
/// exists, and yields the server's spec name with its methods' spec names.
macro_rules! services {
    ($($svc:ident, $server:ident::$server_ty:ident, $client:ident::$client_ty:ident {
        $($method:ident => $rpc:literal),+ $(,)?
    })+) => {{
        let mut rows = BTreeMap::<String, Vec<&'static str>>::new();
        $({
            #[allow(dead_code)]
            fn named<T: v1::$server::$svc>() {
                $(let _ = T::$method;)+
            }
            let _ = std::any::type_name::<v1::$client::$client_ty<()>>();
            let name = <v1::$server::$server_ty<()> as NamedService>::NAME;
            rows.insert(name.to_string(), vec![$($rpc),+]);
        })+
        rows
    }};
}

#[test]
fn every_distributed_service_has_a_generated_client_and_server() {
    let rows = services! {
        CommandHandlerCoordinatorService, command_handler_coordinator_service_server::CommandHandlerCoordinatorServiceServer, command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient {
            handle => "Handle", handle_sync => "HandleSync",
            record => "Record", record_sync => "RecordSync",
        }
        AliasService, alias_service_server::AliasServiceServer, alias_service_client::AliasServiceClient {
            move_alias => "MoveAlias",
        }
        EntryService, entry_service_server::EntryServiceServer, entry_service_client::EntryServiceClient {
            look_up => "LookUp",
        }
        EventQueryService, event_query_service_server::EventQueryServiceServer, event_query_service_client::EventQueryServiceClient {
            get_event_book => "GetEventBook", get_events => "GetEvents",
            list_streams => "ListStreams",
        }
        EventStreamService, event_stream_service_server::EventStreamServiceServer, event_stream_service_client::EventStreamServiceClient {
            subscribe => "Subscribe",
        }
        StreamAdminService, stream_admin_service_server::StreamAdminServiceServer, stream_admin_service_client::StreamAdminServiceClient {
            end_stream => "EndStream", delete_stream => "DeleteStream",
        }
        DeadLetterQueueService, dead_letter_queue_service_server::DeadLetterQueueServiceServer, dead_letter_queue_service_client::DeadLetterQueueServiceClient {
            list_dead_letters => "ListDeadLetters", replay_dead_letters => "ReplayDeadLetters",
        }
        ReadinessAdminService, readiness_admin_service_server::ReadinessAdminServiceServer, readiness_admin_service_client::ReadinessAdminServiceClient {
            list_component_readiness => "ListComponentReadiness", get_component_readiness => "GetComponentReadiness",
            get_runtime_readiness => "GetRuntimeReadiness", catch_up => "CatchUp",
        }
        AdminRegistryService, admin_registry_service_server::AdminRegistryServiceServer, admin_registry_service_client::AdminRegistryServiceClient {
            register_admin => "RegisterAdmin", deregister_admin => "DeregisterAdmin",
            list_admin_registrations => "ListAdminRegistrations",
        }
        SuspensionAdminService, suspension_admin_service_server::SuspensionAdminServiceServer, suspension_admin_service_client::SuspensionAdminServiceClient {
            suspend_stream => "SuspendStream", suspend_aggregate => "SuspendAggregate",
            resume_suspension => "ResumeSuspension",
        }
    };

    let set = prost_types::FileDescriptorSet::decode(
        angzarr_proto_transport_distributed::FILE_DESCRIPTOR_SET,
    )
    .unwrap();
    let mut spec = BTreeMap::<String, Vec<&str>>::new();
    for file in set
        .file
        .iter()
        .filter(|f| f.package().starts_with("io.angzarr"))
    {
        for service in &file.service {
            let methods = service.method.iter().map(|m| m.name()).collect();
            spec.insert(format!("{}.{}", file.package(), service.name()), methods);
        }
    }
    assert_eq!(rows, spec);
}

#[test]
fn a_service_is_reached_under_the_distributed_package() {
    assert_eq!(
        <v1::command_handler_coordinator_service_server::CommandHandlerCoordinatorServiceServer<()> as NamedService>::NAME,
        "io.angzarr.transport.distributed.v1.CommandHandlerCoordinatorService"
    );
    assert_eq!(
        <v1::dead_letter_queue_service_server::DeadLetterQueueServiceServer<()> as NamedService>::NAME,
        "io.angzarr.transport.distributed.v1.DeadLetterQueueService"
    );
}

#[test]
fn the_transport_imports_core_and_google_only() {
    let set = prost_types::FileDescriptorSet::decode(
        angzarr_proto_transport_distributed::FILE_DESCRIPTOR_SET,
    )
    .unwrap();
    for file in set
        .file
        .iter()
        .filter(|f| f.package() == "io.angzarr.transport.distributed.v1")
    {
        for import in &file.dependency {
            assert!(
                import.starts_with("io/angzarr/v1/")
                    || import.starts_with("io/angzarr/transport/distributed/v1/")
                    || import.starts_with("google/"),
                "{} imports {import}",
                file.name()
            );
        }
    }
}
