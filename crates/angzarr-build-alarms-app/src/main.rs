//! Offers that lapse, started as `angzarr scaffold app` starts an application whose policy
//! sets alarms: from here on this file is what it writes, to the letter
//! (angzarr-codegen's tests hold it to that), so the generated main is compiled in this
//! workspace.

use angzarr_build_alarms_app::{Components, default_offer, default_offer_deadline};

/// Starts the application, does its [`work`], and stops it, however that ended. Each
/// of its settings is a variable's (the database's is `ANGZARR_STORE_PATH`), or
/// what angzarr.yaml says, if there is one, or the default. What else can be said of
/// a start is in angzarr_app's documentation.
///
/// Where `ANGZARR_LISTEN` names a port, as `127.0.0.1:50051` does, a client in another
/// program reaches it there, and whoever runs it at that of `ANGZARR_MANAGEMENT_LISTEN`.
/// **Warning:** nothing there is encrypted, and nobody is asked who they are: whoever
/// reaches it sends commands, and facts too, which nothing refuses, such as that an
/// alarm went off.
///
/// Its log goes to stderr: the warnings of angzarr, and a line of yours by `tracing`.
/// `ANGZARR_LOG` says from which level on: `error`, `warn`, `info` (the default), `debug`
/// or `trace`.
///
/// **OpenTelemetry is on by default:** if `OTEL_EXPORTER_OTLP_ENDPOINT` is set, in this
/// shell for instance, measures and traces are sent there: times, names, ids and roots,
/// never what a message says. Off: `OTEL_SDK_DISABLED=true`, or angzarr-app with
/// `default-features = false`. To do it your way, leave out the line `.observed(..)`.
#[tokio::main]
async fn main() -> Result<(), angzarr_app::AppError> {
    let app = angzarr_app::on_file("angzarr.yaml")
        .env(std::env::vars_os())
        .observed("angzarr-build-alarms-app") // its log, and OpenTelemetry: left out, there is neither
        .with(Components {
            offer: default_offer::DefaultOffer::default(),
            offer_deadline: default_offer_deadline::DefaultOfferDeadline,
        })
        // The alarms that a policy sets go off by it.
        .with_package(angzarr_scheduler::package)
        .start()
        .await?;
    let done = work(&app).await;
    app.stop().await?;
    done
}

/// What the application does: its parts do their work until Ctrl-C or SIGTERM
/// ends it.
/// Its commands: `OfferClient::new(app)`, then the function named after
/// the command, a step for each of its fields, and `send(id)`, with the 16
/// bytes of a UUID that is new for each command. Which stream it is for says
/// `OfferRoot::natural("a key")?`, with the trait `AggregateRoot` in scope.
async fn work(app: &angzarr_app::App) -> Result<(), angzarr_app::AppError> {
    let _ = app;
    app.terminated()?.await;
    Ok(())
}
