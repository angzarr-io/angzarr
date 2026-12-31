//! A scenario's event bus over NATS: one real nats-server, and the App's process
//! joined to it by a connection of its own, as its host makes it.

use std::time::Duration;

use angzarr_bus_nats::{NatsTransport, Settings};
use angzarr_embedded::angzarr_bus::format;
use angzarr_embedded::v1::EventPage;
use async_nats::connection::State;
use async_nats::jetstream;
use prost::Message as _;

use crate::tests::door::Door;
use crate::tests::hosted::until;
use crate::tests::server::NatsServer;
use crate::tests::world::Coordinator;

/// The largest message that a scenario's event bus carries, in bytes: nats-server's default.
pub(crate) const MOST: usize = 1024 * 1024;

/// The server of a scenario's buses, and who joined it.
pub(crate) struct Bus {
    server: Option<NatsServer>,
    door: Door,
    /// The scenario's own process.
    pub(crate) this: Joined,
}

/// What a broker was sent: an event, and the format that its header names.
pub(crate) type Message = (EventPage, Option<String>);

/// A process, joined to the server.
pub(crate) struct Joined {
    client: async_nats::Client,
}

impl Bus {
    /// A server, and `w`'s process joined to it.
    pub(crate) fn joined_by(w: &mut Coordinator, server: NatsServer) -> Bus {
        let door = w.hosted().block_outside(Door::to(&server));
        let this = Joined::to(w, &door);
        Bus {
            server: Some(server),
            door,
            this,
        }
    }

    /// The event bus, as the process of `world` has it.
    pub(crate) fn events_for(&self, world: &mut Coordinator) -> NatsTransport {
        Joined::to(world, &self.door).events(world)
    }

    /// The server goes away, and the process saw it go.
    pub(crate) fn server_goes(&mut self) {
        self.door.leads_nowhere();
        self.server.as_mut().expect("a server").stop();
        self.is("the process lost the server", State::Disconnected);
    }

    /// It comes back on what it kept, and the process is connected again.
    pub(crate) fn server_comes_back(&mut self) {
        let server = self.server.take().expect("a server").start_again();
        self.door.leads_to(&server);
        self.server = Some(server);
        self.is("the process is connected again", State::Connected);
    }

    /// The process is `state`, soon.
    fn is(&self, what: &str, state: State) {
        until(what, || self.this.client.connection_state() == state);
    }
}

impl Joined {
    /// The process of `w` joined through `door`.
    fn to(w: &mut Coordinator, door: &Door) -> Joined {
        let options = async_nats::ConnectOptions::new()
            .reconnect_delay_callback(|_| Duration::from_millis(20));
        let client = w.hosted().block_outside(options.connect(door.url()));
        Joined {
            client: client.expect("connected"),
        }
    }

    /// The process's event bus, its JetStream stream made.
    pub(crate) fn events(&self, w: &mut Coordinator) -> NatsTransport {
        w.hosted().block_outside(async {
            // A try while the server is away ends soon.
            let context = jetstream::context::ContextBuilder::new()
                .timeout(Duration::from_millis(500))
                .build(self.client.clone());
            let events = NatsTransport::with_context(context, Settings::default());
            events.ensure_stream().await.expect("its stream");
            events
        })
    }

    /// Every message of the event bus, in the order that the server took them.
    pub(crate) fn sent(&self, w: &mut Coordinator) -> Vec<EventPage> {
        let messages = self.messages(w).into_iter();
        messages.map(|(page, _)| page).collect()
    }

    /// The same, each with the format that its header names.
    pub(crate) fn messages(&self, w: &mut Coordinator) -> Vec<Message> {
        w.hosted().block_outside(async {
            let context = jetstream::new(self.client.clone());
            let stream = context.get_stream(Settings::default().stream).await;
            let stream = stream.expect("the stream");
            let mut sent = Vec::new();
            for at in 1..=stream.cached_info().state.last_sequence {
                let message = stream.get_raw_message(at).await.expect("a message");
                let format = message.headers.get(format::HEADER);
                let page = EventPage::decode(message.payload).expect("a page");
                sent.push((page, format.map(ToString::to_string)));
            }
            sent
        })
    }
}
