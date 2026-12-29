//! [`Outlet`]: a message sent, and the server's word that it has it.

use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::Time;
use futures_util::future::{select, Either};
use lapin::options::{BasicPublishOptions, ConfirmSelectOptions};
use lapin::protocol::{AMQPErrorKind, AMQPSoftError};
use lapin::types::ShortString;
use lapin::{BasicProperties, Channel, Connection, ErrorKind};
use tokio::sync::Mutex;

use crate::Current;

/// Where a message goes: an exchange, and the key it is sent under.
pub(crate) type To = (ShortString, ShortString);

/// Why the server did not say that it has a message.
#[derive(Debug)]
pub(crate) enum Unsent {
    /// A queue that it goes to is full.
    Full,
    /// No word of it in time. The server may have it.
    Unanswered,
    /// The connection or the exchange is gone, by the client's text. The server may have it.
    Unreached(String),
    /// The server closed the channel for it, by the client's text.
    Failed(String),
}

impl From<lapin::Error> for Unsent {
    fn from(error: lapin::Error) -> Unsent {
        let why = error.to_string();
        let ErrorKind::ProtocolError(told) = error.kind() else {
            return Unsent::Unreached(why);
        };
        match told.kind() {
            // It has no such exchange, so it takes no other message either.
            AMQPErrorKind::Soft(AMQPSoftError::NOTFOUND) | AMQPErrorKind::Hard(_) => {
                Unsent::Unreached(why)
            }
            AMQPErrorKind::Soft(_) => Unsent::Failed(why),
        }
    }
}

/// One channel for what is published, made when it is first needed and again whenever
/// it is gone: a channel ends with its connection, and by what the server refuses.
pub(crate) struct Outlet {
    connections: Arc<Current>,
    /// How long the server may take to answer.
    within: Duration,
    time: Arc<dyn Time>,
    /// With the connection that it is of.
    channel: Mutex<Option<(Arc<Connection>, Channel)>>,
}

impl Outlet {
    pub(crate) fn of(connections: Arc<Current>, within: Duration, time: Arc<dyn Time>) -> Outlet {
        Outlet {
            connections,
            within,
            time,
            channel: Mutex::default(),
        }
    }

    /// `body` published; done once the server has confirmed it ([publisher
    /// confirms](https://www.rabbitmq.com/docs/confirms#publisher-confirms)): each queue
    /// that it goes to has it on the disks of most of its replicas.
    pub(crate) async fn send(
        &self,
        to: To,
        properties: BasicProperties,
        body: &[u8],
    ) -> Result<(), Unsent> {
        let sent = Box::pin(self.confirmed(to, properties, body));
        match select(sent, self.time.sleep(self.within)).await {
            Either::Left((sent, _)) => sent,
            Either::Right(_) => Err(Unsent::Unanswered),
        }
    }

    async fn confirmed(
        &self,
        to: To,
        properties: BasicProperties,
        body: &[u8],
    ) -> Result<(), Unsent> {
        let ((exchange, key), channel) = (to, self.channel().await?);
        let options = BasicPublishOptions::default();
        let sent = channel.basic_publish(exchange, key, options, body, properties);
        match sent.await?.await?.is_ack() {
            true => Ok(()),
            false => Err(Unsent::Full),
        }
    }

    async fn channel(&self) -> lapin::Result<Channel> {
        let mut kept = self.channel.lock().await;
        let connection = self.connections.publishes();
        if let Some((of, channel)) = kept.as_ref() {
            if channel.status().connected() && Arc::ptr_eq(of, &connection) {
                return Ok(channel.clone());
            }
        }
        let channel = connection.create_channel().await?;
        let confirms = ConfirmSelectOptions::default();
        channel.confirm_select(confirms).await?;
        *kept = Some((connection, channel.clone()));
        Ok(channel)
    }
}
