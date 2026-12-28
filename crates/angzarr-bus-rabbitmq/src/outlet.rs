//! [`Outlet`]: a message sent, and the server's word that it has it.

use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::Time;
use futures_util::future::{select, Either};
use lapin::options::{BasicPublishOptions, ConfirmSelectOptions};
use lapin::{BasicProperties, Channel, Confirmation, Connection};
use tokio::sync::Mutex;

use crate::Current;

/// Where a message goes.
pub(crate) struct To<'a> {
    pub(crate) exchange: &'a str,
    pub(crate) key: &'a str,
    /// Whether it is a failure if no queue takes it.
    pub(crate) mandatory: bool,
}

/// Why the server did not say that it has a message.
#[derive(Debug)]
pub(crate) enum Unsent {
    /// A queue that it goes to is full, or, where that matters, there is none.
    Refused,
    /// No word of it in time. The server may have it.
    Unanswered,
    /// The client's text. The server may have it.
    Failed(String),
}

impl From<lapin::Error> for Unsent {
    fn from(error: lapin::Error) -> Unsent {
        Unsent::Failed(error.to_string())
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
        to: To<'_>,
        properties: BasicProperties,
        body: &[u8],
    ) -> Result<(), Unsent> {
        let sent = Box::pin(self.confirmed(to, properties, body));
        let sent = match select(sent, self.time.sleep(self.within)).await {
            Either::Left((sent, _)) => sent,
            Either::Right(_) => Err(Unsent::Unanswered),
        };
        if matches!(sent, Err(Unsent::Failed(_) | Unsent::Unanswered)) {
            // What is under way on it goes on; the next message has another.
            *self.channel.lock().await = None;
        }
        sent
    }

    async fn confirmed(
        &self,
        to: To<'_>,
        properties: BasicProperties,
        body: &[u8],
    ) -> Result<(), Unsent> {
        let options = BasicPublishOptions {
            mandatory: to.mandatory,
            ..BasicPublishOptions::default()
        };
        let channel = self.channel().await?;
        let (exchange, key) = (to.exchange.into(), to.key.into());
        let sent = channel.basic_publish(exchange, key, options, body, properties);
        match sent.await?.await? {
            // With no message sent back.
            Confirmation::Ack(None) => Ok(()),
            _ => Err(Unsent::Refused),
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
