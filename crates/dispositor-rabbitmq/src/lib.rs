//! Host-owned RabbitMQ transport for native Dispositor webhook plans.
//! This crate does not register a transport with the daemon or own retry policy.

mod consumer;
mod publisher;

pub use consumer::{Consumer, ConsumerBinding, IngressError, IngressReceipt, Poison};
pub use publisher::{PublishResult, Publisher, Settlement};

use lapin::{Channel, Connect, Connection, ConnectionProperties, runtime, uri::AMQPUri};
use std::time::Duration;
use tokio::time::timeout;

/// Maximum inbound wire and normalized JSON bytes. Leaves room for Stasis's
/// nested JSON encoding and metadata under its 1 MiB runtime row ceiling.
/// Enforce this at the trusted broker too to bound pre-validation buffering.
pub const MAX_INGRESS_BYTES: usize = 256 * 1024;
/// Maximum bytes for a direct outbound publish attempt.
pub const MAX_PUBLISH_BYTES: usize = 1024 * 1024;
const MAX_PREFETCH: u16 = 32;
const MAX_ID_BYTES: usize = 128;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfigurationError {
    Endpoint,
    Timeout,
    Queue,
    Namespace,
    Prefetch,
    Plan,
    Route,
}

/// Trusted host connection settings; deliberately not `Debug` because the URI
/// may contain credentials. No connection or topology recovery is enabled.
#[derive(Clone)]
pub struct Broker {
    uri: AMQPUri,
    setup_timeout: Duration,
    io_timeout: Duration,
}

impl Broker {
    /// `setup_timeout` bounds connection and AMQP setup. `io_timeout` bounds
    /// individual settlements; neither cancels a durable SDK write.
    pub fn new(
        uri: String,
        setup_timeout: Duration,
        io_timeout: Duration,
    ) -> Result<Self, ConfigurationError> {
        if !uri.starts_with("amqp://") && !uri.starts_with("amqps://") {
            return Err(ConfigurationError::Endpoint);
        }
        if !valid_timeout(setup_timeout) || !valid_timeout(io_timeout) {
            return Err(ConfigurationError::Timeout);
        }
        let uri: AMQPUri = uri.parse().map_err(|_| ConfigurationError::Endpoint)?;
        if uri.authority.host.is_empty() || uri.authority.port == 0 {
            return Err(ConfigurationError::Endpoint);
        }
        Ok(Self {
            uri,
            setup_timeout,
            io_timeout,
        })
    }

    async fn channel(&self) -> lapin::Result<(Connection, Channel)> {
        let connection = self
            .uri
            .clone()
            .connect_with_config(
                ConnectionProperties::default(),
                Default::default(),
                runtime::default_runtime()?,
            )
            .await?;
        let channel = connection.create_channel().await?;
        Ok((connection, channel))
    }
}

fn valid_timeout(duration: Duration) -> bool {
    !duration.is_zero() && duration <= Duration::from_secs(60)
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_ID_BYTES
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
}

fn valid_route(route: &str) -> bool {
    route.len() <= 255 && !route.chars().any(char::is_control)
}

async fn close(connection: Connection, deadline: Duration) {
    // Dropping the dedicated connection also initiates close if this handshake
    // fails or times out; unacknowledged deliveries remain broker-owned.
    let _ = timeout(deadline, connection.close(200, "OK".into())).await;
}
