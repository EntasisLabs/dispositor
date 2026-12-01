use crate::{Broker, ConfigurationError, MAX_PUBLISH_BYTES, close, valid_id, valid_route};
use dispositor::contracts::DeliveryOutcome;
use lapin::{BasicProperties, Confirmation, ErrorKind, options::*};
use tokio::time::timeout;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Settlement {
    Ack,
    Nack,
    Unroutable,
    InvalidMessage,
    SetupFailed,
    SetupTimeout,
    DisconnectedBeforePublish,
    DisconnectedAfterDispatch,
    ConfirmTimeout,
    ConfirmUnavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PublishResult {
    pub outcome: DeliveryOutcome,
    pub settlement: Settlement,
}

impl Settlement {
    fn result(self) -> PublishResult {
        use DeliveryOutcome::*;
        use Settlement::*;
        let outcome = match self {
            Ack => Confirmed,
            Nack | SetupFailed | SetupTimeout | DisconnectedBeforePublish => RetryableRejection,
            Unroutable | InvalidMessage => PermanentRejection,
            DisconnectedAfterDispatch | ConfirmTimeout | ConfirmUnavailable => Unknown,
        };
        PublishResult {
            outcome,
            settlement: self,
        }
    }
}

/// An immutable host-configured target. Each call opens a dedicated confirm
/// channel and attempts exactly one mandatory publish; no retries or recovery.
pub struct Publisher {
    broker: Broker,
    exchange: String,
    routing_key: String,
}

impl Publisher {
    pub fn new(
        broker: Broker,
        exchange: String,
        routing_key: String,
    ) -> Result<Self, ConfigurationError> {
        if !valid_route(&exchange) || !valid_route(&routing_key) {
            return Err(ConfigurationError::Route);
        }
        Ok(Self {
            broker,
            exchange,
            routing_key,
        })
    }

    /// `delivery_id` is the caller's stable non-secret durable delivery key.
    /// It is emitted unchanged as AMQP message_id on every external attempt.
    pub async fn publish(&self, delivery_id: &str, body: &[u8]) -> PublishResult {
        use Settlement::*;
        if !valid_id(delivery_id) || body.len() > MAX_PUBLISH_BYTES {
            return InvalidMessage.result();
        }
        let (connection, channel) = match timeout(self.broker.setup_timeout, async {
            let (connection, channel) = self.broker.channel().await?;
            channel
                .confirm_select(ConfirmSelectOptions::default())
                .await?;
            Ok::<_, lapin::Error>((connection, channel))
        })
        .await
        {
            Err(_) => return SetupTimeout.result(),
            Ok(Err(error)) if disconnected(&error) => return DisconnectedBeforePublish.result(),
            Ok(Err(_)) => return SetupFailed.result(),
            Ok(Ok(session)) => session,
        };
        let settle = timeout(self.broker.io_timeout, async {
            channel
                .basic_publish(
                    self.exchange.as_str().into(),
                    self.routing_key.as_str().into(),
                    BasicPublishOptions {
                        mandatory: true,
                        immediate: false,
                    },
                    body,
                    BasicProperties::default()
                        .with_delivery_mode(2)
                        .with_message_id(delivery_id.into()),
                )
                .await?
                .await
        })
        .await;
        let settlement = match settle {
            Ok(Ok(Confirmation::Ack(None))) => Ack,
            Ok(Ok(Confirmation::Nack(None))) => Nack,
            Ok(Ok(Confirmation::Ack(Some(_)) | Confirmation::Nack(Some(_)))) => Unroutable,
            Ok(Err(error)) if disconnected(&error) => DisconnectedAfterDispatch,
            Ok(Err(_)) | Ok(Ok(Confirmation::NotRequested)) => ConfirmUnavailable,
            Err(_) => ConfirmTimeout,
        };
        close(connection, self.broker.io_timeout).await;
        settlement.result()
    }
}

fn disconnected(error: &lapin::Error) -> bool {
    error.is_io_error()
        || matches!(
            error.kind(),
            ErrorKind::InvalidConnectionState(_) | ErrorKind::MissingHeartbeatError
        )
}
