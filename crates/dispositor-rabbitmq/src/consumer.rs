use crate::{
    Broker, ConfigurationError, MAX_INGRESS_BYTES, MAX_PREFETCH, close, valid_id, valid_route,
    valid_timeout,
};
use dispositor::{IntegrationPlan, ReceiverAdmissionError, Sdk};
use futures_util::StreamExt;
use lapin::{
    Connection, Consumer as AmqpConsumer, message::Delivery, options::*, types::FieldTable,
};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, timeout};

/// A host-reviewed binding to a fixed queue and exact compiled revision. This
/// subset does not translate or bypass HTTP receiver authorization policies.
#[derive(Clone)]
pub struct ConsumerBinding {
    queue: String,
    namespace: String,
    plan: IntegrationPlan,
    prefetch: u16,
    admission_timeout: Duration,
}

impl ConsumerBinding {
    pub fn new(
        queue: String,
        namespace: String,
        plan: IntegrationPlan,
        prefetch: u16,
        admission_timeout: Duration,
    ) -> Result<Self, ConfigurationError> {
        if queue.is_empty() || !valid_route(&queue) {
            return Err(ConfigurationError::Queue);
        }
        if !valid_id(&namespace) {
            return Err(ConfigurationError::Namespace);
        }
        if !(1..=MAX_PREFETCH).contains(&prefetch) {
            return Err(ConfigurationError::Prefetch);
        }
        if !valid_timeout(admission_timeout) {
            return Err(ConfigurationError::Timeout);
        }
        if !plan.docket().webhook || plan.docket().poll.is_some() || plan.http_receiver().is_some()
        {
            return Err(ConfigurationError::Plan);
        }
        Ok(Self {
            queue,
            namespace,
            plan,
            prefetch,
            admission_timeout,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Poison {
    MessageId,
    BodyLimit,
    Json,
    SdkValidation,
}

#[derive(Debug, Eq, PartialEq)]
pub enum IngressReceipt {
    /// Known durable admission (which can be a dedup hit); ACK locally sent.
    Admitted {
        event_key: String,
        job_id: String,
        redelivered: bool,
    },
    /// A terminal Basic.Reject (requeue=false) was locally sent.
    Rejected(Poison),
}

#[derive(Debug, Eq, PartialEq)]
pub enum IngressError {
    Setup,
    SetupTimeout,
    Disconnected,
    Closed,
    Admission(ReceiverAdmissionError),
    SettlementUncertain,
}

struct Session {
    stream: AmqpConsumer,
    connection: Connection,
}

/// One manual-ACK session, one SDK admission at a time, with bounded broker
/// prefetch. On failure, discard the session; the host owns reconnect/backoff.
pub struct Consumer {
    sdk: Arc<Sdk>,
    binding: ConsumerBinding,
    io_timeout: Duration,
    session: Option<Session>,
}

impl Consumer {
    pub async fn connect(
        broker: &Broker,
        binding: ConsumerBinding,
        sdk: Arc<Sdk>,
    ) -> Result<Self, IngressError> {
        let session = timeout(broker.setup_timeout, async {
            let (connection, channel) = broker.channel().await?;
            channel
                .basic_qos(binding.prefetch, BasicQosOptions { global: false })
                .await?;
            let stream = channel
                .basic_consume(
                    binding.queue.as_str().into(),
                    "".into(),
                    BasicConsumeOptions {
                        no_ack: false,
                        ..Default::default()
                    },
                    FieldTable::default(),
                )
                .await?;
            Ok::<_, lapin::Error>(Session { stream, connection })
        })
        .await
        .map_err(|_| IngressError::SetupTimeout)?
        .map_err(|_| IngressError::Setup)?;
        Ok(Self {
            sdk,
            binding,
            io_timeout: broker.io_timeout,
            session: Some(session),
        })
    }

    /// Wait for and settle one delivery. If canceled after taking a delivery,
    /// the dedicated session is dropped and cannot be reused. The broker can
    /// redeliver; a durable write may already have committed in that case.
    pub async fn next(&mut self) -> Result<IngressReceipt, IngressError> {
        self.next_until(std::future::pending())
            .await
            .expect("pending shutdown")
    }

    /// Stop waiting for a delivery on shutdown, but finish an admission and its
    /// settlement once this session owns the delivery.
    pub async fn next_until(
        &mut self,
        stop: impl std::future::Future<Output = ()>,
    ) -> Option<Result<IngressReceipt, IngressError>> {
        let Some(session) = self.session.as_mut() else {
            return Some(Err(IngressError::Closed));
        };
        let delivery = tokio::select! {
            biased;
            () = stop => return None,
            delivery = session.stream.next() => delivery,
        };
        // Hold the session locally until settlement completes. Cancellation must
        // not leave an unacknowledged delivery hidden on a reusable channel.
        let Some(session) = self.session.take() else {
            return Some(Err(IngressError::Closed));
        };
        let result = match delivery {
            Some(Ok(delivery)) => self.admit(delivery).await,
            _ => Err(IngressError::Disconnected),
        };
        if result.is_ok() {
            self.session = Some(session);
        } else {
            close(session.connection, self.io_timeout).await;
        }
        Some(result)
    }

    /// Stop consuming and release any buffered, unacknowledged deliveries.
    pub async fn close(self) {
        if let Some(session) = self.session {
            close(session.connection, self.io_timeout).await;
        }
    }

    async fn admit(&self, delivery: Delivery) -> Result<IngressReceipt, IngressError> {
        let (event_key, payload) = match parse(&self.binding.namespace, &delivery) {
            Ok(input) => input,
            Err(poison) => return self.reject(delivery, poison).await,
        };
        let job_id = match self
            .sdk
            .submit_authorized_receiver(
                &self.binding.plan,
                &event_key,
                &event_key,
                payload,
                Instant::now() + self.binding.admission_timeout,
            )
            .await
        {
            Ok(job) => job,
            Err(ReceiverAdmissionError::Invalid) => {
                return self.reject(delivery, Poison::SdkValidation).await;
            }
            // No ACK and no immediate requeue/redelivery loop on this channel.
            Err(error) => return Err(IngressError::Admission(error)),
        };
        let redelivered = delivery.redelivered;
        settled(
            self.io_timeout,
            delivery.ack(BasicAckOptions { multiple: false }),
        )
        .await?;
        Ok(IngressReceipt::Admitted {
            event_key,
            job_id,
            redelivered,
        })
    }

    async fn reject(
        &self,
        delivery: Delivery,
        poison: Poison,
    ) -> Result<IngressReceipt, IngressError> {
        settled(
            self.io_timeout,
            delivery.reject(BasicRejectOptions { requeue: false }),
        )
        .await?;
        Ok(IngressReceipt::Rejected(poison))
    }
}

fn parse(namespace: &str, delivery: &Delivery) -> Result<(String, serde_json::Value), Poison> {
    let id = delivery
        .properties
        .message_id()
        .as_ref()
        .map(|s| s.as_str())
        .filter(|id| valid_id(id))
        .ok_or(Poison::MessageId)?;
    let payload = parse_body(&delivery.data)?;
    // NUL is not allowed by valid_id, so the tuple encoding is unambiguous.
    let digest = Sha256::new()
        .chain_update(namespace)
        .chain_update([0])
        .chain_update(id)
        .finalize();
    Ok((format!("rabbitmq-v1-{digest:x}"), payload))
}

fn parse_body(body: &[u8]) -> Result<serde_json::Value, Poison> {
    if body.len() > MAX_INGRESS_BYTES {
        return Err(Poison::BodyLimit);
    }
    let payload = serde_json::from_slice(body).map_err(|_| Poison::Json)?;
    if serde_json::to_vec(&payload)
        .map_err(|_| Poison::Json)?
        .len()
        > MAX_INGRESS_BYTES
    {
        return Err(Poison::BodyLimit);
    }
    Ok(payload)
}

async fn settled(
    deadline: Duration,
    write: impl Future<Output = lapin::Result<bool>>,
) -> Result<(), IngressError> {
    match timeout(deadline, write).await {
        Ok(Ok(true)) => Ok(()),
        _ => Err(IngressError::SettlementUncertain),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_wire_and_normalized_json() {
        assert_eq!(
            parse_body(&vec![b' '; MAX_INGRESS_BYTES + 1]),
            Err(Poison::BodyLimit)
        );
        assert_eq!(parse_body(b"{"), Err(Poison::Json));
        let string = |s: &str| serde_json::to_vec(s).unwrap();
        assert!(parse_body(&string(&"a".repeat(MAX_INGRESS_BYTES - 2))).is_ok());
        // A short float can expand during normalization.
        let expanded = format!("[{}1e6]", "1e6,".repeat(MAX_INGRESS_BYTES / 4 - 2));
        assert!(expanded.len() <= MAX_INGRESS_BYTES);
        assert_eq!(parse_body(expanded.as_bytes()), Err(Poison::BodyLimit));
    }

    #[test]
    fn prefetch_and_policy_free_webhook_binding_fail_closed() {
        use ConfigurationError::*;
        let plan = dispositor::compile_yaml(include_str!(
            "../../../examples/transports/rabbitmq/native-webhook.yaml"
        ))
        .unwrap();
        let bind = |plan, prefetch| {
            ConsumerBinding::new(
                "fixture-q".into(),
                "fixture".into(),
                plan,
                prefetch,
                Duration::from_secs(1),
            )
        };
        assert_eq!(bind(plan.clone(), 0).err(), Some(Prefetch));
        assert_eq!(bind(plan.clone(), MAX_PREFETCH + 1).err(), Some(Prefetch));
        assert!(bind(plan, MAX_PREFETCH).is_ok());
        let polling_only =
            dispositor::compile_yaml(include_str!("../../../examples/native-http.yaml")).unwrap();
        // This example includes a poll, so it cannot back a dedicated consumer.
        assert_eq!(bind(polling_only, 1).err(), Some(Plan));
    }
}
