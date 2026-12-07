//! Host authority and supervision for revision-pinned native transports.
use crate::{io, read_bounded};
use dispositor::{
    IntegrationPlan, NativeAttempt, NativeEgress, Sdk,
    contracts::{
        DeliveryOutcome,
        docket::native::{Broker, Delivery, Receiver, Target},
    },
};
use sha2::{Digest, Sha256};
use std::{net::SocketAddr, path::Path, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
    task::JoinHandle,
    time::{Instant, sleep},
};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Credentials {
    username: String,
    password: String,
}

fn broker(
    plan: &IntegrationPlan,
    direction: &str,
    resource: &[&str],
    config: &Broker,
    timeout: Duration,
) -> Option<dispositor_rabbitmq::Broker> {
    let docket = plan.docket();
    let scope = (
        direction,
        &docket.tenant,
        &docket.integration,
        resource,
        config.address.to_string(),
        &config.vhost,
        &config.credential_ref,
    );
    let digest = Sha256::digest(serde_json::to_vec(&scope).ok()?);
    let path = std::env::var_os(format!("DISPOSITOR_AMQP_FILE_{digest:X}"))?;
    let path = Path::new(&path);
    if !path.is_absolute() || !path.metadata().ok()?.is_file() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if path.metadata().ok()?.permissions().mode() & 0o077 != 0 {
            return None;
        }
    }
    let credentials: Credentials = serde_json::from_slice(&read_bounded(path, 4096).ok()?).ok()?;
    if [&credentials.username, &credentials.password]
        .iter()
        .any(|s| s.is_empty() || s.chars().any(char::is_control))
    {
        return None;
    }
    let mut uri = url::Url::parse(&format!("amqp://{}/", config.address)).ok()?;
    uri.set_username(&credentials.username).ok()?;
    uri.set_password(Some(&credentials.password)).ok()?;
    uri.path_segments_mut().ok()?.clear().push(&config.vhost);
    uri.query_pairs_mut().append_pair("heartbeat", "5");
    dispositor_rabbitmq::Broker::new(uri.into(), timeout, timeout).ok()
}

pub(super) struct Egress(Semaphore);
impl Default for Egress {
    fn default() -> Self {
        Self(Semaphore::new(8))
    }
}

#[async_trait::async_trait]
impl NativeEgress for Egress {
    fn authorized(&self, plan: &IntegrationPlan, destination: &str, delivery: &Delivery) -> bool {
        match &delivery.target {
            Target::Rabbitmq {
                broker: config,
                exchange,
                routing_key,
            } => broker(
                plan,
                "out",
                &[destination, exchange, routing_key],
                config,
                Duration::from_secs(delivery.timeout_seconds.into()),
            )
            .is_some(),
            _ => true, // the approved package is the loopback target grant
        }
    }

    async fn send_once(&self, attempt: NativeAttempt<'_>) -> DeliveryOutcome {
        use DeliveryOutcome::*;
        let NativeAttempt {
            plan,
            destination,
            delivery,
            id,
            output,
        } = attempt;
        let Ok(_slot) = self.0.try_acquire() else {
            return RetryableRejection;
        };
        let timeout = Duration::from_secs(delivery.timeout_seconds.into());
        match &delivery.target {
            Target::Grpc { address } => match dispositor_grpc::AttemptClient::new(*address) {
                // The durable ID satisfies both wire token grammars even when
                // the input record ID is arbitrary Unicode or contains spaces.
                Ok(client) => client.send(id, id, output, Instant::now() + timeout).await,
                Err(_) => PermanentRejection,
            },
            Target::Mllp { address } => {
                let Some(hl7) = output.get("hl7").and_then(serde_json::Value::as_str) else {
                    return PermanentRejection;
                };
                let limits = dispositor_mllp::OutboundLimits {
                    timeout,
                    ..Default::default()
                };
                if hl7.len() > limits.max_frame_bytes {
                    return PermanentRejection;
                }
                let stable_id = format!("{:x}", Sha256::digest(id.as_bytes()));
                let Some(wired) = dispositor_mllp::with_delivery_control(hl7, &stable_id) else {
                    return PermanentRejection;
                };
                dispositor_mllp::send_once(*address, &stable_id, &wired, limits).await
            }
            Target::Rabbitmq {
                broker: config,
                exchange,
                routing_key,
            } => {
                let Some(broker) = broker(
                    plan,
                    "out",
                    &[destination, exchange, routing_key],
                    config,
                    timeout,
                ) else {
                    return RetryableRejection;
                };
                let Ok(client) = dispositor_rabbitmq::Publisher::new(
                    broker,
                    exchange.clone(),
                    routing_key.clone(),
                ) else {
                    return PermanentRejection;
                };
                let Ok(body) = serde_json::to_vec(output) else {
                    return PermanentRejection;
                };
                let result = client.publish(id, &body).await;
                // A fan-out NACK does not prove that every routed queue rejected it.
                if result.settlement == dispositor_rabbitmq::Settlement::Nack {
                    Unknown
                } else {
                    result.outcome
                }
            }
        }
    }
}

pub(super) fn verify(plan: &IntegrationPlan) -> io::Result<()> {
    if let Some(Receiver::Rabbitmq {
        broker: config,
        queue,
        namespace,
        ..
    }) = plan.native_receiver()
        && broker(plan, "in", &[queue, namespace], config, STEP).is_none()
    {
        return Err(io::Error::other(
            "receiver.native.broker: no usable scoped credential grant",
        ));
    }
    let egress = Egress::default();
    for (name, target) in plan.native_destinations() {
        if !egress.authorized(plan, name, target) {
            return Err(io::Error::other(
                "forwarding native broker: no usable scoped credential grant",
            ));
        }
    }
    Ok(())
}

const STEP: Duration = Duration::from_secs(3);

/// Bind a new socket before activation, except when replacing the currently
/// owned address. On same-address replacement, close the old socket/backlog
/// rather than let pre-cutover connections enter the new revision.
pub(super) async fn prepare(
    plan: &IntegrationPlan,
    current: Option<&Ingress>,
) -> io::Result<Option<TcpListener>> {
    verify(plan)?;
    let address = plan.native_receiver().and_then(Receiver::listen);
    match address {
        Some(addr) if current.and_then(|i| i.address) != Some(addr) => TcpListener::bind(addr)
            .await
            .map(Some)
            .map_err(|e| io::Error::new(e.kind(), "receiver.native.listen: could not bind")),
        _ => Ok(None),
    }
}

pub(super) struct Ingress {
    revision: String,
    address: Option<SocketAddr>,
    stop: watch::Sender<()>,
    task: JoinHandle<()>,
}
impl Ingress {
    pub fn start(sdk: Sdk, plan: IntegrationPlan, listener: Option<TcpListener>) -> Option<Self> {
        let profile = plan.native_receiver()?.clone();
        let revision = plan.revision().0.clone();
        let address = profile.listen();
        let (stop, rx) = watch::channel(());
        let task = tokio::spawn(supervise(Arc::new(sdk), plan, profile, listener, rx));
        Some(Self {
            revision,
            address,
            stop,
            task,
        })
    }
    pub fn matches(&self, plan: &IntegrationPlan) -> bool {
        self.revision == plan.revision().0
    }
    pub(super) fn address(&self) -> Option<SocketAddr> {
        self.address
    }
    pub(super) fn begin_stop(self) -> JoinHandle<()> {
        drop(self.stop);
        self.task
    }
    pub async fn stop(self) {
        let _ = self.begin_stop().await;
    }
}

async fn stopped(mut stop: watch::Receiver<()>) {
    let _ = stop.changed().await;
}

async fn supervise(
    sdk: Arc<Sdk>,
    plan: IntegrationPlan,
    profile: Receiver,
    mut listener: Option<TcpListener>,
    stop: watch::Receiver<()>,
) {
    let mut delay = Duration::from_millis(250);
    loop {
        if stop.has_changed().is_err() || !is_current(&sdk, &plan) {
            return;
        }
        let started = Instant::now();
        match &profile {
            Receiver::Rabbitmq { .. } => run_rabbit(&sdk, &plan, &profile, stop.clone()).await,
            _ => {
                let bound = match listener.take() {
                    Some(socket) => Ok(socket),
                    None => TcpListener::bind(profile.listen().expect("TCP profile")).await,
                };
                if let Ok(socket) = bound {
                    let _ = match &profile {
                        Receiver::Grpc { .. } => {
                            match dispositor_grpc::Receiver::new((*sdk).clone(), plan.clone()) {
                                Ok(server) => server.serve(socket, stopped(stop.clone())).await,
                                Err(e) => Err(e),
                            }
                        }
                        Receiver::Mllp {
                            peer_ip, peer_id, ..
                        } => match dispositor_mllp::Receiver::new(
                            (*sdk).clone(),
                            plan.clone(),
                            *peer_ip,
                            peer_id,
                            Default::default(),
                        ) {
                            Ok(server) => server.serve(socket, stopped(stop.clone())).await,
                            Err(e) => Err(e),
                        },
                        Receiver::Rabbitmq { .. } => unreachable!(),
                    };
                }
            }
        }
        if stop.has_changed().is_err() || !is_current(&sdk, &plan) {
            return;
        }
        if started.elapsed() >= Duration::from_secs(30) {
            delay = Duration::from_millis(250);
        }
        eprintln!("native receiver session ended; retrying with bounded backoff");
        tokio::select! { _ = stopped(stop.clone()) => return, _ = sleep(delay) => {} }
        delay = (2 * delay).min(Duration::from_secs(8));
    }
}

fn is_current(sdk: &Sdk, plan: &IntegrationPlan) -> bool {
    let d = plan.docket();
    sdk.active(&d.tenant, &d.integration)
        .is_ok_and(|p| p.revision() == plan.revision())
}

async fn run_rabbit(
    sdk: &Arc<Sdk>,
    plan: &IntegrationPlan,
    profile: &Receiver,
    stop: watch::Receiver<()>,
) {
    let Receiver::Rabbitmq {
        broker: config,
        queue,
        namespace,
        prefetch,
    } = profile
    else {
        return;
    };
    let Some(broker) = broker(plan, "in", &[queue, namespace], config, STEP) else {
        return;
    };
    let Ok(binding) = dispositor_rabbitmq::ConsumerBinding::new(
        queue.clone(),
        namespace.clone(),
        plan.clone(),
        *prefetch,
        STEP,
    ) else {
        return;
    };
    let consumer = tokio::select! {
        biased;
        _ = stopped(stop.clone()) => return,
        consumer = dispositor_rabbitmq::Consumer::connect(&broker, binding, sdk.clone()) => consumer,
    };
    let Ok(mut consumer) = consumer else {
        return;
    };
    while matches!(
        consumer.next_until(stopped(stop.clone())).await,
        Some(Ok(_))
    ) {}
    consumer.close().await;
}
