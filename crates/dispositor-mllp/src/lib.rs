//! Host-embedded TCP/MLLP receiver and single-attempt sender. A receiver ACK
//! confirms SDK admission, not transformation or downstream delivery.

mod wire;

use dispositor::{IntegrationPlan, ReceiverAdmissionError, Sdk, contracts::DeliveryOutcome};
use serde_json::json;
use std::{
    future::Future,
    io,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinSet,
    time::{Instant, sleep_until, timeout_at},
};
use wire::{Ack, Frames, MAX_ACK_BYTES, WorkBudget, frame, message_control, token};

const MAX_FRAME_BYTES: usize = 1024 * 1024;
const MAX_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Clone, Copy, Debug)]
pub struct ReceiverLimits {
    pub max_frame_bytes: usize,
    pub max_connections: usize,
    pub max_frames_per_connection: usize,
    pub idle_timeout: Duration,
    pub work_timeout: Duration,
}

impl Default for ReceiverLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: 64 * 1024,
            max_connections: 16,
            max_frames_per_connection: 128,
            idle_timeout: Duration::from_secs(10),
            work_timeout: Duration::from_secs(30),
        }
    }
}

fn valid_frame_limit(bytes: usize) -> bool {
    (1..=MAX_FRAME_BYTES).contains(&bytes)
}

fn valid_timeout(timeout: Duration) -> bool {
    !timeout.is_zero() && timeout <= MAX_TIMEOUT
}

/// One reviewed plan and named, host-trusted peer per listener. The exact
/// source IP filter is a guardrail, not authentication; isolate the listener
/// or authenticate the link outside this crate. Do not route by HL7 fields.
#[derive(Clone)]
pub struct Receiver {
    sdk: Sdk,
    plan: Arc<IntegrationPlan>,
    peer_ip: IpAddr,
    peer_id: String,
    limits: ReceiverLimits,
}

impl Receiver {
    pub fn new(
        sdk: Sdk,
        plan: IntegrationPlan,
        peer_ip: IpAddr,
        peer_id: &str,
        limits: ReceiverLimits,
    ) -> io::Result<Self> {
        if !plan.docket().webhook || plan.http_receiver().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "MLLP requires a native webhook plan without HTTP receiver policy",
            ));
        }
        if !token(peer_id) || peer_ip.is_unspecified() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid trusted MLLP peer",
            ));
        }
        if !valid_frame_limit(limits.max_frame_bytes)
            || !(1..=128).contains(&limits.max_connections)
            || !(1..=1024).contains(&limits.max_frames_per_connection)
            || !valid_timeout(limits.idle_timeout)
            || !valid_timeout(limits.work_timeout)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid MLLP receiver limits",
            ));
        }
        Ok(Self {
            sdk,
            plan: Arc::new(plan),
            peer_ip,
            peer_id: peer_id.into(),
            limits,
        })
    }

    /// Accept only while a bounded connection slot is available. Shutdown
    /// stops accepting and reading new frames; in-flight admission/ACKs may
    /// finish. Signal shutdown rather than aborting this future.
    pub async fn serve(
        &self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()>,
    ) -> io::Result<()> {
        tokio::pin!(shutdown);
        let (stop, _) = watch::channel(false);
        let mut connections = JoinSet::new();
        let mut result = loop {
            tokio::select! {
                biased;
                () = &mut shutdown => break Ok(()),
                Some(done) = connections.join_next(), if !connections.is_empty() => {
                    if let Err(error) = done {
                        break Err(io::Error::other(error));
                    }
                }
                incoming = listener.accept(), if connections.len() < self.limits.max_connections => {
                    match incoming {
                        Ok((socket, remote)) if remote.ip() == self.peer_ip => {
                            let receiver = self.clone();
                            let stopping = stop.subscribe();
                            connections.spawn(async move { receiver.connection(socket, stopping).await });
                        }
                        Ok(_) => {},
                        Err(error) => break Err(error),
                    }
                }
            }
        };
        drop(listener);
        stop.send_replace(true);
        while let Some(done) = connections.join_next().await {
            if let Err(error) = done {
                result = result.and(Err(io::Error::other(error)));
            }
        }
        result
    }

    async fn connection(&self, mut socket: TcpStream, mut stopping: watch::Receiver<bool>) {
        let mut frames = Frames::default();
        for _ in 0..self.limits.max_frames_per_connection {
            let incoming = tokio::select! {
                biased;
                _ = stopping.changed() => return,
                incoming = frames.next(
                    &mut socket,
                    self.limits.max_frame_bytes,
                    self.limits.idle_timeout,
                    WorkBudget::FromFrameStart(self.limits.work_timeout),
                ) => incoming,
            };
            let Ok(Some((bytes, deadline))) = incoming else {
                return;
            };
            let Ok(hl7) = std::str::from_utf8(&bytes) else {
                return;
            };
            let Some(control) = message_control(hl7) else {
                return;
            };
            // ':' cannot appear in either token. Both keys are transport and
            // peer scoped; the SDK additionally scopes the event by route.
            let key = format!("mllp:{}:{control}", self.peer_id);
            let admission = self.sdk.submit_authorized_receiver(
                &self.plan,
                &key,
                &key,
                json!({"hl7": hl7}),
                deadline,
            );
            tokio::pin!(admission);
            let ack = tokio::select! {
                biased;
                () = sleep_until(deadline) => {
                    // Never cancel an SDK write on socket timeout. Close now,
                    // finish the admission future in the same bounded slot.
                    drop(socket);
                    let _ = admission.await;
                    return;
                }
                result = &mut admission => match result {
                    Ok(_) => Ack::Accept,
                    Err(ReceiverAdmissionError::Inactive | ReceiverAdmissionError::Capacity) => Ack::Error,
                    Err(ReceiverAdmissionError::Invalid) => Ack::Reject,
                    Err(ReceiverAdmissionError::Deadline | ReceiverAdmissionError::Uncertain) => return,
                },
            };
            let ack = ack.encode(&key, control);
            if Instant::now() >= deadline
                || !matches!(
                    timeout_at(deadline, socket.write_all(&ack)).await,
                    Ok(Ok(()))
                )
            {
                return;
            }
        }
        let _ = socket.shutdown().await;
    }
}

#[derive(Clone, Copy, Debug)]
pub struct OutboundLimits {
    pub max_frame_bytes: usize,
    /// One end-to-end budget for connect, write and one ACK.
    pub timeout: Duration,
}

impl Default for OutboundLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: 64 * 1024,
            timeout: Duration::from_secs(30),
        }
    }
}

/// Replace the transform-provided MSH-10 with the durable wire identity.
/// Reject messages outside this adapter's minimal HL7 profile before rewriting.
pub fn with_delivery_control(hl7: &str, stable_id: &str) -> Option<String> {
    let control = message_control(hl7)?;
    if !token(stable_id) {
        return None;
    }
    // MSH-10 is field index 9 (MSH-1 is the delimiter itself). The parsed
    // control is a subslice of the original frame, not an arbitrary match.
    let offset = control.as_ptr() as usize - hl7.as_ptr() as usize;
    let mut wired = hl7.to_owned();
    wired.replace_range(offset..offset + control.len(), stable_id);
    Some(wired)
}

/// Open one TCP connection, send one message and read one correlated ACK. The
/// caller owns the stable identity and must set MSH-10 to that same token. No
/// retry is made. Once a write is attempted, missing or invalid evidence is
/// Unknown, even when the local write reports failure.
pub async fn send_once(
    endpoint: SocketAddr,
    stable_id: &str,
    hl7: &str,
    limits: OutboundLimits,
) -> DeliveryOutcome {
    use DeliveryOutcome::*;
    if !valid_frame_limit(limits.max_frame_bytes)
        || !valid_timeout(limits.timeout)
        || hl7.len() > limits.max_frame_bytes
        || message_control(hl7) != Some(stable_id)
    {
        return PermanentRejection;
    }
    let deadline = Instant::now() + limits.timeout;
    let bytes = frame(hl7);
    let Ok(Ok(mut socket)) = timeout_at(deadline, TcpStream::connect(endpoint)).await else {
        return RetryableRejection;
    };
    if Instant::now() >= deadline {
        return RetryableRejection;
    }
    if !matches!(
        timeout_at(deadline, socket.write_all(&bytes)).await,
        Ok(Ok(()))
    ) {
        return Unknown;
    }
    let Ok(Some((reply, _))) = Frames::default()
        .next(
            &mut socket,
            MAX_ACK_BYTES,
            limits.timeout,
            WorkBudget::Absolute(deadline),
        )
        .await
    else {
        return Unknown;
    };
    let ack = std::str::from_utf8(&reply)
        .ok()
        .and_then(|text| Ack::parse(text, stable_id));
    if Instant::now() >= deadline {
        return Unknown;
    }
    match ack {
        Some(Ack::Accept) => Confirmed,
        Some(Ack::Error) => RetryableRejection,
        Some(Ack::Reject) => PermanentRejection,
        None => Unknown,
    }
}
