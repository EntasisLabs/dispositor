use crate::{
    FRAME_PREFIX_BYTES, MAX_CALL_DURATION, MAX_MESSAGE_BYTES, MAX_PAYLOAD_BYTES, MAX_REPLY_BYTES,
    REJECTION_HEADER, SUBMIT_PATH, frame_size, grpc_content_type,
    v1::{SubmitRequest, SubmitResponse, receiver_server},
    valid_id,
};
use dispositor::{IntegrationPlan, ReceiverAdmissionError, Sdk};
use http::{HeaderMap, Method, Request as HttpRequest, Response as HttpResponse};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use std::{
    future::Future,
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, timeout_at},
};
use tokio_stream::{StreamExt, wrappers::TcpListenerStream};
use tonic::{
    Code, Request, Response, Status,
    body::{BoxBody, boxed},
    transport::{Server, server::Connected},
};
use tower::{ServiceExt, layer::layer_fn, service_fn};

const MAX_CONNECTIONS: usize = 16;
const STREAMS_PER_CONNECTION: u32 = 8;
const MAX_IN_FLIGHT: usize = 8;
const MAX_FRAME_BYTES: usize = MAX_MESSAGE_BYTES + FRAME_PREFIX_BYTES;

/// A listener bound to exactly one host-configured native webhook plan.
/// The host must restrict access to trusted local processes.
pub struct Receiver(Admission);

#[derive(Clone)]
struct Admission {
    sdk: Sdk,
    plan: Arc<IntegrationPlan>,
}

impl Receiver {
    /// Rejects non-webhooks and plans with HTTP-specific receiver policy rather
    /// than bypassing authentication, rate limits, or other HTTP policy.
    pub fn new(sdk: Sdk, plan: IntegrationPlan) -> io::Result<Self> {
        if !plan.docket().webhook || plan.http_receiver().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "gRPC requires a native webhook without HTTP receiver policy",
            ));
        }
        Ok(Self(Admission {
            sdk,
            plan: Arc::new(plan),
        }))
    }

    /// Serve only on a literal loopback TCP listener. `shutdown` stops intake;
    /// admitted SDK operations can still complete after their caller goes away.
    pub async fn serve(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()> + Send,
    ) -> io::Result<()> {
        if !listener.local_addr()?.ip().is_loopback() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "gRPC requires loopback",
            ));
        }
        let sockets = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        let incoming = TcpListenerStream::new(listener).filter_map(move |result| match result {
            Ok(socket) => sockets.clone().try_acquire_owned().ok().map(|permit| {
                Ok(Connection {
                    socket,
                    _permit: permit,
                })
            }),
            Err(error) => Some(Err(error)),
        });
        let calls = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
        Server::builder()
            .max_concurrent_streams(STREAMS_PER_CONNECTION)
            .http2_max_header_list_size(8 * 1024)
            .max_connection_age(Duration::from_secs(60))
            .layer(layer_fn(move |inner: tonic::service::Routes| {
                let calls = calls.clone();
                service_fn(move |request| {
                    let inner = inner.clone();
                    let calls = calls.clone();
                    async move {
                        Ok::<_, std::convert::Infallible>(
                            dispatch(inner, calls, request)
                                .await
                                .unwrap_or_else(|error| error.into_http()),
                        )
                    }
                })
            }))
            .add_service(
                receiver_server::ReceiverServer::new(self.0)
                    .max_decoding_message_size(MAX_MESSAGE_BYTES)
                    .max_encoding_message_size(MAX_REPLY_BYTES),
            )
            .serve_with_incoming_shutdown(incoming, shutdown)
            .await
            .map_err(|_| io::Error::other("gRPC listener failed"))
    }
}

#[derive(Clone)]
struct Budget {
    deadline: Instant,
    permit: Arc<OwnedSemaphorePermit>,
}

fn invalid() -> Status {
    rejection(
        Status::invalid_argument("invalid admission request"),
        "permanent",
    )
}

fn oversized() -> Status {
    rejection(
        Status::resource_exhausted("admission message too large"),
        "permanent",
    )
}

fn busy() -> Status {
    rejection(
        Status::resource_exhausted("admission capacity exceeded"),
        "retryable",
    )
}

fn expired() -> Status {
    Status::deadline_exceeded("admission deadline elapsed; retry with the same event key")
}

fn rejection(mut status: Status, disposition: &'static str) -> Status {
    status.metadata_mut().insert(
        REJECTION_HEADER,
        disposition.parse().expect("static metadata"),
    );
    status
}

fn deadline(headers: &HeaderMap, now: Instant) -> Option<Instant> {
    let mut values = headers.get_all("grpc-timeout").iter();
    let Some(header) = values.next() else {
        return Some(now + MAX_CALL_DURATION);
    };
    if values.next().is_some() {
        return None;
    }
    let (unit, digits) = header.as_bytes().split_last()?;
    if digits.is_empty() || digits.len() > 8 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let number: u64 = std::str::from_utf8(digits).ok()?.parse().ok()?;
    let timeout = match unit {
        b'H' => Duration::from_secs(number * 3600),
        b'M' => Duration::from_secs(number * 60),
        b'S' => Duration::from_secs(number),
        b'm' => Duration::from_millis(number),
        b'u' => Duration::from_micros(number),
        b'n' => Duration::from_nanos(number),
        _ => return None,
    };
    Some(now + timeout.min(MAX_CALL_DURATION))
}

#[allow(clippy::result_large_err)] // tonic's Status is the wire error type.
async fn dispatch(
    inner: tonic::service::Routes,
    calls: Arc<Semaphore>,
    mut request: HttpRequest<BoxBody>,
) -> Result<HttpResponse<BoxBody>, Status> {
    let now = Instant::now();
    if request.uri().path_and_query().map(|p| p.as_str()) != Some(SUBMIT_PATH) {
        return Err(Status::unimplemented("unknown admission method"));
    }
    if request.method() != Method::POST
        || !grpc_content_type(request.headers())
        || request
            .headers()
            .get_all("grpc-encoding")
            .iter()
            .any(|v| v != "identity")
    {
        return Err(invalid());
    }
    let deadline = deadline(request.headers(), now).ok_or_else(invalid)?;
    if now >= deadline {
        return Err(expired());
    }
    request.extensions_mut().insert(Budget {
        deadline,
        permit: Arc::new(calls.try_acquire_owned().map_err(|_| busy())?),
    });
    let result = timeout_at(deadline, async move {
        // Enforce a total wire-body cap (not just per message), reject extra
        // frames and compression before handing the unary request to tonic.
        let (parts, body) = request.into_parts();
        let collected = Limited::new(body, MAX_FRAME_BYTES)
            .collect()
            .await
            .map_err(|err| {
                if err.is::<LengthLimitError>() {
                    oversized()
                } else {
                    invalid()
                }
            })?;
        if collected.trailers().is_some() {
            return Err(invalid());
        }
        let bytes = collected.to_bytes();
        let size = frame_size(&bytes).ok_or_else(invalid)?;
        if size > MAX_MESSAGE_BYTES {
            return Err(oversized());
        }
        if size != bytes.len() - FRAME_PREFIX_BYTES {
            return Err(invalid());
        }
        let response = inner
            .oneshot(HttpRequest::from_parts(parts, boxed(Full::new(bytes))))
            .await
            .map_err(|_| Status::internal("admission unavailable"))?;
        // Generated protobuf decoder errors can include implementation diagnostics.
        // A trailers-only non-OK response with no native marker is not forwarded.
        let headers = response.headers();
        if headers.contains_key("grpc-status") && !headers.contains_key(REJECTION_HEADER) {
            return Err(
                match headers
                    .get("grpc-status")
                    .map(|v| Code::from_bytes(v.as_bytes()))
                {
                    Some(Code::DeadlineExceeded) => expired(),
                    Some(Code::Unavailable) => uncertain(),
                    _ => Status::internal("admission unavailable"),
                },
            );
        }
        Ok(response)
    })
    .await;
    if Instant::now() >= deadline {
        return Err(expired());
    }
    result.map_err(|_| expired())?
}

fn uncertain() -> Status {
    Status::unavailable("admission outcome unavailable; retry with the same event key")
}

#[tonic::async_trait]
impl receiver_server::Receiver for Admission {
    async fn submit(
        &self,
        mut request: Request<SubmitRequest>,
    ) -> Result<Response<SubmitResponse>, Status> {
        let Budget { deadline, permit } = request
            .extensions_mut()
            .remove::<Budget>()
            .ok_or_else(|| Status::internal("admission unavailable"))?;
        let SubmitRequest {
            event_key,
            record_id,
            json_payload,
        } = request.into_inner();
        if json_payload.len() > MAX_PAYLOAD_BYTES {
            return Err(oversized());
        }
        if !valid_id(&event_key) || !valid_id(&record_id) {
            return Err(invalid());
        }
        let payload = serde_json::from_slice(&json_payload).map_err(|_| invalid())?;
        if Instant::now() >= deadline {
            return Err(expired());
        }

        // A lost stream or outer deadline does not cancel an in-flight ledger
        // write. Retain the admission slot until the SDK actually returns.
        // The P09 SDK calls synchronous SQLite underneath its async API.
        // Run it off the transport executor so a busy write cannot stall the
        // response timer or unrelated connections (also on current-thread hosts).
        let admission = self.clone();
        let runtime = tokio::runtime::Handle::current();
        let (admission_id, event_key) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            runtime
                .block_on(admission.sdk.submit_authorized_receiver(
                    &admission.plan,
                    &event_key,
                    &record_id,
                    payload,
                    deadline,
                ))
                .map(|id| (id, event_key))
        })
        .await
        .map_err(|_| uncertain())?
        .map_err(|error| match error {
            ReceiverAdmissionError::Inactive => rejection(
                Status::failed_precondition("receiver revision is no longer active"),
                "retryable",
            ),
            ReceiverAdmissionError::Invalid => invalid(),
            ReceiverAdmissionError::Deadline => expired(),
            ReceiverAdmissionError::Capacity => busy(),
            ReceiverAdmissionError::Uncertain => uncertain(),
        })?;
        Ok(Response::new(SubmitResponse {
            admission_id,
            event_key,
        }))
    }
}

struct Connection {
    socket: TcpStream,
    _permit: OwnedSemaphorePermit,
}
impl Connected for Connection {
    type ConnectInfo = ();
    fn connect_info(&self) -> Self::ConnectInfo {}
}
impl AsyncRead for Connection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_read(cx, buf)
    }
}
impl AsyncWrite for Connection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.socket).poll_write(cx, bytes)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}
