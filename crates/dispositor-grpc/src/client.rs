use crate::{
    DeliveryOutcome, FRAME_PREFIX_BYTES, MAX_CALL_DURATION, MAX_MESSAGE_BYTES, MAX_PAYLOAD_BYTES,
    MAX_REPLY_BYTES, REJECTION_HEADER, frame_size, grpc_content_type,
    v1::{SubmitRequest, SubmitResponse, receiver_client::ReceiverClient},
    valid_id,
};
use http::{Request as HttpRequest, Response as HttpResponse, StatusCode};
use http_body_util::{BodyExt, Full, Limited};
use serde_json::Value;
use std::{future, io, net::SocketAddr, sync::Arc};
use tokio::{
    sync::Semaphore,
    time::{Instant, timeout_at},
};
use tonic::{
    Code, Request, Status,
    body::{BoxBody, boxed},
    transport::Endpoint,
};
use tower::{ServiceExt, service_fn};

/// One direct unary call per attempt; the caller owns durable retry policy.
/// Clones share the eight-attempt local concurrency bound.
#[derive(Clone)]
pub struct AttemptClient {
    endpoint: Endpoint,
    slots: Arc<Semaphore>,
}

impl AttemptClient {
    /// Use only a trusted, literal loopback endpoint selected by the host.
    pub fn new(peer: SocketAddr) -> io::Result<Self> {
        if !peer.ip().is_loopback() || peer.port() == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "gRPC requires a loopback peer with a port",
            ));
        }
        let endpoint = Endpoint::from_shared(format!("http://{peer}"))
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid gRPC peer"))?
            .http2_max_header_list_size(8 * 1024)
            .buffer_size(1);
        Ok(Self {
            endpoint,
            slots: Arc::new(Semaphore::new(8)),
        })
    }

    /// Pass the same persisted event key, record ID and payload on every
    /// retry. `Confirmed` means peer admission only, not downstream success.
    pub async fn send(
        &self,
        event_key: &str,
        record_id: &str,
        payload: &Value,
        deadline: Instant,
    ) -> DeliveryOutcome {
        use DeliveryOutcome::*;
        let deadline = deadline.min(Instant::now() + MAX_CALL_DURATION);
        let Ok(_permit) = self.slots.try_acquire() else {
            return RetryableRejection;
        };
        if !valid_id(event_key) || !valid_id(record_id) {
            return PermanentRejection;
        }
        let mut json = BoundedJson(Vec::new());
        if serde_json::to_writer(&mut json, payload).is_err() {
            return PermanentRejection;
        }
        if Instant::now() >= deadline {
            return RetryableRejection;
        }
        // A fresh direct connection per attempt, no retry layer or redirect.
        // A connect failure cannot have dispatched Submit.
        let Ok(Ok(channel)) = timeout_at(deadline, self.endpoint.connect()).await else {
            return RetryableRejection;
        };
        let service = service_fn(|request: HttpRequest<BoxBody>| {
            let channel = channel.clone();
            async move {
                let response = channel
                    .oneshot(request)
                    .await
                    .map_err(|_| invalid_reply())?;
                checked_reply(response).await
            }
        });
        let mut client = ReceiverClient::new(service)
            .max_encoding_message_size(MAX_MESSAGE_BYTES)
            .max_decoding_message_size(MAX_REPLY_BYTES);
        let mut request = Request::new(SubmitRequest {
            event_key: event_key.into(),
            record_id: record_id.into(),
            json_payload: json.0,
        });
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return RetryableRejection;
        }
        request.set_timeout(remaining);
        let result = timeout_at(deadline, client.submit(request)).await;
        if Instant::now() >= deadline {
            return Unknown;
        }
        match result {
            Ok(Ok(response)) if valid_confirmation(event_key, response.get_ref()) => Confirmed,
            Ok(Err(status)) => classify(&status),
            _ => Unknown,
        }
    }
}

fn invalid_reply() -> Status {
    Status::unknown("invalid admission reply")
}

#[allow(clippy::result_large_err)] // tonic's Status is the wire error type.
async fn checked_reply(response: HttpResponse<BoxBody>) -> Result<HttpResponse<BoxBody>, Status> {
    // Tonic's unary helper accepts the first message and may accept HTTP 200
    // without grpc-status. Require the complete native v1 acknowledgment and
    // cap the *total* reply before handing it to the generated decoder.
    let (parts, body) = response.into_parts();
    if parts.status != StatusCode::OK || !grpc_content_type(&parts.headers) {
        return Err(invalid_reply());
    }
    let collected = Limited::new(body, MAX_REPLY_BYTES + FRAME_PREFIX_BYTES)
        .collect()
        .await
        .map_err(|_| invalid_reply())?;
    let trailers = collected.trailers().cloned();
    let data = collected.to_bytes();
    let status_header = parts.headers.get_all("grpc-status");
    let mut statuses = status_header.iter();
    if let Some(status) = statuses.next() {
        // Only a trailers-only non-OK response may carry an initial status.
        if status == "0" || statuses.next().is_some() || !data.is_empty() || trailers.is_some() {
            return Err(invalid_reply());
        }
    } else {
        let trailers = trailers.as_ref().ok_or_else(invalid_reply)?;
        let statuses = trailers.get_all("grpc-status");
        let mut values = statuses.iter();
        if values.next().is_none_or(|v| v != "0")
            || values.next().is_some()
            || frame_size(&data)
                .is_none_or(|size| data.len().checked_sub(FRAME_PREFIX_BYTES) != Some(size))
        {
            return Err(invalid_reply());
        }
    }
    let body = if let Some(trailers) = trailers {
        boxed(Full::new(data).with_trailers(future::ready(Some(Ok(trailers)))))
    } else {
        boxed(Full::new(data))
    };
    Ok(HttpResponse::from_parts(parts, body))
}

fn valid_confirmation(key: &str, reply: &SubmitResponse) -> bool {
    reply.event_key == key
        && reply.admission_id.strip_prefix("dsp-").is_some_and(|hash| {
            hash.len() == 64
                && hash
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        })
}

fn classify(status: &Status) -> DeliveryOutcome {
    use DeliveryOutcome::*;
    let all = status.metadata().get_all(REJECTION_HEADER);
    let mut values = all.iter();
    let marker = values.next().and_then(|v| v.to_str().ok());
    if values.next().is_some() {
        return Unknown;
    }
    // Do not infer rejection from a library/transport status alone. Only a
    // trusted v1 peer can attest to these pre-admission dispositions.
    match (status.code(), marker) {
        (Code::InvalidArgument | Code::ResourceExhausted, Some("permanent")) => PermanentRejection,
        (Code::ResourceExhausted | Code::FailedPrecondition, Some("retryable")) => {
            RetryableRejection
        }
        _ => Unknown,
    }
}

struct BoundedJson(Vec<u8>);
impl io::Write for BoundedJson {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_PAYLOAD_BYTES - self.0.len() {
            return Err(io::Error::other("gRPC payload too large"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::codegen::Bytes;

    fn raw_reply(data: Bytes, trailers: Option<http::HeaderMap>) -> HttpResponse<BoxBody> {
        let body = match trailers {
            Some(trailers) => {
                boxed(Full::new(data).with_trailers(future::ready(Some(Ok(trailers)))))
            }
            None => boxed(Full::new(data)),
        };
        HttpResponse::builder()
            .header("content-type", "application/grpc")
            .body(body)
            .unwrap()
    }

    #[tokio::test]
    async fn reply_requires_one_bounded_frame_and_explicit_ok_trailers() {
        let mut ok = http::HeaderMap::new();
        ok.insert("grpc-status", "0".parse().unwrap());
        let one = Bytes::from_static(&[0, 0, 0, 0, 1, 0xff]);
        assert!(
            checked_reply(raw_reply(one.clone(), Some(ok.clone())))
                .await
                .is_ok()
        );
        assert!(checked_reply(raw_reply(one.clone(), None)).await.is_err());
        assert!(
            checked_reply(raw_reply(
                [one.as_ref(), one.as_ref()].concat().into(),
                Some(ok.clone())
            ))
            .await
            .is_err()
        );
        assert!(
            checked_reply(raw_reply(
                vec![0; MAX_REPLY_BYTES + FRAME_PREFIX_BYTES + 1].into(),
                Some(ok)
            ))
            .await
            .is_err()
        );
    }
}
