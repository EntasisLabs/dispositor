//! Native, loopback-only Dispositor gRPC admission and single-attempt client.
mod client;
mod receiver;

pub use client::AttemptClient;
pub use dispositor::contracts::DeliveryOutcome;
pub use receiver::Receiver;

#[allow(clippy::result_large_err)] // Generated tonic RPC signatures use Status.
pub mod v1 {
    tonic::include_proto!("dispositor.admission.v1");
}

use std::time::Duration;

pub const MAX_PAYLOAD_BYTES: usize = 256 * 1024;
pub const MAX_ID_BYTES: usize = 256;
// Three field tags, two 2-byte ID lengths, one 3-byte JSON length.
pub const MAX_MESSAGE_BYTES: usize = MAX_PAYLOAD_BYTES + 2 * MAX_ID_BYTES + 10;
pub const MAX_REPLY_BYTES: usize = 512;
pub const MAX_CALL_DURATION: Duration = Duration::from_secs(5);
const SUBMIT_PATH: &str = "/dispositor.admission.v1.Receiver/Submit";
const FRAME_PREFIX_BYTES: usize = 5;
const REJECTION_HEADER: &str = "dispositor-rejection";

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= MAX_ID_BYTES && id.bytes().all(|b| b.is_ascii_graphic())
}

fn frame_size(body: &[u8]) -> Option<usize> {
    let [0, a, b, c, d, ..] = body else {
        return None;
    };
    Some(u32::from_be_bytes([*a, *b, *c, *d]) as usize)
}

fn grpc_content_type(headers: &http::HeaderMap) -> bool {
    matches!(
        headers
            .get(http::header::CONTENT_TYPE)
            .map(|v| v.as_bytes()),
        Some(b"application/grpc" | b"application/grpc+proto")
    )
}
