//! Revision-pinned HTTP source policy for the compiled (not legacy M1) poller.
use super::http_forwarding::Authentication;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HttpSourcePolicy {
    pub timeout_seconds: u32,
    pub authentication: Option<Authentication>,
}
