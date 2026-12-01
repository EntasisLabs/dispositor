use serde::{Deserialize, Serialize};

/// Native P03 intake policy, never placed in worker payloads. `None` auth
/// means explicitly public or omitted; no secret material goes in a plan.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HttpReceiverPolicy {
    pub api_key: Option<ApiKey>,
    pub rate: Option<Rate>,
    pub processing: Processing,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ApiKey {
    pub header: String,
    pub reference: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Rate {
    pub requests_per_minute: u32,
    pub burst_size: u32,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Processing {
    pub timeout_seconds: u32,
    pub max_concurrent: u32,
}

impl Default for Processing {
    fn default() -> Self {
        Self {
            timeout_seconds: 30,
            max_concurrent: 10,
        }
    }
}

impl HttpReceiverPolicy {
    pub(crate) fn validate(&self) -> Result<(), &'static str> {
        if let Some(key) = &self.api_key {
            if !key.header.starts_with("x-")
                || !(3..=64).contains(&key.header.len())
                || !key
                    .header
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            {
                return Err("receiver.authentication.header: expected a custom X- header");
            }
            if !(1..=64).contains(&key.reference.len())
                || !key.reference.as_bytes()[0].is_ascii_uppercase()
                || !key
                    .reference
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
            {
                return Err(
                    "receiver.authentication.secret_env: expected a local reference identifier",
                );
            }
        }
        if let Some(rate) = self.rate {
            if !(1..=60_000).contains(&rate.requests_per_minute) {
                return Err("receiver.rate_limiting.requests_per_minute: must be in 1..=60000");
            }
            if !(1..=1_000).contains(&rate.burst_size) {
                return Err("receiver.rate_limiting.burst_size: must be in 1..=1000");
            }
        }
        if !(1..=300).contains(&self.processing.timeout_seconds) {
            return Err("receiver.processing.timeout_seconds: must be in 1..=300");
        }
        if !(1..=64).contains(&self.processing.max_concurrent) {
            return Err("receiver.processing.max_concurrent: must be in 1..=64");
        }
        Ok(())
    }
}
