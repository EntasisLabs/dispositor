//! Non-secret, revision-pinned policy for the compiled receiver's fixture egress.
use super::valid_id;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Method {
    #[default]
    Post,
    Put,
    Patch,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HttpForwarding {
    pub method: Method,
    pub headers: BTreeMap<String, String>,
    pub timeout_seconds: Option<u32>,
    pub retry: Option<Retry>,
    pub authentication: Option<Authentication>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Retry {
    pub max_attempts: u32,
    pub initial_delay_seconds: u32,
    pub max_delay_seconds: u32,
}

#[derive(Clone, Copy, Debug, Deserialize, JsonSchema, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Scheme {
    ApiKey,
    Bearer,
}
impl Scheme {
    pub fn name(self) -> &'static str {
        match self {
            Self::ApiKey => "api_key",
            Self::Bearer => "bearer",
        }
    }
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Authentication {
    pub scheme: Scheme,
    pub credential_ref: String,
}

impl Retry {
    pub(crate) fn validate(&self) -> Result<(), (&'static str, &'static str)> {
        if !(1..=8).contains(&self.max_attempts) {
            return Err(("retry_policy.max_attempts", "expected 1..=8 total attempts"));
        }
        if !(1..=60).contains(&self.initial_delay_seconds) {
            return Err((
                "retry_policy.initial_delay_seconds",
                "expected 1..=60 seconds",
            ));
        }
        if !(self.initial_delay_seconds..=60).contains(&self.max_delay_seconds) {
            return Err((
                "retry_policy.max_delay_seconds",
                "expected initial delay..=60 seconds",
            ));
        }
        Ok(())
    }
}

impl HttpForwarding {
    pub(crate) fn validate(&self) -> Result<(), (&'static str, &'static str)> {
        if self.timeout_seconds.is_some_and(|s| !(1..=25).contains(&s)) {
            return Err((
                "timeout_seconds",
                "expected 1..=25 seconds (below the Stasis lease)",
            ));
        }
        if self.headers.iter().any(|(name, value)| {
            !matches!(
                name.as_str(),
                "accept"
                    | "accept-language"
                    | "x-fixture-label"
                    | "x-source-system"
                    | "x-backfill-job"
            ) || value.is_empty()
                || value.len() > 256
                || value.trim() != value
                || !value
                    .bytes()
                    .all(|b| (b' '..=b'~').contains(&b) && !b"{}$".contains(&b))
        }) {
            return Err((
                "headers",
                "expected allowlisted public static header names and visible ASCII values without templates",
            ));
        }
        if let Some(retry) = &self.retry {
            retry.validate()?;
        }
        if let Some(auth) = &self.authentication
            && !valid_id(&auth.credential_ref)
        {
            return Err((
                "authentication.credential_ref",
                "expected local reference identifier",
            ));
        }
        Ok(())
    }
}
