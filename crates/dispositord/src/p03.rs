//! Loopback HTTP policy adapter. Only the existing SDK can admit work.
use super::{Sdk, Webhook};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, FromRequest, Path, Request, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use dispositor::{
    IntegrationPlan, ReceiverAdmissionError,
    contracts::docket::http_receiver::{HttpReceiverPolicy, Rate},
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::time::{Instant, timeout_at};

const MAX_IN_FLIGHT: u32 = 64;
const MAX_TENANTS: usize = 1024;

fn credential_digest(tenant: &str, reference: &str) -> io::Result<[u8; 32]> {
    // Encode exact trusted binding tenant bytes, not a lossy uppercase/sanitized ID.
    let scope = tenant
        .bytes()
        .map(|b| format!("{b:02X}"))
        .collect::<Vec<_>>()
        .concat();
    let secret = std::env::var(format!("DISPOSITOR_INGRESS_{scope}_{reference}"))
        .ok()
        .filter(|s| {
            (16..=256).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_graphic() && b != b',')
        })
        .ok_or_else(|| {
            io::Error::other(
                "receiver.authentication.secret_env: missing or invalid tenant-local credential",
            )
        })?;
    Ok(Sha256::digest(secret.as_bytes()).into())
}

pub(super) fn verify_credentials(plan: &IntegrationPlan) -> io::Result<()> {
    if let Some(key) = plan.http_receiver().and_then(|p| p.api_key.as_ref()) {
        credential_digest(&plan.docket().tenant, &key.reference)?;
    }
    Ok(())
}

#[derive(Default)]
struct Gates {
    tenants: HashMap<String, Tenant>,
    in_flight: u32,
}

#[derive(Default)]
struct Tenant {
    in_flight: u32,
    rate: Option<Bucket>,
}

struct Bucket {
    // Integer units: one request = 60 billion units. A nanosecond
    // adds requests_per_minute units, so no fractional token drift.
    units: u64,
    at: Instant,
    spec: Rate,
}
const TOKEN: u64 = 60_000_000_000;

impl Bucket {
    fn available(&self, now: Instant) -> u64 {
        let nanos = now.saturating_duration_since(self.at).as_nanos();
        (u128::from(self.units) + nanos * u128::from(self.spec.requests_per_minute))
            .min(u128::from(self.spec.burst_size) * u128::from(TOKEN)) as u64
    }
}

struct Slot {
    gates: Arc<Mutex<Gates>>,
    tenant: String,
}

impl Drop for Slot {
    fn drop(&mut self) {
        if let Ok(mut gates) = self.gates.lock() {
            gates.in_flight -= 1;
            if let Some(tenant) = gates.tenants.get_mut(&self.tenant) {
                tenant.in_flight -= 1;
            }
        }
    }
}

impl Slot {
    fn try_take(
        gates: &Arc<Mutex<Gates>>,
        tenant: &str,
        policy: &HttpReceiverPolicy,
    ) -> Result<Self, Option<u64>> {
        let mut state = gates.lock().map_err(|_| None)?;
        if state.in_flight >= MAX_IN_FLIGHT {
            return Err(None);
        }
        let now = Instant::now();
        if state.tenants.len() >= MAX_TENANTS && !state.tenants.contains_key(tenant) {
            state.tenants.retain(|_, t| {
                t.in_flight > 0
                    || t.rate
                        .as_ref()
                        .is_some_and(|b| b.available(now) < TOKEN * u64::from(b.spec.burst_size))
            });
            if state.tenants.len() >= MAX_TENANTS {
                return Err(None);
            }
        }
        let entry = state.tenants.entry(tenant.to_owned()).or_default();
        if let Some(spec) = policy.rate {
            let bucket = entry.rate.get_or_insert(Bucket {
                units: TOKEN * u64::from(spec.burst_size),
                at: now,
                spec,
            });
            // An authorized reload may change limits, but never grants a free burst.
            bucket.units = bucket
                .available(now)
                .min(TOKEN * u64::from(spec.burst_size));
            bucket.at = now;
            bucket.spec = spec;
            if bucket.units < TOKEN {
                return Err(Some(
                    (TOKEN - bucket.units)
                        .div_ceil(1_000_000_000 * u64::from(spec.requests_per_minute)),
                ));
            }
        }
        if entry.in_flight >= policy.processing.max_concurrent {
            return Err(None);
        }
        if policy.rate.is_some()
            && let Some(bucket) = &mut entry.rate
        {
            bucket.units -= TOKEN;
        }
        entry.in_flight += 1;
        state.in_flight += 1;
        Ok(Self {
            gates: gates.clone(),
            tenant: tenant.into(),
        })
    }
}

#[derive(Clone)]
struct Intake {
    sdk: Sdk,
    gates: Arc<Mutex<Gates>>,
    signed: bool,
}

fn reject(status: StatusCode, message: &'static str) -> Response {
    (status, Json(json!({"error":message}))).into_response()
}

fn retry(status: StatusCode, message: &'static str, seconds: u64) -> Response {
    let mut response = reject(status, message);
    if let Ok(value) = seconds.to_string().parse() {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

fn unique_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a [u8]> {
    let all = headers.get_all(name);
    let mut values = all.iter();
    let value = values.next()?;
    values.next().is_none().then_some(value.as_bytes())
}

async fn receive(
    State(intake): State<Intake>,
    Path((tenant, integration)): Path<(String, String)>,
    request: Request,
) -> Response {
    let start = Instant::now();
    if intake.signed
        && !super::signed::route(
            &tenant,
            &integration,
            request.uri().path_and_query().map_or("", |p| p.as_str()),
        )
    {
        return reject(StatusCode::NOT_FOUND, "receiver not active");
    }
    let Ok(plan) = intake.sdk.active(&tenant, &integration) else {
        return reject(StatusCode::NOT_FOUND, "receiver not active");
    };
    if !plan.docket().webhook || plan.native_receiver().is_some() {
        return reject(StatusCode::NOT_FOUND, "receiver not active");
    }
    let tenant = &plan.docket().tenant;
    let defaults = HttpReceiverPolicy::default();
    let policy = plan.http_receiver().unwrap_or(&defaults);
    if let Some(key) = &policy.api_key {
        let Ok(expected) = credential_digest(tenant, &key.reference) else {
            return reject(
                StatusCode::SERVICE_UNAVAILABLE,
                "receiver credential unavailable",
            );
        };
        if !unique_header(request.headers(), &key.header)
            .filter(|candidate| candidate.len() <= 256)
            .is_some_and(|candidate| bool::from(expected.ct_eq(&Sha256::digest(candidate)[..])))
        {
            let mut response = reject(StatusCode::UNAUTHORIZED, "receiver authentication required");
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                axum::http::HeaderValue::from_static("ApiKey"),
            );
            return response;
        }
    }
    let Some(event_key) = unique_header(request.headers(), "idempotency-key")
        .filter(|v| {
            !v.is_empty() && v.len() <= 256 && v.iter().all(|b| b.is_ascii_graphic() && *b != b',')
        })
        .and_then(|v| std::str::from_utf8(v).ok())
        .map(str::to_owned)
    else {
        return reject(StatusCode::BAD_REQUEST, "valid Idempotency-Key required");
    };
    let _slot = match Slot::try_take(&intake.gates, tenant, policy) {
        Ok(slot) => slot,
        Err(Some(seconds)) => {
            return retry(
                StatusCode::TOO_MANY_REQUESTS,
                "tenant rate limit exceeded",
                seconds,
            );
        }
        Err(None) => {
            return retry(
                StatusCode::SERVICE_UNAVAILABLE,
                "receiver intake capacity exceeded",
                1,
            );
        }
    };
    let deadline = start + Duration::from_secs(u64::from(policy.processing.timeout_seconds));
    let body = if intake.signed {
        let headers = request.headers().clone();
        if headers.contains_key(header::CONTENT_ENCODING)
            || !unique_header(&headers, "content-type")
                .is_some_and(|value| value == b"application/json")
        {
            return reject(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "expected unencoded application/json",
            );
        }
        let bytes = match timeout_at(deadline, Bytes::from_request(request, &())).await {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(error)) => return reject(error.status(), "invalid webhook body"),
            Err(_) => {
                return reject(
                    StatusCode::REQUEST_TIMEOUT,
                    "request expired before admission",
                );
            }
        };
        if super::signed::authenticate(&headers, tenant, &integration, &event_key, &bytes).is_none()
        {
            return reject(StatusCode::UNAUTHORIZED, "receiver authentication required");
        }
        match serde_json::from_slice::<Webhook>(&bytes) {
            Ok(body) => body,
            Err(_) => return reject(StatusCode::BAD_REQUEST, "invalid webhook body"),
        }
    } else {
        match timeout_at(deadline, Json::<Webhook>::from_request(request, &())).await {
            Ok(Ok(Json(body))) => body,
            // Do not echo parser errors or any request-derived data.
            Ok(Err(error)) => return reject(error.status(), "invalid webhook body"),
            Err(_) => {
                return reject(
                    StatusCode::REQUEST_TIMEOUT,
                    "request expired before admission",
                );
            }
        }
    };
    use ReceiverAdmissionError as Rejected;
    let admitted = if intake.signed {
        intake
            .sdk
            .submit_signed_receiver(&plan, &event_key, &body.id, body.payload, deadline)
            .await
    } else {
        intake
            .sdk
            .submit_authorized_receiver(&plan, &event_key, &body.id, body.payload, deadline)
            .await
    };
    match admitted {
        Ok(id) => (StatusCode::ACCEPTED, Json(json!({"job_id": id}))).into_response(),
        Err(Rejected::Inactive) => {
            reject(StatusCode::CONFLICT, "receiver changed before admission")
        }
        Err(Rejected::Invalid) => reject(
            StatusCode::BAD_REQUEST,
            if intake.signed {
                "invalid webhook identifiers, payload or duplicate"
            } else {
                "invalid webhook identifiers or payload size"
            },
        ),
        Err(Rejected::Deadline) => reject(
            StatusCode::REQUEST_TIMEOUT,
            "request expired before admission",
        ),
        Err(Rejected::Capacity) => retry(
            StatusCode::SERVICE_UNAVAILABLE,
            "ledger admission capacity exceeded",
            1,
        ),
        Err(Rejected::Uncertain) => reject(
            StatusCode::SERVICE_UNAVAILABLE,
            "admission outcome unavailable; retry with the same Idempotency-Key",
        ),
    }
}

pub(super) fn ingress_router(sdk: Sdk, signed: bool) -> Router {
    Router::new()
        .route("/webhooks/{tenant}/{integration}", post(receive))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(Intake {
            sdk,
            gates: Arc::default(),
            signed,
        })
}

pub(super) fn router(sdk: Sdk) -> Router {
    ingress_router(sdk.clone(), false).merge(super::management_router(sdk))
}
