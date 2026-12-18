//! Opt-in local management. No credentials from ingress or outbound grants.
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use dispositor::{
    Sdk,
    ops::{ControlError, DuplicateRisk, InspectionQuery, LiveResume, ResumeTicket},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, path::PathBuf, sync::Arc};
use subtle::ConstantTimeEq;

#[derive(Clone)]
struct Management {
    sdk: Sdk,
    grants: Arc<Vec<Grant>>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Grant {
    actor: String,
    tenant: String,
    integration: String,
    token_sha256: String,
    resume: bool,
}

fn label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.:".contains(&b))
}

pub fn enabled() -> bool {
    std::env::var_os("DISPOSITOR_OPERATOR_GRANTS").is_some()
}

pub fn load() -> Result<Option<Vec<Grant>>, Box<dyn std::error::Error>> {
    let Some(path) = std::env::var_os("DISPOSITOR_OPERATOR_GRANTS") else {
        return Ok(None);
    };
    let path = PathBuf::from(path);
    let grants: Vec<Grant> = serde_json::from_slice(
        &super::read_bounded(path, 64 * 1024).map_err(|_| "operator grants unavailable")?,
    )
    .map_err(|_| "invalid operator grants")?;
    let mut hashes = HashSet::new();
    if grants.is_empty()
        || grants.len() > 128
        || grants.iter().any(|g| {
            !label(&g.actor)
                || !label(&g.tenant)
                || !label(&g.integration)
                || g.token_sha256.len() != 64
                || !g
                    .token_sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                || !hashes.insert(g.token_sha256.clone())
        })
    {
        return Err("invalid operator grants".into());
    }
    Ok(Some(grants))
}

pub fn router(sdk: Sdk, grants: Option<Vec<Grant>>) -> Router {
    let Some(grants) = grants else {
        return Router::new();
    };
    Router::new()
        .route(
            "/management/v1/{tenant}/{integration}/runs/{run}",
            get(inspect),
        )
        .route("/management/v1/{tenant}/{integration}/resume", post(resume))
        .layer(DefaultBodyLimit::max(4096))
        .with_state(Management {
            sdk,
            grants: Arc::new(grants),
        })
}

type Response = (StatusCode, Json<Value>);
fn error(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({"version":1,"error":message})))
}
fn authenticate<'a>(
    state: &'a Management,
    headers: &HeaderMap,
    tenant: &str,
    integration: &str,
    resume: bool,
) -> Option<&'a Grant> {
    let mut values = headers.get_all("authorization").iter();
    let bearer = values.next()?.to_str().ok()?.strip_prefix("Bearer ")?;
    if values.next().is_some()
        || bearer.len() != 64
        || !bearer
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let hash = format!("{:x}", Sha256::digest(bearer.as_bytes()));
    state.grants.iter().find(|g| {
        bool::from(g.token_sha256.as_bytes().ct_eq(hash.as_bytes()))
            && g.tenant == tenant
            && g.integration == integration
            && (!resume || g.resume)
    })
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    after: Option<String>,
    limit: Option<usize>,
}
async fn inspect(
    State(state): State<Management>,
    Path((tenant, integration, run)): Path<(String, String, String)>,
    headers: HeaderMap,
    page: Result<Query<Page>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if authenticate(&state, &headers, &tenant, &integration, false).is_none() {
        return error(StatusCode::FORBIDDEN, "operator denied");
    }
    let Ok(Query(page)) = page else {
        return error(StatusCode::BAD_REQUEST, "invalid inspection query");
    };
    let query = InspectionQuery {
        run: Some(&run),
        after: page.after.as_deref(),
        limit: page.limit.unwrap_or(50),
        ..Default::default()
    };
    match state.sdk.inspect_scoped(query, &tenant, &integration).await {
        Ok(view) => (StatusCode::OK, Json(json!(view))),
        Err(_) => error(StatusCode::BAD_REQUEST, "inspection unavailable"),
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Action {
    request_id: String,
    job_id: String,
    revision: String,
    incarnation: u64,
    terminal_cycle: u64,
    reason: String,
    ack_duplicates: bool,
}
async fn resume(
    State(state): State<Management>,
    Path((tenant, integration)): Path<(String, String)>,
    headers: HeaderMap,
    body: Result<Json<Action>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Some(grant) = authenticate(&state, &headers, &tenant, &integration, true) else {
        return error(StatusCode::FORBIDDEN, "operator denied");
    };
    let Ok(Json(body)) = body else {
        return error(StatusCode::BAD_REQUEST, "invalid action");
    };
    let ticket = ResumeTicket {
        job_id: &body.job_id,
        revision: &body.revision,
        incarnation: body.incarnation,
        terminal_cycle: body.terminal_cycle,
    };
    match state
        .sdk
        .live_resume(LiveResume {
            actor: &grant.actor,
            tenant: &tenant,
            integration: &integration,
            request_id: &body.request_id,
            reason: &body.reason,
            ticket,
            duplicate_risk: if body.ack_duplicates {
                DuplicateRisk::Acknowledge
            } else {
                DuplicateRisk::Reject
            },
        })
        .await
    {
        Ok(receipt) => (
            if receipt.result == "resumed" {
                StatusCode::OK
            } else {
                StatusCode::CONFLICT
            },
            Json(json!(receipt)),
        ),
        Err(ControlError::NotFound) => error(StatusCode::NOT_FOUND, "target unavailable"),
        Err(ControlError::InvalidRequest) => error(StatusCode::BAD_REQUEST, "invalid action"),
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "action unavailable; retry same request",
        ),
    }
}
