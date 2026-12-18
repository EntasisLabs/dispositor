use super::{
    Destination, DestinationAuthentication, RetryPolicy, SpecError,
    receiver::{local_http_url, remote_https_url},
};
use crate::docket::{
    HttpDestination,
    http_forwarding::{Authentication, HttpForwarding, Method, Retry, Scheme},
    valid_id,
};
use std::collections::BTreeMap;

// Reject raw credentials/issuer declarations even for declaration-only
// compilation, before canonical plan serialization can retain them.
pub(super) fn check_credential_fields(d: &Destination, path: &str) -> Result<(), SpecError> {
    if let Some(DestinationAuthentication {
        secret_env,
        token,
        token_url,
        client_id_env,
        client_secret_env,
        scope,
        ..
    }) = &d.authentication
    {
        for (field, value) in [
            ("authentication.secret_env", secret_env),
            ("authentication.token", token),
            ("authentication.token_url", token_url),
            ("authentication.client_id_env", client_id_env),
            ("authentication.client_secret_env", client_secret_env),
            ("authentication.scope", scope),
        ] {
            if value.is_some() {
                return Err(SpecError(format!(
                    "{path}.{field}: use only an approved scoped local credential reference"
                )));
            }
        }
    }
    Ok(())
}

pub(super) fn lower(
    index: usize,
    d: &Destination,
) -> Result<(HttpDestination, HttpForwarding), SpecError> {
    let invalid = |field: &str, reason: &str| {
        SpecError(format!(
            "forwarding.destinations[{index}].{field}: {reason}"
        ))
    };
    let Destination {
        name,
        kind,
        url,
        method,
        headers,
        bootstrap_servers,
        connection_env,
        exchange,
        topic,
        partition_key,
        host,
        port,
        timeout_seconds,
        retry_policy,
        authentication,
        routing_key,
        persistent,
        native,
    } = d;
    macro_rules! unsupported {
        ($($field:ident),*) => {$(if $field.is_some() {
            return Err(invalid(stringify!($field), "not supported by compiled HTTP forwarding"));
        })*};
    }
    if !valid_id(name) {
        return Err(invalid("name", "invalid destination identifier"));
    }
    if !matches!(kind.as_str(), "http" | "https") {
        return Err(invalid("type", "expected http or https"));
    }
    unsupported!(
        bootstrap_servers,
        connection_env,
        exchange,
        topic,
        partition_key,
        host,
        port,
        routing_key,
        persistent,
        native
    );
    let url = url
        .as_deref()
        .filter(|url| if kind == "https" { remote_https_url(url) } else { local_http_url(url) })
        .ok_or_else(|| {
            invalid(
                "url",
                "expected canonical HTTPS or literal loopback HTTP URL matching type, without credentials, query or fragment",
            )
        })?;
    let method = match method.as_deref().unwrap_or("POST") {
        "POST" => Method::Post,
        "PUT" => Method::Put,
        "PATCH" => Method::Patch,
        _ => return Err(invalid("method", "expected POST, PUT or PATCH")),
    };
    let mut public_headers = BTreeMap::new();
    for (name, value) in headers.iter().flatten() {
        if public_headers
            .insert(name.to_ascii_lowercase(), value.clone())
            .is_some()
        {
            return Err(invalid("headers", "duplicate case-insensitive header name"));
        }
    }
    let retry = lower_retry(retry_policy, &invalid)?;
    let authentication = if let Some(DestinationAuthentication {
        kind,
        credential_ref,
        header,
        ..
    }) = authentication
    {
        let scheme = match kind.as_str() {
            "api_key" => Scheme::ApiKey,
            "bearer" => Scheme::Bearer,
            _ => {
                return Err(invalid(
                    "authentication.type",
                    "expected api_key or bearer; omit for unauthenticated delivery",
                ));
            }
        };
        if header
            .as_ref()
            .is_some_and(|h| scheme != Scheme::ApiKey || !h.eq_ignore_ascii_case("x-api-key"))
        {
            return Err(invalid(
                "authentication.header",
                "only the fixed X-API-Key header can be declared",
            ));
        }
        Some(Authentication {
            scheme,
            credential_ref: credential_ref.clone().unwrap_or_default(),
        })
    } else {
        None
    };
    if kind == "https" && authentication.is_none() {
        return Err(invalid(
            "authentication",
            "HTTPS requires an approved credential reference",
        ));
    }
    let policy = HttpForwarding {
        method,
        headers: public_headers,
        timeout_seconds: (*timeout_seconds != 30).then_some(*timeout_seconds),
        retry,
        authentication,
    };
    policy
        .validate()
        .map_err(|(field, reason)| invalid(field, reason))?;
    Ok((
        HttpDestination {
            id: name.clone(),
            url: url.to_owned(),
            transform: None,
        },
        policy,
    ))
}

fn lower_retry(
    retry_policy: &Option<RetryPolicy>,
    invalid: &impl Fn(&str, &str) -> SpecError,
) -> Result<Option<Retry>, SpecError> {
    let retry = if let Some(RetryPolicy {
        max_attempts,
        backoff_strategy,
        initial_delay_seconds,
        max_delay_seconds,
        backoff,
    }) = retry_policy
    {
        if backoff.is_some() {
            return Err(invalid(
                "retry_policy.backoff",
                "example-only field; use backoff_strategy",
            ));
        }
        if backoff_strategy != "exponential" {
            return Err(invalid(
                "retry_policy.backoff_strategy",
                "only Stasis exponential backoff is supported",
            ));
        }
        Some(Retry {
            max_attempts: *max_attempts,
            initial_delay_seconds: *initial_delay_seconds,
            max_delay_seconds: *max_delay_seconds,
        })
    } else {
        None
    };
    if let Some(policy) = &retry {
        policy
            .validate()
            .map_err(|(field, reason)| invalid(field, reason))?;
    }
    Ok(retry)
}

pub(super) fn lower_native(
    index: usize,
    d: &Destination,
) -> Result<crate::docket::native::Delivery, SpecError> {
    let invalid = |field: &str, reason: &str| {
        SpecError(format!(
            "forwarding.destinations[{index}].{field}: {reason}"
        ))
    };
    let Destination {
        name,
        kind,
        url,
        method,
        headers,
        bootstrap_servers,
        connection_env,
        exchange,
        topic,
        partition_key,
        host,
        port,
        timeout_seconds,
        retry_policy,
        authentication,
        routing_key,
        persistent,
        native,
    } = d;
    let target = native
        .as_ref()
        .filter(|t| t.kind() == kind)
        .ok_or_else(|| invalid("type", "expected http or matching explicit native profile"))?;
    if !target.valid() || !valid_id(name) {
        return Err(invalid(
            "native",
            "invalid native target or identifier; only literal loopback is supported",
        ));
    }
    macro_rules! absent {
        ($($field:ident),*) => {$(if $field.is_some() {
            return Err(invalid(stringify!($field), "not supported by native forwarding"));
        })*};
    }
    absent!(
        url,
        method,
        headers,
        bootstrap_servers,
        connection_env,
        exchange,
        topic,
        partition_key,
        host,
        port,
        authentication,
        routing_key,
        persistent
    );
    let timeout_seconds = match *timeout_seconds {
        30 => 5, // Imported declaration default; native attempts have shorter budgets.
        n @ 1..=5 => n,
        _ => {
            return Err(invalid(
                "timeout_seconds",
                "expected 1..=5 seconds for a native attempt",
            ));
        }
    };
    Ok(crate::docket::native::Delivery {
        target: target.clone(),
        timeout_seconds,
        retry: lower_retry(retry_policy, &invalid)?,
    })
}
