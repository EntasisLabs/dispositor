//! Compiled fixture receiver and forwarding policy lowering. No I/O and no interpretation of the CLR path.
use super::{Authentication, Docket, DocketType, Forwarding, Ingress, Plan, Receiver, SpecError};
use crate::docket::http_receiver::{ApiKey, HttpReceiverPolicy, Processing, Rate};
use crate::docket::{self, IntegrationPlan, TransformRef};
use serde::Deserialize;
use std::collections::BTreeMap;
use url::{Host, Url};

/// Operator-supplied binding, independent of the imported CLR declaration.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiverBinding {
    pub version: u32,
    pub tenant: String,
    pub entrypoint: String,
    /// SHA-256 of the M1 bundle manifest (which pins the script and WASM bytes).
    pub bundle_digest: String,
}

fn invalid(path: &str, reason: &str) -> SpecError {
    SpecError(format!("{path}: {reason}"))
}

macro_rules! absent {
    ($($value:ident => $path:literal),* $(,)?) => {$({
        if $value.is_some() {
            return Err(invalid($path, "not supported by the compiled HTTP receiver"));
        }
    })*};
}

/// Lower one compiled receiver to the existing M1 plan. Passing this pure step
/// does not establish that the bundle is present or approved for execution.
pub fn lower_receiver(
    plan: &Plan,
    binding: Option<&ReceiverBinding>,
) -> Result<IntegrationPlan, SpecError> {
    // Exhaustive patterns make additions to the declaration model opt-in here.
    let Docket {
        name,
        version: _,
        kind,
        plugin_location: _,
        receiver: _,
        scheduler,
        forwarding: _,
        telemetry,
        configuration,
        date_variables,
        base_configuration,
        tenants,
        endpoints,
        overrides,
        multi_tenant,
        error_handling,
        pagination,
    } = plan.docket();
    if *kind != DocketType::Receiver {
        return Err(invalid("type", "P01 supports only receiver dockets"));
    }
    absent!(scheduler => "scheduler", telemetry => "telemetry", configuration => "configuration",
        date_variables => "date_variables", base_configuration => "base_configuration",
        tenants => "tenants", endpoints => "endpoints", overrides => "overrides",
        multi_tenant => "multi_tenant", error_handling => "error_handling", pagination => "pagination");
    if !docket::valid_id(name) {
        return Err(invalid("name", "invalid M1 integration identifier"));
    }
    let [job] = plan.jobs() else {
        return Err(invalid("type", "expected one compiled receiver job"));
    };
    let Ingress::Receiver { declaration } = &job.ingress else {
        return Err(invalid("receiver", "expected a compiled receiver"));
    };
    let Receiver {
        kind,
        endpoint,
        queue_or_topic,
        port,
        authentication,
        rate_limiting,
        processing,
        connection_env,
        queue,
        consumer,
        native,
    } = declaration.as_ref();
    if kind != "http" && !native.as_ref().is_some_and(|r| r.kind() == kind) {
        return Err(invalid(
            "receiver.type",
            "expected http or matching explicit native profile",
        ));
    }
    if let Some(profile) = native {
        if profile.kind() != kind || !profile.valid() {
            return Err(invalid(
                "receiver.native",
                "invalid profile; only literal loopback is supported",
            ));
        }
        absent!(endpoint => "receiver.endpoint", authentication => "receiver.authentication",
            rate_limiting => "receiver.rate_limiting", processing => "receiver.processing");
    }
    absent!(queue_or_topic => "receiver.queue_or_topic", port => "receiver.port",
        connection_env => "receiver.connection_env",
        queue => "receiver.queue", consumer => "receiver.consumer");

    let LoweredForwarding {
        destinations,
        policies,
        native_destinations,
    } = lower_forwarding(&job.forwarding)?;
    let (binding, transform) = lower_binding(binding)?;
    let route = format!("/webhooks/{}/{name}", binding.tenant);
    if native.is_none() && endpoint.as_deref() != Some(route.as_str()) {
        return Err(invalid(
            "receiver.endpoint",
            "must equal /webhooks/{binding.tenant}/{name}",
        ));
    }

    let lowered = docket::compile_transports(
        docket::Docket {
            version: 1,
            tenant: binding.tenant.clone(),
            integration: name.clone(),
            transform,
            poll: None,
            webhook: true,
            destinations,
        },
        docket::native::Transports {
            receiver: native.clone(),
            destinations: native_destinations,
        },
    )
    .map_err(|_| invalid("receiver", "invalid lowered M1 plan"))?
    .with_http_forwarding(policies)
    .map_err(SpecError)?;
    if authentication.is_none() && rate_limiting.is_none() && processing.is_none() {
        return Ok(lowered);
    }
    let mut policy = HttpReceiverPolicy::default();
    if let Some(auth) = authentication {
        let Authentication {
            kind,
            header,
            secret_env,
            token_url,
            client_id_env,
            client_secret_env,
            token,
            scope,
        } = auth;
        if !matches!(kind.as_str(), "none" | "api_key") {
            return Err(invalid(
                "receiver.authentication.type",
                "only none and api_key are supported",
            ));
        }
        absent!(token_url => "receiver.authentication.token_url",
            client_id_env => "receiver.authentication.client_id_env",
            client_secret_env => "receiver.authentication.client_secret_env",
            token => "receiver.authentication.token", scope => "receiver.authentication.scope");
        if kind == "api_key" {
            policy.api_key = Some(ApiKey {
                header: header
                    .as_deref()
                    .unwrap_or("X-API-Key")
                    .to_ascii_lowercase(),
                reference: secret_env.clone().ok_or_else(|| {
                    invalid(
                        "receiver.authentication.secret_env",
                        "local reference required",
                    )
                })?,
            });
        } else {
            absent!(header => "receiver.authentication.header", secret_env => "receiver.authentication.secret_env");
        }
    }
    if let Some(rate) = rate_limiting {
        if rate.enabled {
            policy.rate = Some(Rate {
                requests_per_minute: rate.requests_per_minute,
                burst_size: rate.burst_size,
            });
        } else if rate.requests_per_minute != 0 || rate.burst_size != 0 {
            return Err(invalid(
                "receiver.rate_limiting.enabled",
                "must be true when limits are supplied",
            ));
        }
    }
    if let Some(p) = processing {
        if p.mode != "async" {
            return Err(invalid(
                "receiver.processing.mode",
                "only durable async admission is supported",
            ));
        }
        let super::Processing {
            mode: _,
            timeout_seconds,
            max_concurrent,
            retry_on_failure,
            max_retries,
            dead_letter_exchange,
        } = p;
        absent!(retry_on_failure => "receiver.processing.retry_on_failure", max_retries => "receiver.processing.max_retries", dead_letter_exchange => "receiver.processing.dead_letter_exchange");
        policy.processing = Processing {
            timeout_seconds: *timeout_seconds,
            max_concurrent: *max_concurrent,
        };
    }
    lowered.with_http_receiver(policy).map_err(SpecError)
}

pub(super) struct LoweredForwarding {
    pub destinations: Vec<docket::HttpDestination>,
    pub native_destinations: BTreeMap<String, docket::native::Delivery>,
    pub policies: BTreeMap<String, crate::docket::http_forwarding::HttpForwarding>,
}

pub(super) fn lower_forwarding(forwarding: &Forwarding) -> Result<LoweredForwarding, SpecError> {
    let Forwarding { destinations } = forwarding;
    if !(1..=16).contains(&destinations.len()) {
        return Err(invalid(
            "forwarding.destinations",
            "expected 1..=16 destinations",
        ));
    }
    let mut lowered_destinations = Vec::with_capacity(destinations.len());
    let mut forwarding = BTreeMap::new();
    let mut native_destinations = BTreeMap::new();
    for (index, destination) in destinations.iter().enumerate() {
        if !matches!(destination.kind.as_str(), "http" | "https") {
            native_destinations.insert(
                destination.name.clone(),
                super::forwarding::lower_native(index, destination)?,
            );
            continue;
        }
        let (destination, policy) = super::forwarding::lower(index, destination)?;
        if policy != Default::default() {
            forwarding.insert(destination.id.clone(), policy);
        }
        lowered_destinations.push(destination);
    }

    Ok(LoweredForwarding {
        destinations: lowered_destinations,
        policies: forwarding,
        native_destinations,
    })
}

pub(super) fn lower_binding(
    binding: Option<&ReceiverBinding>,
) -> Result<(&ReceiverBinding, TransformRef), SpecError> {
    let binding =
        binding.ok_or_else(|| invalid("binding", "explicit Grapheme binding required"))?;
    if binding.version != 1 {
        return Err(invalid("binding.version", "unsupported binding version"));
    }
    if !docket::valid_id(&binding.tenant) {
        return Err(invalid("binding.tenant", "invalid M1 tenant identifier"));
    }
    if !docket::valid_id(&binding.entrypoint) {
        return Err(invalid(
            "binding.entrypoint",
            "invalid M1 entrypoint identifier",
        ));
    }
    if !binding
        .bundle_digest
        .strip_prefix("sha256:")
        .is_some_and(|hex| {
            hex.len() == 64
                && hex
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
    {
        return Err(invalid(
            "binding.bundle_digest",
            "expected lowercase sha256 digest",
        ));
    }
    Ok((
        binding,
        TransformRef {
            entrypoint: binding.entrypoint.clone(),
            artifact_digest: binding.bundle_digest.clone(),
        },
    ))
}

/// Check the supported runtime shape when resuming a retained M1 plan.
/// The dedicated host must keep its own database; this is not provenance.
pub fn validate_receiver_plan(plan: &IntegrationPlan) -> Result<(), SpecError> {
    if plan.has_destination_transforms() {
        return Err(invalid(
            "transform",
            "destination transforms require a native v1 HTTP docket",
        ));
    }
    let d = plan.docket();
    if !d.webhook || d.poll.is_some() {
        return Err(invalid(
            "receiver",
            "expected an M1 webhook without polling",
        ));
    }
    validate_forwarding(plan)?;
    if [d.tenant.as_str(), d.integration.as_str()]
        .iter()
        .any(|segment| matches!(*segment, "." | ".."))
    {
        return Err(invalid(
            "receiver.endpoint",
            "dot path segments are not routable",
        ));
    }
    Ok(())
}

pub(super) fn validate_forwarding(plan: &IntegrationPlan) -> Result<(), SpecError> {
    let d = plan.docket();
    if !(1..=16).contains(&plan.destination_count()) {
        return Err(invalid(
            "forwarding.destinations",
            "expected 1..=16 destinations",
        ));
    }
    for (i, destination) in d.destinations.iter().enumerate() {
        let path = format!("forwarding.destinations[{i}]");
        let policy = plan.http_forwarding(&destination.id);
        if !local_http_url(&destination.url)
            && !(remote_https_url(&destination.url)
                && policy.is_some_and(|p| p.authentication.is_some()))
        {
            return Err(invalid(
                &format!("{path}.url"),
                "expected literal loopback HTTP or scoped authenticated HTTPS URL",
            ));
        }
        if let Some(policy) = plan.http_forwarding(&destination.id) {
            policy
                .validate()
                .map_err(|(field, reason)| invalid(&format!("{path}.{field}"), reason))?;
        }
    }
    Ok(())
}

/// Exact canonical endpoint; no URL credentials, query, path normalization, or templates.
pub(super) fn remote_https_url(raw: &str) -> bool {
    raw.starts_with("https://")
        && raw.len() <= 2048
        && raw.is_ascii()
        && !raw
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b.is_ascii_control() || b"{}\\$@".contains(&b))
        && Url::parse(raw).is_ok_and(|url| {
            url.as_str() == raw
                && url.host().is_some()
                && url.port_or_known_default().is_some_and(|p| p != 0)
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
        })
}

pub(super) fn local_http_url(raw: &str) -> bool {
    raw.starts_with("http://")
        && !raw
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || "{}\\".contains(c))
        && Url::parse(raw).is_ok_and(|url| {
            // Reject WHATWG-normalized host aliases (e.g. 127.1) and empty userinfo.
            let authority = raw[7..].split('/').next().unwrap_or_default();
            let literal = match url.host() {
                Some(Host::Ipv4(ip)) if ip.is_loopback() => ip.to_string(),
                Some(Host::Ipv6(ip)) if ip.is_loopback() => format!("[{ip}]"),
                _ => return false,
            };
            authority.strip_prefix(&literal).is_some_and(|suffix| {
                suffix.is_empty()
                    || suffix
                        .strip_prefix(':')
                        .is_some_and(|port| port.parse::<u16>().is_ok_and(|port| port != 0))
            }) && url.query().is_none()
                && url.fragment().is_none()
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    const YAML: &str = include_str!("../../../../examples/keryx/p01-receiver.yaml");

    fn binding() -> ReceiverBinding {
        ReceiverBinding {
            version: 1,
            tenant: "fixture".into(),
            entrypoint: "Normalize".into(),
            bundle_digest: format!("sha256:{}", "a".repeat(64)),
        }
    }

    #[test]
    fn clr_path_is_not_an_execution_input() {
        let declaration = super::super::compile_yaml(YAML).unwrap();
        let changed = super::super::compile_yaml(
            &YAML.replace("/not-installed/LegacyReceiver.dll", "other/never-load.dll"),
        )
        .unwrap();
        let binding = binding();
        let first = lower_receiver(&declaration, Some(&binding)).unwrap();
        let second = lower_receiver(&changed, Some(&binding)).unwrap();
        assert_ne!(declaration.revision(), changed.revision());
        assert_eq!(first.revision(), second.revision());
        assert_eq!(
            first.docket().transform.artifact_digest,
            binding.bundle_digest
        );
        assert!(!first.canonical_json().contains(".dll"));
    }

    #[test]
    fn unsupported_declarations_are_named_before_effects() {
        for (docket, path) in [
            (format!("{YAML}configuration: {{}}\n"), "configuration"),
            (format!("{YAML}telemetry: {{}}\n"), "telemetry"),
            (
                YAML.replace("  endpoint:", "  processing: {mode: sync}\n  endpoint:"),
                "receiver.processing.mode",
            ),
            (
                YAML.replace("/webhooks/fixture/sample", "/receive/sample"),
                "receiver.endpoint",
            ),
            (
                YAML.replacen("  type: http", "  type: rabbitmq", 1),
                "receiver.type",
            ),
            (
                YAML.replace("method: POST", "method: CONNECT"),
                "forwarding.destinations[0].method",
            ),
            (
                YAML.replace("method: POST", "headers: {Authorization: SECRET}"),
                "forwarding.destinations[0].headers",
            ),
            (
                YAML.replace("method: POST", "retry_policy: {backoff: linear}"),
                "forwarding.destinations[0].retry_policy.backoff",
            ),
            (
                YAML.replace("method: POST", "timeout_seconds: 61"),
                "forwarding.destinations[0].timeout_seconds",
            ),
            (
                YAML.replace("method: POST", "topic: unexpected"),
                "forwarding.destinations[0].topic",
            ),
            (
                format!("{YAML}    - {{name: two, type: http, url: 'http://127.1/two'}}\n"),
                "forwarding.destinations[1].url",
            ),
        ] {
            let compiled = super::super::compile_yaml(&docket).unwrap();
            let fail = lower_receiver(&compiled, Some(&binding()))
                .unwrap_err()
                .to_string();
            assert!(fail.starts_with(&format!("{path}:")), "{fail}");
            assert!(!fail.contains("SECRET"));
        }
    }

    #[test]
    fn p04_forwarding_is_revisioned_and_preserves_legacy_encodings() {
        let compile = |yaml: &str| super::super::compile_yaml(yaml).unwrap();
        let lower = |yaml: &str| lower_receiver(&compile(yaml), Some(&binding())).unwrap();
        let old = lower(YAML);
        let explicit_legacy_timeout = lower(&YAML.replace("method: POST", "timeout_seconds: 30"));
        assert_eq!(
            old.canonical_json(),
            explicit_legacy_timeout.canonical_json()
        );
        assert_eq!(
            old.canonical_json(),
            serde_json::to_string(old.docket()).unwrap()
        );
        assert_eq!(
            compile(YAML).revision(),
            compile(&YAML.replace("method: POST", "method: POST\n      timeout_seconds: 30"))
                .revision()
        );
        let p03 = YAML.replace("  endpoint:", "  authentication: {type: none}\n  endpoint:");
        let old_p03 = lower(&p03);
        assert!(old_p03.canonical_json().contains("http_receiver"));
        assert!(!old_p03.canonical_json().contains("http_forwarding"));
        let both = lower(&p03.replace("method: POST", "method: PUT\n      timeout_seconds: 2\n      headers: {Accept: application/json}\n      retry_policy: {}\n      authentication: {type: bearer, credential_ref: approved}"));
        let policy = both.http_forwarding("sink").unwrap();
        assert_eq!(policy.headers["accept"], "application/json");
        assert_eq!(policy.retry.as_ref().unwrap().max_attempts, 3);
        assert_eq!(policy.timeout_seconds, Some(2));
        assert_ne!(old_p03.revision(), both.revision());
        let stored = both.canonical_json();
        let decoded = docket::decode_retained(&stored).unwrap();
        assert_eq!(stored, decoded.canonical_json());
        assert_eq!(both.revision(), decoded.revision());
        for invalid in [
            stored.replace("127.0.0.1", "localhost"),
            stored.replace(
                "\"http_forwarding\":{\"sink\"",
                "\"http_forwarding\":{\"missing\"",
            ),
            stored.replace("\"accept\"", "\"authorization\""),
        ] {
            assert!(docket::decode_retained(&invalid).is_err());
        }
    }

    #[test]
    fn p04_rejects_unsupported_active_fields_without_echoing_values() {
        for (fields, path) in [
            ("authentication: {type: oauth2}", "authentication.type"),
            (
                "authentication: {type: bearer, token: NEVER-ECHO}",
                "authentication.token",
            ),
            (
                "authentication: {type: bearer, token_url: NEVER-ECHO}",
                "authentication.token_url",
            ),
            (
                "authentication: {type: api_key, header: Host, credential_ref: approved}",
                "authentication.header",
            ),
            (
                "authentication: {type: bearer}",
                "authentication.credential_ref",
            ),
            ("headers: {Accept: '$NEVER-ECHO'}", "headers"),
            ("headers: {Content-Length: NEVER-ECHO}", "headers"),
            (
                "retry_policy: {backoff_strategy: linear}",
                "retry_policy.backoff_strategy",
            ),
            (
                "retry_policy: {max_attempts: 9}",
                "retry_policy.max_attempts",
            ),
            (
                "retry_policy: {initial_delay_seconds: 5, max_delay_seconds: 2}",
                "retry_policy.max_delay_seconds",
            ),
        ] {
            let yaml = YAML.replace("method: POST", fields);
            let error = super::super::compile_yaml(&yaml)
                .and_then(|plan| lower_receiver(&plan, Some(&binding())))
                .unwrap_err()
                .to_string();
            assert!(
                error.contains(&format!("forwarding.destinations[0].{path}")),
                "{error}"
            );
            assert!(!error.contains("NEVER-ECHO"));
        }
    }

    #[test]
    fn p03_policy_is_revisioned_redacted_and_fails_closed() {
        let lower = |fields: &str| {
            let text = YAML.replace("  endpoint:", &format!("{fields}  endpoint:"));
            lower_receiver(
                &super::super::compile_yaml(&text).unwrap(),
                Some(&binding()),
            )
        };
        let legacy = lower("").unwrap();
        assert!(legacy.http_receiver().is_none());
        let public =
            lower("  authentication: {type: none}\n  rate_limiting: {enabled: false}\n").unwrap();
        assert!(public.http_receiver().unwrap().api_key.is_none());
        let secured = lower("  authentication: {type: api_key, header: X-Hook-Key, secret_env: HOOK_KEY}\n  processing: {mode: async, timeout_seconds: 2, max_concurrent: 8}\n").unwrap();
        assert_ne!(legacy.revision(), secured.revision());
        assert_eq!(
            secured
                .http_receiver()
                .unwrap()
                .api_key
                .as_ref()
                .unwrap()
                .header,
            "x-hook-key"
        );
        for plan in [legacy, secured] {
            let retained = docket::decode_retained(&plan.canonical_json()).unwrap();
            assert_eq!(retained.revision(), plan.revision());
            assert_eq!(retained.canonical_json(), plan.canonical_json());
        }
        for (fields, path) in [
            (
                "authentication: {type: basic}",
                "receiver.authentication.type",
            ),
            (
                "authentication: {type: oauth2}",
                "receiver.authentication.type",
            ),
            (
                "authentication: {type: api_key, token: NEVER-ECHO}",
                "receiver.authentication.token",
            ),
            (
                "authentication: {type: api_key, header: Host, secret_env: HOOK_KEY}",
                "receiver.authentication.header",
            ),
            (
                "authentication: {type: api_key, secret_env: 'inline-NEVER-ECHO!'}",
                "receiver.authentication.secret_env",
            ),
            (
                "authentication: {type: none, secret_env: HOOK_KEY}",
                "receiver.authentication.secret_env",
            ),
            (
                "rate_limiting: {enabled: true, burst_size: 1}",
                "receiver.rate_limiting.requests_per_minute",
            ),
            (
                "rate_limiting: {enabled: true, requests_per_minute: 1, burst_size: 1001}",
                "receiver.rate_limiting.burst_size",
            ),
            (
                "rate_limiting: {enabled: false, burst_size: 1}",
                "receiver.rate_limiting.enabled",
            ),
            (
                "processing: {timeout_seconds: 301}",
                "receiver.processing.timeout_seconds",
            ),
            (
                "processing: {max_concurrent: 65}",
                "receiver.processing.max_concurrent",
            ),
            (
                "processing: {retry_on_failure: true}",
                "receiver.processing.retry_on_failure",
            ),
        ] {
            let failure = lower(&format!("  {fields}\n")).unwrap_err().to_string();
            assert!(failure.starts_with(&format!("{path}:")), "{failure}");
            assert!(!failure.contains("NEVER-ECHO"));
        }
    }

    #[test]
    fn only_literal_loopback_urls_and_exact_binding_fields_are_accepted() {
        let declaration = super::super::compile_yaml(YAML).unwrap();
        for (binding, path) in [
            (None, "binding"),
            (
                Some(ReceiverBinding {
                    version: 2,
                    ..binding()
                }),
                "binding.version",
            ),
            (
                Some(ReceiverBinding {
                    tenant: "bad/tenant".into(),
                    ..binding()
                }),
                "binding.tenant",
            ),
            (
                Some(ReceiverBinding {
                    entrypoint: "".into(),
                    ..binding()
                }),
                "binding.entrypoint",
            ),
            (
                Some(ReceiverBinding {
                    bundle_digest: "latest".into(),
                    ..binding()
                }),
                "binding.bundle_digest",
            ),
        ] {
            let fail = lower_receiver(&declaration, binding.as_ref())
                .unwrap_err()
                .to_string();
            assert!(fail.starts_with(&format!("{path}:")), "{fail}");
        }
        for url in [
            "http://localhost/a",
            "http://127.1/a",
            "http://169.254.1.1/a",
            "https://127.0.0.1/a",
            "http://user@127.0.0.1/a",
            "http://@127.0.0.1/a",
            "http://127.0.0.1:0/a",
            "http://127.0.0.1/{id}",
            "http://127.0.0.1/${ENV}",
            "http://127.0.0.1/a?token=SECRET",
            "http://127.0.0.1/a#fragment",
        ] {
            assert!(!local_http_url(url), "{url}");
        }
        assert!(local_http_url("http://127.0.0.1:8080/a"));
        assert!(local_http_url("http://[::1]:8080/a"));
    }
}
