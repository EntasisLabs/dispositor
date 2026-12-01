//! One compiled scheduled HTTP source. No interpretation of CLR paths or
//! discarded declarations, and no pagination strategies in P05.
use super::{
    Authentication, Docket, DocketType, Ingress, Plan, ReceiverBinding, Scheduler, Server,
    SpecError,
    receiver::{
        LoweredForwarding, local_http_url, lower_binding, lower_forwarding, validate_forwarding,
    },
};
use crate::docket::{
    self, HttpPoll, IntegrationPlan, http_forwarding, http_source::HttpSourcePolicy,
};

const MAX_RECORDS: usize = 100;

fn invalid(path: &str, reason: &str) -> SpecError {
    SpecError(format!("{path}: {reason}"))
}

macro_rules! absent {
    ($($value:ident => $path:literal),* $(,)?) => {$(if $value.is_some() {
        return Err(invalid($path, "not supported by the compiled HTTP poller"));
    })*};
}

fn cron(expression: &str) -> Result<String, SpecError> {
    let fail = || {
        invalid(
            "scheduler.cron_expression",
            "expected five fields: numeric minute/hour/day/month with lists, ranges or steps; weekday * or one digit 0..=7; one day field must be *",
        )
    };
    let fields: Vec<_> = expression.split_ascii_whitespace().collect();
    let [minute, hour, day, month, weekday] = fields.as_slice() else {
        return Err(fail());
    };
    if [minute, hour, day, month].iter().any(|s| {
        !s.bytes()
            .all(|c| c.is_ascii_digit() || b"*,-/".contains(&c))
    }) || (*day != "*" && *weekday != "*")
    {
        return Err(fail());
    }
    let weekday = match *weekday {
        "*" => "*",
        "0" | "7" => "1",
        "1" => "2",
        "2" => "3",
        "3" => "4",
        "4" => "5",
        "5" => "6",
        "6" => "7",
        _ => return Err(fail()),
    };
    let expression = format!("0 {minute} {hour} {day} {month} {weekday} *");
    expression.parse::<::cron::Schedule>().map_err(|_| fail())?;
    Ok(expression)
}

pub fn lower_poller(
    plan: &Plan,
    binding: Option<&ReceiverBinding>,
) -> Result<IntegrationPlan, SpecError> {
    let Docket {
        name,
        version: _,
        kind,
        plugin_location: _,
        receiver,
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
    if *kind != DocketType::Poller {
        return Err(invalid("type", "expected poller"));
    }
    absent!(receiver => "receiver", telemetry => "telemetry", configuration => "configuration",
        date_variables => "date_variables", base_configuration => "base_configuration", tenants => "tenants",
        endpoints => "endpoints", overrides => "overrides", multi_tenant => "multi_tenant",
        error_handling => "error_handling", pagination => "pagination");
    if !docket::valid_id(name) {
        return Err(invalid("name", "invalid integration identifier"));
    }
    let Scheduler {
        cron_expression: _,
        queue: _,
        server: _,
        pagination,
        timezone,
        timeout_seconds,
        enabled,
    } = scheduler
        .as_ref()
        .ok_or_else(|| invalid("scheduler", "required"))?;
    absent!(pagination => "scheduler.pagination", timeout_seconds => "scheduler.timeout_seconds");
    if *enabled == Some(false) {
        return Err(invalid(
            "scheduler.enabled",
            "disabled declarations are not executable; remove the active package to stop scheduling",
        ));
    }
    if timezone.as_deref().is_some_and(|tz| tz != "UTC") {
        return Err(invalid("scheduler.timezone", "only UTC is supported"));
    }
    let [job] = plan.jobs() else {
        return Err(invalid("scheduler", "expected one compiled poll job"));
    };
    let Ingress::Poller {
        cron_expression,
        queue,
        server,
        address_template,
        pagination: _,
        pagination_options: _,
    } = &job.ingress
    else {
        return Err(invalid("scheduler", "expected compiled poll ingress"));
    };
    if queue != "default" {
        return Err(invalid(
            "scheduler.queue",
            "only the default Stasis queue is supported",
        ));
    }
    let schedule = cron(cron_expression)?;
    let Server {
        name: _,
        kind,
        address: _,
        authentication,
        timeout_seconds,
    } = server
        .as_deref()
        .ok_or_else(|| invalid("scheduler.server", "required"))?;
    if kind != "http" {
        return Err(invalid("scheduler.server.type", "expected http"));
    }
    if !local_http_url(address_template) || address_template.contains('$') {
        return Err(invalid(
            "scheduler.server.address",
            "expected literal loopback HTTP URL without templates, credentials, query or fragment",
        ));
    }
    let timeout_seconds = match *timeout_seconds {
        s @ 1..=60 => s,
        _ => {
            return Err(invalid(
                "scheduler.server.timeout_seconds",
                "expected 1..=60 seconds",
            ));
        }
    };
    let authentication = authentication
        .as_ref()
        .map(lower_auth)
        .transpose()?
        .flatten();
    let LoweredForwarding {
        destinations,
        policies,
    } = lower_forwarding(&job.forwarding)?;
    let (binding, transform) = lower_binding(binding)?;
    docket::compile(docket::Docket {
        version: 1,
        tenant: binding.tenant.clone(),
        integration: name.clone(),
        transform,
        poll: Some(HttpPoll {
            url: address_template.clone(),
            schedule,
            max_pages: 1,
            max_records_per_page: MAX_RECORDS,
        }),
        webhook: false,
        destinations,
    })
    .and_then(|p| {
        p.with_http_source(HttpSourcePolicy {
            timeout_seconds,
            authentication,
        })
    })
    .and_then(|p| p.with_http_forwarding(policies))
    .map_err(SpecError)
}

fn lower_auth(auth: &Authentication) -> Result<Option<http_forwarding::Authentication>, SpecError> {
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
    absent!(token_url => "scheduler.server.authentication.token_url", client_id_env => "scheduler.server.authentication.client_id_env",
        client_secret_env => "scheduler.server.authentication.client_secret_env", token => "scheduler.server.authentication.token",
        scope => "scheduler.server.authentication.scope");
    use http_forwarding::Scheme;
    let scheme = match kind.as_str() {
        "none" => {
            absent!(header => "scheduler.server.authentication.header", secret_env => "scheduler.server.authentication.secret_env");
            return Ok(None);
        }
        "api_key" => Scheme::ApiKey,
        "bearer" => Scheme::Bearer,
        _ => {
            return Err(invalid(
                "scheduler.server.authentication.type",
                "expected none, api_key or bearer",
            ));
        }
    };
    if header
        .as_ref()
        .is_some_and(|h| scheme != Scheme::ApiKey || !h.eq_ignore_ascii_case("x-api-key"))
    {
        return Err(invalid(
            "scheduler.server.authentication.header",
            "only the fixed X-API-Key header can be declared",
        ));
    }
    let credential_ref = secret_env
        .as_ref()
        .filter(|r| docket::valid_id(r))
        .cloned()
        .ok_or_else(|| {
            invalid(
                "scheduler.server.authentication.secret_env",
                "expected opaque local reference identifier",
            )
        })?;
    Ok(Some(http_forwarding::Authentication {
        scheme,
        credential_ref,
    }))
}

/// Recheck the executable shape even when decoded from the ledger.
pub fn validate_poller_plan(plan: &IntegrationPlan) -> Result<(), SpecError> {
    let d = plan.docket();
    let (Some(poll), Some(source)) = (&d.poll, plan.http_source()) else {
        return Err(invalid("scheduler", "compiled HTTP source required"));
    };
    if d.webhook
        || plan.http_receiver().is_some()
        || poll.max_pages != 1
        || poll.max_records_per_page != MAX_RECORDS
    {
        return Err(invalid(
            "scheduler",
            "expected a single page poller without receiver",
        ));
    }
    if !local_http_url(&poll.url) || poll.url.contains('$') {
        return Err(invalid(
            "scheduler.server.address",
            "expected literal loopback HTTP URL",
        ));
    }
    if !(1..=60).contains(&source.timeout_seconds) {
        return Err(invalid(
            "scheduler.server.timeout_seconds",
            "expected 1..=60 seconds",
        ));
    }
    if source
        .authentication
        .as_ref()
        .is_some_and(|a| !docket::valid_id(&a.credential_ref))
    {
        return Err(invalid(
            "scheduler.server.authentication.secret_env",
            "expected opaque local reference identifier",
        ));
    }
    let fields: Vec<_> = poll.schedule.split_ascii_whitespace().collect();
    let ["0", minute, hour, day, month, weekday, "*"] = fields.as_slice() else {
        return Err(invalid(
            "scheduler.cron_expression",
            "invalid retained schedule",
        ));
    };
    let day_of_week = match *weekday {
        "*" => "*",
        "1" => "0",
        "2" => "1",
        "3" => "2",
        "4" => "3",
        "5" => "4",
        "6" => "5",
        "7" => "6",
        _ => {
            return Err(invalid(
                "scheduler.cron_expression",
                "invalid retained weekday",
            ));
        }
    };
    if cron(&format!("{minute} {hour} {day} {month} {day_of_week}"))? != poll.schedule {
        return Err(invalid(
            "scheduler.cron_expression",
            "invalid retained schedule",
        ));
    }
    validate_forwarding(plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    const YAML: &str = include_str!("../../../../examples/keryx/p05-poller.yaml");

    fn lower(yaml: &str) -> Result<IntegrationPlan, SpecError> {
        let declaration = super::super::compile_yaml(yaml)?;
        lower_poller(
            &declaration,
            Some(&ReceiverBinding {
                version: 1,
                tenant: "fixture".into(),
                entrypoint: "Normalize".into(),
                bundle_digest: format!("sha256:{}", "a".repeat(64)),
            }),
        )
    }

    #[test]
    fn compiled_poller_retains_scoped_policy_and_canonical_utc_cron() {
        let a = lower(&YAML.replace("* * * * *", "15 9 * * 0")).unwrap();
        let b = lower(&YAML.replace("* * * * *", "15 9 * * 7")).unwrap();
        assert_eq!(a.revision(), b.revision());
        assert_eq!(a.docket().poll.as_ref().unwrap().schedule, "0 15 9 * * 1 *");
        let a = lower(&YAML.replace(
            "    timeout_seconds: 10",
            "    authentication: {type: bearer, secret_env: approved}",
        ))
        .unwrap();
        assert_eq!(a.http_source().unwrap().timeout_seconds, 30);
        assert_eq!(
            a.http_source()
                .unwrap()
                .authentication
                .as_ref()
                .unwrap()
                .credential_ref,
            "approved"
        );
        let bytes = a.canonical_json();
        assert!(!bytes.contains(".dll"));
        assert_eq!(
            docket::decode_retained(&bytes).unwrap().revision(),
            a.revision()
        );
        assert!(
            docket::decode_retained(&bytes.replace("timeout_seconds\":30", "timeout_seconds\":61"))
                .is_err()
        );
    }

    #[test]
    fn compiled_poller_rejects_unsupported_active_settings() {
        for (before, after, path) in [
            ("* * * * *", "0 * * * * *", "scheduler.cron_expression"),
            ("* * * * *", "0 9 2 * 3", "scheduler.cron_expression"),
            ("* * * * *", "0 9 * * MON-FRI", "scheduler.cron_expression"),
            (
                "timezone: UTC",
                "timezone: America/New_York",
                "scheduler.timezone",
            ),
            (
                "timezone: UTC",
                "timezone: UTC\n  queue: external",
                "scheduler.queue",
            ),
            (
                "timezone: UTC",
                "timezone: UTC\n  pagination: {strategy: cursor}",
                "scheduler.pagination",
            ),
            (
                "127.0.0.1:8090",
                "example.invalid",
                "scheduler.server.address",
            ),
            ("/poll", "/poll?limit=1", "scheduler.server.address"),
            (
                "timeout_seconds: 10",
                "timeout_seconds: 61",
                "scheduler.server.timeout_seconds",
            ),
            (
                "timeout_seconds: 10",
                "authentication: {type: bearer, token: do-not-log}",
                "scheduler.server.authentication.token",
            ),
        ] {
            let err = lower(&YAML.replace(before, after)).unwrap_err().to_string();
            assert!(err.contains(path), "expected {path}, got {err}");
            assert!(!err.contains("do-not-log"));
        }
    }
}
