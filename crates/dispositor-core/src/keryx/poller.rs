//! One compiled scheduled HTTP source. No interpretation of CLR paths or
//! discarded declarations; only bounded, revision-pinned pagination.
use super::{
    Authentication, Docket, DocketType, Forwarding, Ingress, Job, Plan, ReceiverBinding, Scheduler,
    Server, SpecError,
    receiver::{
        LoweredForwarding, local_http_url, lower_binding, lower_forwarding, remote_https_url,
        validate_forwarding,
    },
};
use crate::docket::{
    self, HttpPoll, IntegrationPlan, http_forwarding,
    http_source::{DateWindow, HttpSourcePolicy, OffsetMode, Pagination, offset_path},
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
        scheduler: _,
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
    let scheduler = checked_scheduler(plan.docket())?;
    if plan
        .docket()
        .scheduler
        .as_ref()
        .and_then(|s| s.server.as_ref())
        .is_none()
    {
        return Err(invalid("scheduler.server", "required"));
    }
    let [job] = plan.jobs() else {
        return Err(invalid("scheduler", "expected one compiled poll job"));
    };
    let Ingress::Poller {
        address_template,
        pagination,
        ..
    } = &job.ingress
    else {
        return Err(invalid("scheduler", "expected compiled poll ingress"));
    };
    let lowered = lower_job(
        job,
        pagination.as_deref(),
        address_template.clone(),
        &job.forwarding,
        name.clone(),
        binding,
        scheduler.date_window.as_ref(),
    )?;
    if let Some(enrichment) = &scheduler.enrichment {
        let mut source = lowered.http_source().expect("lowered HTTP source").clone();
        source.enrichment = Some(enrichment.clone());
        lowered.with_http_source(source).map_err(SpecError)
    } else {
        Ok(lowered)
    }
}

pub(super) fn checked_scheduler(d: &Docket) -> Result<&Scheduler, SpecError> {
    let scheduler = d
        .scheduler
        .as_ref()
        .ok_or_else(|| invalid("scheduler", "required"))?;
    let Scheduler {
        cron_expression: _,
        queue: _,
        server: _,
        pagination: _,
        date_window: _,
        enrichment: _,
        timezone,
        timeout_seconds,
        enabled,
    } = scheduler;
    absent!(timeout_seconds => "scheduler.timeout_seconds");
    if *enabled == Some(false) {
        return Err(invalid(
            "scheduler.enabled",
            "disabled declarations are not executable; remove the active package to stop scheduling",
        ));
    }
    if timezone.as_deref().is_some_and(|tz| tz != "UTC") {
        return Err(invalid("scheduler.timezone", "only UTC is supported"));
    }
    Ok(scheduler)
}

pub(super) fn lower_job(
    job: &Job,
    pagination: Option<&super::Pagination>,
    address: String,
    forwarding: &Forwarding,
    integration: String,
    binding: Option<&ReceiverBinding>,
    date_window: Option<&DateWindow>,
) -> Result<IntegrationPlan, SpecError> {
    let Ingress::Poller {
        cron_expression,
        queue,
        server,
        address_template: _,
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
    let default_server = Server {
        name: String::new(),
        kind: "http".into(),
        address: String::new(),
        authentication: None,
        timeout_seconds: 30,
    };
    let Server {
        kind,
        authentication,
        timeout_seconds,
        ..
    } = server.as_deref().unwrap_or(&default_server);
    if !matches!(kind.as_str(), "http" | "https") {
        return Err(invalid("scheduler.server.type", "expected http or https"));
    }
    let (pagination, max_pages) = lower_pagination(pagination)?;
    if !(if kind == "https" {
        remote_source_url(&address, pagination.as_ref())
    } else {
        source_url(&address, pagination.as_ref())
    }) {
        return Err(invalid(
            "scheduler.server.address",
            "expected canonical HTTPS or literal loopback HTTP URL matching type, without templates, credentials, query or fragment",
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
    if kind == "https" && authentication.is_none() {
        return Err(invalid(
            "scheduler.server.authentication",
            "HTTPS requires an approved credential reference",
        ));
    }
    let LoweredForwarding {
        destinations,
        policies,
        native_destinations,
    } = lower_forwarding(forwarding)?;
    let (binding, transform) = lower_binding(binding)?;
    docket::compile_transports(
        docket::Docket {
            version: 1,
            tenant: binding.tenant.clone(),
            integration,
            transform,
            poll: Some(HttpPoll {
                url: address,
                schedule,
                max_pages,
                max_records_per_page: MAX_RECORDS,
            }),
            webhook: false,
            destinations,
        },
        docket::native::Transports {
            receiver: None,
            destinations: native_destinations,
        },
    )
    .and_then(|p| {
        p.with_http_policies(
            Some(HttpSourcePolicy {
                timeout_seconds,
                authentication,
                pagination,
                date_window: date_window.cloned(),
                enrichment: None,
            }),
            policies,
        )
    })
    .map_err(SpecError)
}

pub(super) fn lower_pagination(
    declaration: Option<&super::Pagination>,
) -> Result<(Option<Pagination>, u32), SpecError> {
    let Some(p) = declaration else {
        return Ok((None, 1));
    };
    let path = "scheduler.pagination";
    if !(1..=100).contains(&p.page_size) || !(1..=100).contains(&p.max_pages) {
        return Err(invalid(
            path,
            "page_size and explicit max_pages must be in 1..=100",
        ));
    }
    if p.page_in_path.is_some()
        || p.start_page.is_some()
        || p.page_param.is_some()
        || p.offset_param.is_some()
        || p.limit_param.is_some()
    {
        return Err(invalid(path, "preview-only fields are not executable"));
    }
    if p.strategy.eq_ignore_ascii_case("link-header") {
        if p.options
            .as_ref()
            .is_some_and(|options| !options.is_empty())
        {
            return Err(invalid(path, "link-header uses the standard Link header"));
        }
        return Ok((
            Some(Pagination::LinkHeader { size: p.page_size }),
            p.max_pages,
        ));
    }
    if p.strategy.eq_ignore_ascii_case("cursor") {
        let mut nested = false;
        for (key, value) in p.options.iter().flatten() {
            match (key.as_str(), value.as_str()) {
                ("paging_object_path", "paging") => nested = true,
                ("paging_object_path", "") => nested = false,
                _ => return Err(invalid(path, "unsupported cursor option or value")),
            }
        }
        return Ok((
            Some(Pagination::Cursor {
                size: p.page_size,
                nested,
            }),
            p.max_pages,
        ));
    }
    let opts = p.options.as_ref();
    let mut mode = OffsetMode::Offset;
    let mut path_parameters = false;
    let mut zero_based = None;
    if !p.strategy.eq_ignore_ascii_case("offset-limit") {
        return Err(invalid(path, "unsupported executable strategy"));
    }
    for (key, value) in opts.into_iter().flatten() {
        match (key.as_str(), value.as_str()) {
            ("mode", "offset") => mode = OffsetMode::Offset,
            ("mode", "page") => mode = OffsetMode::PageOne,
            ("use_path_parameters", "true") => path_parameters = true,
            ("use_path_parameters", "false") => path_parameters = false,
            ("zero_based_pages", "true") => zero_based = Some(true),
            ("zero_based_pages", "false") => zero_based = Some(false),
            _ => return Err(invalid(path, "unsupported strategy option or value")),
        }
    }
    if let Some(zero_based) = zero_based {
        if matches!(mode, OffsetMode::Offset) {
            return Err(invalid(path, "zero_based_pages requires page mode"));
        }
        if zero_based {
            mode = OffsetMode::PageZero;
        }
    }
    Ok((
        Some(Pagination::OffsetLimit {
            size: p.page_size,
            mode,
            path: path_parameters,
        }),
        p.max_pages,
    ))
}

fn remote_source_url(raw: &str, pagination: Option<&Pagination>) -> bool {
    remote_https_url(raw)
        && match pagination {
            None => true,
            Some(Pagination::LinkHeader { size } | Pagination::Cursor { size, .. }) => {
                (1..=100).contains(size)
            }
            Some(Pagination::OffsetLimit { size, path, .. }) => !path && (1..=100).contains(size),
        }
}

fn source_url(raw: &str, pagination: Option<&Pagination>) -> bool {
    if raw.contains('$') {
        return false;
    }
    match pagination {
        Some(Pagination::OffsetLimit { size, mode, path }) => {
            raw.len() <= 2048
                && (1..=100).contains(size)
                && if *path {
                    offset_path(raw, *mode, 0, *size).is_some_and(|url| {
                        // No normalized-away segments in a credential-scoped template.
                        local_http_url(&url)
                            && url::Url::parse(&url).is_ok_and(|parsed| {
                                url.strip_prefix("http://")
                                    .and_then(|s| s.find('/').map(|i| &s[i..]))
                                    == Some(parsed.path())
                            })
                    })
                } else {
                    local_http_url(raw)
                }
        }
        Some(Pagination::Cursor { size, .. } | Pagination::LinkHeader { size }) => {
            (1..=100).contains(size) && bounded_source_url(raw)
        }
        None => local_http_url(raw),
    }
}

fn bounded_source_url(raw: &str) -> bool {
    raw.len() <= 2048 && local_http_url(raw)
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
    if plan.has_destination_transforms() {
        return Err(invalid(
            "transform",
            "destination transforms require a native v1 HTTP docket",
        ));
    }
    let d = plan.docket();
    let (Some(poll), Some(source)) = (&d.poll, plan.http_source()) else {
        return Err(invalid("scheduler", "compiled HTTP source required"));
    };
    if d.webhook
        || plan.http_receiver().is_some()
        || (source.pagination.is_none() && poll.max_pages != 1)
        || poll.max_records_per_page != MAX_RECORDS
    {
        return Err(invalid(
            "scheduler",
            "expected a bounded poller without receiver",
        ));
    }
    if !source_url(&poll.url, source.pagination.as_ref())
        && !(remote_source_url(&poll.url, source.pagination.as_ref())
            && source.authentication.is_some()
            && source.enrichment.is_none()
            && source.date_window.is_none()
            && plan.matrix_pair().is_none())
    {
        return Err(invalid(
            "scheduler.server.address",
            "expected loopback HTTP or scoped authenticated HTTPS (no matrix, enrichment, date window or path pagination)",
        ));
    }
    if let Some(window) = &source.date_window {
        window.validate().map_err(|e| SpecError(e.into()))?;
        if matches!(source.pagination, Some(Pagination::LinkHeader { .. })) {
            return Err(invalid(
                "scheduler.pagination.strategy",
                "link-header cannot preserve the bound date window",
            ));
        }
        if poll.url.len() > 2048 {
            return Err(invalid(
                "scheduler.server.address",
                "date-window source URL exceeds 2048 bytes",
            ));
        }
    }
    if let Some(child) = &source.enrichment {
        if source.pagination.is_some()
            || source.date_window.is_some()
            || plan.matrix_pair().is_some()
        {
            return Err(invalid(
                "scheduler.enrichment",
                "requires a single poller without pagination or a date window",
            ));
        }
        if child.url.len() > 2048 || !local_http_url(&child.url) {
            return Err(invalid(
                "scheduler.enrichment.url",
                "expected literal loopback HTTP URL <=2048 bytes without templates, credentials, query or fragment",
            ));
        }
        if !(1..=25).contains(&child.timeout_seconds) {
            return Err(invalid(
                "scheduler.enrichment.timeout_seconds",
                "expected 1..=25 seconds",
            ));
        }
        if child
            .authentication
            .as_ref()
            .is_some_and(|a| !docket::valid_id(&a.credential_ref))
        {
            return Err(invalid(
                "scheduler.enrichment.authentication.credential_ref",
                "expected opaque local reference identifier",
            ));
        }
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
    if let Some(pair) = plan.matrix_pair() {
        pair.validate(plan)?;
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
