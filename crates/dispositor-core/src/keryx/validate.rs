use super::*;
use std::collections::{BTreeMap, BTreeSet};

fn error(path: &str, message: &str) -> SpecError {
    SpecError(format!("{path}: {message}"))
}
fn require(condition: bool, path: &str, message: &str) -> Result<(), SpecError> {
    if condition {
        Ok(())
    } else {
        Err(error(path, message))
    }
}
fn text(s: &str, path: &str) -> Result<(), SpecError> {
    require(!s.trim().is_empty(), path, "must not be blank")
}
fn optional<T>(
    item: &Option<T>,
    path: &str,
    validate: impl FnOnce(&T, &str) -> Result<(), SpecError>,
) -> Result<(), SpecError> {
    if let Some(value) = item {
        validate(value, path)?;
    }
    Ok(())
}
fn variables(vars: &Option<Variables>, path: &str) -> Result<(), SpecError> {
    let mut keys = BTreeSet::new();
    for key in vars.iter().flatten().map(|(key, _)| key) {
        text(key, path)?;
        require(
            keys.insert(fold(key)),
            path,
            "keys must be unique ignoring case",
        )?;
    }
    Ok(())
}
fn dates(vars: &Option<Vec<DateVariable>>, path: &str) -> Result<(), SpecError> {
    let mut keys = BTreeSet::new();
    for (i, v) in vars.iter().flatten().enumerate() {
        let path = format!("{path}[{i}]");
        text(&v.name, &format!("{path}.name"))?;
        require(
            keys.insert(fold(&v.name)),
            &path,
            "duplicate date variable ignoring case",
        )?;
        template::offset(&v.offset_expression)
            .map_err(|e| error(&format!("{path}.offset_expression"), e))?;
        template::date_format(chrono::DateTime::UNIX_EPOCH.fixed_offset(), &v.format)
            .map_err(|e| error(&format!("{path}.format"), e))?;
    }
    Ok(())
}
fn cron(value: &str, path: &str) -> Result<(), SpecError> {
    let mut fields = value.split_whitespace().collect::<Vec<_>>();
    if fields.len() == 5 {
        fields.insert(0, "0");
    }
    let valid = fields.len() == 6 && {
        // Cronos/Hangfire accept 0 and 7 as Sunday. The Rust parser uses
        // 1..=7. For syntax checks only, map weekday zero endpoints to 1
        // (not a step value); retain the unmodified source expression.
        let weekday = fields[5]
            .split(',')
            .map(|entry| {
                let (range, step) = entry
                    .split_once('/')
                    .map_or((entry, None), |(r, s)| (r, Some(s)));
                let normal = range
                    .split('-')
                    .map(|n| if n == "0" { "1" } else { n })
                    .collect::<Vec<_>>()
                    .join("-");
                step.map_or_else(|| normal.clone(), |s| format!("{normal}/{s}"))
            })
            .collect::<Vec<_>>()
            .join(",");
        fields[5] = &weekday;
        fields.join(" ").parse::<::cron::Schedule>().is_ok()
    };
    require(
        valid,
        path,
        "expected valid five-field cron or six-field cron with seconds",
    )
}
pub(super) fn pagination(p: &Pagination, path: &str) -> Result<(), SpecError> {
    text(&p.strategy, &format!("{path}.strategy"))?;
    require(
        p.page_size != 0,
        &format!("{path}.page_size"),
        "must be positive",
    )?;
    variables(&p.options, &format!("{path}.options"))?;
    for (key, value) in p.options.iter().flatten() {
        if p.strategy.eq_ignore_ascii_case("offset-limit")
            && matches!(
                fold(key).as_str(),
                "zero_based_pages" | "use_path_parameters"
            )
        {
            require(
                value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("false"),
                &format!("{path}.options"),
                "offset-limit boolean option requires true or false",
            )?;
        }
    }
    Ok(())
}
fn authentication(auth: &Authentication, path: &str) -> Result<(), SpecError> {
    text(&auth.kind, &format!("{path}.type"))
}
fn port(port: Option<u16>, path: &str) -> Result<(), SpecError> {
    require(port != Some(0), path, "port must be in 1..=65535")
}
fn forwarding(f: &Forwarding, path: &str) -> Result<(), SpecError> {
    require(
        !f.destinations.is_empty(),
        path,
        "at least one destination is required",
    )?;
    let mut names = BTreeSet::new();
    for (i, d) in f.destinations.iter().enumerate() {
        let path = format!("{path}.destinations[{i}]");
        text(&d.name, &format!("{path}.name"))?;
        text(&d.kind, &format!("{path}.type"))?;
        require(
            names.insert(fold(&d.name)),
            &path,
            "duplicate destination name ignoring case",
        )?;
        super::forwarding::check_credential_fields(d, &path)?;
        if d.kind == "https" {
            require(
                d.url
                    .as_deref()
                    .is_some_and(super::receiver::remote_https_url),
                &format!("{path}.url"),
                "expected canonical HTTPS endpoint",
            )?;
            super::forwarding::lower(i, d)?;
        }
        if d.native.is_some() {
            super::forwarding::lower_native(i, d)?;
        }
        port(d.port, &format!("{path}.port"))?;
        require(
            d.timeout_seconds > 0,
            &format!("{path}.timeout_seconds"),
            "must be positive",
        )?;
        if d.kind.eq_ignore_ascii_case("http") || d.kind.eq_ignore_ascii_case("https") {
            text(d.url.as_deref().unwrap_or_default(), &format!("{path}.url"))?;
        }
        variables(&d.headers, &format!("{path}.headers"))?;
        if let Some(r) = &d.retry_policy {
            require(
                r.max_attempts > 0,
                &format!("{path}.retry_policy.max_attempts"),
                "must be positive",
            )?;
            require(
                r.initial_delay_seconds <= r.max_delay_seconds,
                &format!("{path}.retry_policy.max_delay_seconds"),
                "initial delay exceeds maximum",
            )?;
            text(
                &r.backoff_strategy,
                &format!("{path}.retry_policy.backoff_strategy"),
            )?;
        }
    }
    Ok(())
}

pub(super) type Overrides<'a> = BTreeMap<(String, String), &'a TenantEndpointOverride>;
pub(super) fn validate(d: &Docket) -> Result<Overrides<'_>, SpecError> {
    text(&d.name, "name")?;
    require(
        semver::Version::parse(&d.version).is_ok(),
        "version",
        "expected semantic version",
    )?;
    text(&d.plugin_location, "plugin_location")?;
    match d.kind {
        DocketType::Receiver => require(
            d.receiver.is_some(),
            "receiver",
            "required for receiver dockets",
        )?,
        DocketType::Poller => require(
            d.scheduler.is_some(),
            "scheduler",
            "required for poller dockets",
        )?,
    }
    if let Some(r) = &d.receiver {
        text(&r.kind, "receiver.type")?;
        port(r.port, "receiver.port")?;
        if let Some(profile) = &r.native {
            require(
                profile.kind() == r.kind && profile.valid(),
                "receiver.native",
                "expected matching, valid literal-loopback native profile",
            )?;
            require(
                r.endpoint.is_none()
                    && r.port.is_none()
                    && r.authentication.is_none()
                    && r.processing.is_none()
                    && r.rate_limiting.is_none()
                    && r.queue_or_topic.is_none()
                    && r.connection_env.is_none()
                    && r.queue.is_none()
                    && r.consumer.is_none(),
                "receiver.native",
                "legacy receiver fields cannot be combined with a native profile",
            )?;
        }
        optional(&r.authentication, "receiver.authentication", authentication)?;
        if let Some(p) = &r.processing {
            text(&p.mode, "receiver.processing.mode")?;
            require(
                p.timeout_seconds > 0 && p.max_concurrent > 0,
                "receiver.processing",
                "timeout and concurrency must be positive",
            )?;
        }
    }
    let tenants = d.tenants.as_deref().unwrap_or_default();
    let endpoints = d.endpoints.as_deref().unwrap_or_default();
    let matrix = !tenants.is_empty() && !endpoints.is_empty();
    require(
        tenants.is_empty() == endpoints.is_empty(),
        "tenants/endpoints",
        "supply both nonempty lists or neither",
    )?;
    require(
        !matrix || d.kind == DocketType::Poller,
        "tenants/endpoints",
        "matrix expansion requires a poller",
    )?;
    require(
        matrix || d.multi_tenant.is_none(),
        "multi_tenant",
        "requires a tenant/endpoint matrix",
    )?;
    require(
        tenants.len().saturating_mul(endpoints.len()) <= MAX_MATRIX_PAIRS,
        "tenants/endpoints",
        "matrix exceeds 4096 candidate pairs",
    )?;
    if let Some(s) = &d.scheduler {
        cron(&s.cron_expression, "scheduler.cron_expression")?;
        text(&s.queue, "scheduler.queue")?;
        require(
            matrix || s.server.is_some(),
            "scheduler.server",
            "required for a single poller",
        )?;
        if let Some(server) = &s.server {
            text(&server.kind, "scheduler.server.type")?;
            text(&server.name, "scheduler.server.name")?;
            text(&server.address, "scheduler.server.address")?;
            if server.kind == "https" {
                require(
                    super::receiver::remote_https_url(&server.address),
                    "scheduler.server.address",
                    "expected canonical HTTPS endpoint",
                )?;
                require(
                    !matrix,
                    "scheduler.server.type",
                    "HTTPS remote source does not support matrices",
                )?;
                require(
                    server.authentication.as_ref().is_some_and(|a| {
                        matches!(a.kind.as_str(), "api_key" | "bearer")
                            && a.secret_env
                                .as_ref()
                                .is_some_and(|r| crate::docket::valid_id(r))
                            && a.token.is_none()
                            && a.token_url.is_none()
                            && a.client_id_env.is_none()
                            && a.client_secret_env.is_none()
                            && a.scope.is_none()
                    }),
                    "scheduler.server.authentication",
                    "expected scoped API key or bearer reference, no inline credential or issuer",
                )?;
            }
            require(
                server.timeout_seconds > 0,
                "scheduler.server.timeout_seconds",
                "must be positive",
            )?;
            optional(
                &server.authentication,
                "scheduler.server.authentication",
                authentication,
            )?;
        }
        optional(&s.pagination, "scheduler.pagination", pagination)?;
    }
    optional(&d.pagination, "pagination", pagination)?;
    forwarding(&d.forwarding, "forwarding")?;
    variables(&d.configuration, "configuration")?;
    variables(&d.base_configuration, "base_configuration")?;
    dates(&d.date_variables, "date_variables")?;
    let mut t_ids = BTreeSet::new();
    for (i, t) in tenants.iter().enumerate() {
        let path = format!("tenants[{i}]");
        text(&t.tenant_id, &format!("{path}.tenant_id"))?;
        require(
            t_ids.insert(fold(&t.tenant_id)),
            &path,
            "duplicate tenant ID ignoring case",
        )?;
        variables(&t.configuration, &format!("{path}.configuration"))?;
        dates(&t.date_variables, &format!("{path}.date_variables"))?;
        optional(
            &t.cron_expression,
            &format!("{path}.cron_expression"),
            |s, p| cron(s, p),
        )?;
    }
    let mut e_ids = BTreeSet::new();
    for (i, e) in endpoints.iter().enumerate() {
        let path = format!("endpoints[{i}]");
        text(&e.endpoint_id, &format!("{path}.endpoint_id"))?;
        require(
            e_ids.insert(fold(&e.endpoint_id)),
            &path,
            "duplicate endpoint ID ignoring case",
        )?;
        variables(&e.configuration, &format!("{path}.configuration"))?;
        dates(&e.date_variables, &format!("{path}.date_variables"))?;
        optional(&e.pagination, &format!("{path}.pagination"), pagination)?;
    }
    let mut overrides = BTreeMap::new();
    for (i, o) in d.overrides.iter().flatten().enumerate() {
        let path = format!("overrides[{i}]");
        let key = (fold(&o.tenant_id), fold(&o.endpoint_id));
        require(
            t_ids.contains(&key.0) && e_ids.contains(&key.1),
            &path,
            "unknown tenant or endpoint",
        )?;
        require(
            overrides.insert(key, o).is_none(),
            &path,
            "duplicate tenant/endpoint override",
        )?;
        variables(&o.configuration, &format!("{path}.configuration"))?;
        if let Some(p) = &o.pagination {
            optional(
                &p.strategy,
                &format!("{path}.pagination.strategy"),
                |s, p| text(s, p),
            )?;
            require(
                p.page_size != Some(0),
                &format!("{path}.pagination.page_size"),
                "must be positive",
            )?;
            variables(&p.options, &format!("{path}.pagination.options"))?;
        }
        optional(
            &o.cron_expression,
            &format!("{path}.cron_expression"),
            |s, p| cron(s, p),
        )?;
        optional(&o.forwarding, &format!("{path}.forwarding"), forwarding)?;
    }
    Ok(overrides)
}
