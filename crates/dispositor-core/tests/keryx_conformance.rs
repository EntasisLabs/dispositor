use dispositor_core::keryx::{self, Ingress, PluginDeclaration};
use serde_json::Value;

const RECEIVER: &str = include_str!("../../../examples/keryx/http-receiver.yaml");
const MATRIX: &str = include_str!("../../../examples/keryx/matrix.yaml");
const PATH: &str = include_str!("fixtures/preview-date.yaml");

fn instant(value: &str) -> chrono::DateTime<chrono::Utc> {
    keryx::parse_preview_time(value).unwrap()
}

#[test]
fn receiver_read_defaults_and_declarations_do_not_require_resources() {
    let spec = keryx::read_yaml(RECEIVER).unwrap();
    keryx::validate(&spec).unwrap();
    let receiver = spec.receiver.as_ref().unwrap();
    let processing = receiver.processing.as_ref().unwrap();
    assert_eq!(
        (
            processing.mode.as_str(),
            processing.timeout_seconds,
            processing.max_concurrent
        ),
        ("async", 30, 10)
    );
    assert_eq!(
        receiver
            .authentication
            .as_ref()
            .unwrap()
            .secret_env
            .as_deref(),
        Some("SAMPLE_API_KEY")
    );
    let retry = spec.forwarding.destinations[0]
        .retry_policy
        .as_ref()
        .unwrap();
    assert_eq!(
        (
            retry.max_attempts,
            retry.backoff_strategy.as_str(),
            retry.initial_delay_seconds,
            retry.max_delay_seconds
        ),
        (3, "exponential", 1, 60)
    );
    assert!(spec.telemetry.as_ref().unwrap().trace_requests);
    assert_eq!(spec.telemetry.as_ref().unwrap().log_level, "Information");
    let plan = keryx::compile(spec).unwrap();
    assert_eq!(plan.jobs()[0].forwarding.destinations[1].kind, "kafka");
    assert_eq!(
        plan.jobs()[0].forwarding.destinations[0]
            .headers
            .as_ref()
            .unwrap()["Authorization"],
        "Bearer ${SAMPLE_TOKEN}"
    );
    assert!(matches!(
        plan.plugin(),
        PluginDeclaration::Clr {
            executable: false,
            ..
        }
    ));
    assert_eq!(
        plan.jobs()[0].preview(None).unwrap().address.unwrap().text,
        "/ingress/sample"
    );
}

#[test]
fn matrix_precedence_skips_disabled_resolves_dates_and_reserves_page_slots() {
    let plan = keryx::compile_yaml(MATRIX).unwrap();
    let ids = plan
        .jobs()
        .iter()
        .map(|j| j.upstream_job_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(ids, ["Alpha-Visits", "Alpha-Labs", "Beta-Labs"]);
    let settings = plan.matrix_execution().unwrap();
    assert_eq!(
        (
            settings.max_parallel_jobs,
            settings.fail_fast,
            settings.job_start_delay_ms
        ),
        (8, true, 500)
    );
    let primary = &plan.jobs()[0];
    assert_eq!(primary.configuration["region"], "override");
    assert_eq!(primary.configuration["tenant_id"], "Alpha");
    let Ingress::Poller {
        cron_expression,
        queue,
        server,
        pagination,
        pagination_options,
        ..
    } = &primary.ingress
    else {
        panic!("poller expected");
    };
    assert_eq!(cron_expression, "0 3 * * 0");
    assert_eq!(queue, "default");
    assert_eq!(server.as_ref().unwrap().kind, "sftp");
    let p = pagination.as_ref().unwrap();
    assert_eq!(
        (p.strategy.as_str(), p.page_size, p.max_pages),
        ("offset-limit", 50, 30)
    );
    assert_eq!(pagination_options["use_path_parameters"], "true");
    assert_eq!(pagination_options["page_query_param"], "page");
    let at = instant("2025-03-09T07:00:00Z");
    let preview = primary.preview(Some(at)).unwrap();
    let address = preview.address.unwrap();
    assert_eq!(
        address.text,
        "https://source.invalid/Alpha/Visits/{slot}?region=override&date=1741503600000&cutoff=2025-02-07"
    );
    assert_eq!(address.unresolved.into_iter().collect::<Vec<_>>(), ["slot"]);
    assert_eq!(
        preview.destinations[0].url.as_ref().unwrap().text,
        "https://out.invalid/Alpha Facility/Visits endpoint/${SAMPLE_PROCESS_VAR}/{missing}"
    );
    assert!(
        primary
            .preview(None)
            .unwrap()
            .address
            .unwrap()
            .unresolved
            .contains("date")
    );
    for (index, cron) in [(1, "0 2 * * SAT"), (2, "0 */30 * * * *")] {
        let j = &plan.jobs()[index];
        assert!(
            matches!(&j.ingress, Ingress::Poller { cron_expression, pagination_options, .. }
                if cron_expression == cron && pagination_options["cursor_query_param"] == "cursor")
        );
        assert_eq!(j.forwarding.destinations[0].kind, "rabbitmq");
    }
    assert_eq!(
        plan.jobs()[1].date_variables["date"].offset_expression,
        "-2h"
    );
    assert_eq!(
        plan.jobs()[2].date_variables["date"].offset_expression,
        "-1h"
    );
}

#[test]
fn example_variant_fields_and_root_pagination_are_not_dropped() {
    let plan = keryx::compile_yaml(PATH).unwrap();
    let Ingress::Poller {
        pagination,
        pagination_options,
        ..
    } = &plan.jobs()[0].ingress
    else {
        panic!("poller expected");
    };
    assert_eq!(pagination.as_ref().unwrap().strategy, "page-based");
    assert_eq!(pagination_options["start_page"], "1");
    let p = plan.jobs()[0]
        .preview(Some(instant("2025-03-09T06:30:00Z")))
        .unwrap();
    assert_eq!(
        p.address.unwrap().text,
        "https://source.invalid/dev/{page_number}?since=2025-03-09T04:30:00-04:00"
    );
    assert_eq!(
        plan.docket().forwarding.destinations[0]
            .retry_policy
            .as_ref()
            .unwrap()
            .backoff
            .as_deref(),
        Some("linear")
    );
    let rabbit = keryx::compile_yaml(include_str!("fixtures/rabbitmq.yaml")).unwrap();
    assert_eq!(
        rabbit
            .docket()
            .receiver
            .as_ref()
            .unwrap()
            .consumer
            .as_ref()
            .unwrap()
            .prefetch_count,
        Some(50)
    );
    assert!(rabbit.docket().error_handling.is_some());
}

#[test]
fn structural_and_semantic_invalid_inputs_are_distinct() {
    for invalid in [
        RECEIVER.replace("plugin_location:", "plugin_path:"),
        RECEIVER.replace(
            "configuration: {environment: sample}",
            "configuration: {environment: sample, environment: x}",
        ),
        format!("{RECEIVER}\n---\n{RECEIVER}"),
        RECEIVER.replace("port: 8080", "port: 65536"),
    ] {
        assert!(keryx::read_yaml(&invalid).is_err());
    }
    for (yaml, message) in [
        (
            RECEIVER.replace("type: receiver", "type: poller"),
            "scheduler",
        ),
        (RECEIVER.replace("1.0.0", "abc"), "version"),
        (RECEIVER.replace("port: 8080", "port: 0"), "port"),
        (
            RECEIVER.replace(
                "configuration: {environment: sample}",
                "configuration: {environment: sample, ENVIRONMENT: x}",
            ),
            "unique ignoring case",
        ),
        (
            MATRIX.replace("endpoint_id: VISITS", "endpoint_id: typo"),
            "unknown tenant or endpoint",
        ),
        (
            MATRIX.replace("offset_expression: -1M", "offset_expression: -1Z"),
            "offset_expression",
        ),
        (MATRIX.replace("0 3 * * 0", "90 3 * * 0"), "cron_expression"),
        (MATRIX.replace("page_size: 50", "page_size: 0"), "page_size"),
    ] {
        let docket = keryx::read_yaml(&yaml).unwrap();
        assert!(
            keryx::validate(&docket)
                .unwrap_err()
                .to_string()
                .contains(message)
        );
    }
    assert!(
        keryx::read_yaml(include_str!("fixtures/legacy-poller.yaml"))
            .unwrap_err()
            .to_string()
            .contains("legacy poller dialect")
    );
}

#[test]
fn canonical_revision_ignores_map_order_comments_and_syntax_not_values() {
    let one = keryx::compile_yaml(MATRIX).unwrap();
    let two = keryx::compile_yaml(
        &MATRIX
            .replace(
                "  region: global\n  api: https://source.invalid",
                "  api: https://source.invalid\n  region: global # comment",
            )
            .replace("type: Poller", "type: poller"),
    )
    .unwrap();
    assert_eq!(
        serde_json::to_vec(&one).unwrap(),
        serde_json::to_vec(&two).unwrap()
    );
    let changed =
        keryx::compile_yaml(&MATRIX.replace("region: global", "region: different")).unwrap();
    assert_ne!(one.revision(), changed.revision());
    let json: Value = serde_json::to_value(&one).unwrap();
    assert_eq!(json["format"], "dispositor.keryx.v1");
    assert_eq!(json["plugin"]["executable"], false);
    assert_eq!(one.revision().len(), 71);
}

#[test]
fn date_compatibility_offsets_format_timezone_and_unix() {
    let date = |offset: &str, format: &str, timezone: &str| keryx::DateVariable {
        name: "local".into(),
        offset_expression: offset.into(),
        format: format.into(),
        timezone: timezone.into(),
        description: None,
    };
    let at = instant("2024-03-31T02:03:04.1234567Z");
    for (offset, format, zone, result) in [
        ("-1y", "yyyyMMdd", "UTC", "20230401"),
        ("-1M", "yyyy-MM-dd", "UTC", "2024-03-01"),
        ("-1d", "yyyy-MM-dd", "UTC", "2024-03-30"),
        ("+15m", "HH:mm:ss.fffffff", "not-a-zone", "02:18:04.1234567"),
        (
            "2s",
            "hh:mm:ss tt zz",
            "Eastern Standard Time",
            "10:03:06 PM -04",
        ),
        ("0", "UNIX_MS", "America/New_York", "1711850584123"),
        ("0", "d", "UTC", "03/31/2024"),
    ] {
        assert_eq!(
            keryx::resolve_date(&date(offset, format, zone), at).unwrap(),
            result
        );
    }
}
