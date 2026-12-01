use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub type Variables = BTreeMap<String, String>;

// Names and defaults follow the pinned Domain/Models/Dockets classes. Open
// protocol/strategy names are strings in upstream too, not closed Rust enums.
macro_rules! model {
    ($(#[$meta:meta])* $name:ident { $($(#[$field:meta])* $key:ident: $ty:ty),* $(,)? }) => {
        $(#[$meta])*
        #[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
        #[serde(deny_unknown_fields)]
        pub struct $name { $($(#[$field])* pub $key: $ty,)* }
    };
}
macro_rules! defaults {
    ($($fn:ident: $ty:ty = $value:expr;)*) => { $(fn $fn() -> $ty { $value.into() })* };
}
defaults! {
    yes: bool = true;
    thirty: u32 = 30u32;
    ten: u32 = 10u32;
    hundred: u32 = 100u32;
    three: u32 = 3u32;
    one: u32 = 1u32;
    sixty: u32 = 60u32;
    exponential: String = "exponential";
    default_queue: String = "default";
    http: String = "http";
    asynchronous: String = "async";
    information: String = "Information";
    zero_offset: String = "0";
    iso_format: String = "yyyy-MM-dd'T'HH:mm:ss'Z'";
    utc: String = "UTC";
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DocketType {
    #[serde(alias = "Receiver", alias = "RECEIVER")]
    Receiver,
    #[serde(alias = "Poller", alias = "POLLER")]
    Poller,
}

model!(
    /// KeryxFlux source declaration, not the M1 executable docket.
    Docket {
        name: String,
        version: String,
        #[serde(rename = "type")]
        kind: DocketType,
        /// Historical CLR library path. Never opened or loaded.
        plugin_location: String,
        receiver: Option<Receiver>,
        scheduler: Option<Scheduler>,
        forwarding: Forwarding,
        telemetry: Option<Telemetry>,
        configuration: Option<Variables>,
        date_variables: Option<Vec<DateVariable>>,
        base_configuration: Option<Variables>,
        tenants: Option<Vec<Tenant>>,
        endpoints: Option<Vec<Endpoint>>,
        overrides: Option<Vec<TenantEndpointOverride>>,
        multi_tenant: Option<MultiTenant>,
        /// Example-only declaration, not a modeled upstream behavior.
        error_handling: Option<ExampleErrorHandling>,
        /// Older date examples put pagination here. Scheduler pagination wins.
        pagination: Option<Pagination>,
    }
);
model!(Receiver {
    #[serde(rename = "type")]
    kind: String,
    endpoint: Option<String>,
    queue_or_topic: Option<String>,
    port: Option<u16>,
    authentication: Option<Authentication>,
    rate_limiting: Option<RateLimit>,
    processing: Option<Processing>,
    #[serde(skip_serializing_if = "Option::is_none")]
    native: Option<crate::docket::native::Receiver>,
    // RabbitMQ example-only keys, not synonyms for modeled fields.
    connection_env: Option<String>,
    queue: Option<String>,
    consumer: Option<ExampleConsumer>,
});
model!(Authentication {
    #[serde(rename = "type")]
    kind: String,
    header: Option<String>,
    secret_env: Option<String>,
    token_url: Option<String>,
    client_id_env: Option<String>,
    client_secret_env: Option<String>,
    // Example-only, deliberately not translated to secret_env.
    token: Option<String>,
    scope: Option<String>,
});
model!(RateLimit {
    #[serde(default)]
    enabled: bool,
    #[serde(default)]
    requests_per_minute: u32,
    #[serde(default)]
    burst_size: u32,
});
model!(Processing {
    #[serde(default = "asynchronous")]
    mode: String,
    #[serde(default = "thirty")]
    timeout_seconds: u32,
    #[serde(default = "ten")]
    max_concurrent: u32,
    retry_on_failure: Option<bool>,
    max_retries: Option<u32>,
    dead_letter_exchange: Option<String>,
});
model!(Scheduler {
    cron_expression: String,
    #[serde(default = "default_queue")]
    queue: String,
    /// May be omitted in a matrix with an effective base_url for each job.
    server: Option<Server>,
    pagination: Option<Pagination>,
    /// Dispositor-native executable lookback, not upstream date_variables.
    #[serde(skip_serializing_if = "Option::is_none")]
    date_window: Option<crate::docket::http_source::DateWindow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    enrichment: Option<crate::docket::http_source::Enrichment>,
    timezone: Option<String>,
    timeout_seconds: Option<u32>,
    enabled: Option<bool>,
});
model!(Server {
    name: String,
    address: String,
    #[serde(default = "http")]
    #[serde(rename = "type")]
    kind: String,
    authentication: Option<Authentication>,
    #[serde(default = "thirty")]
    timeout_seconds: u32,
});
model!(Pagination {
    strategy: String,
    #[serde(default = "hundred")]
    page_size: u32,
    #[serde(default)]
    max_pages: u32,
    options: Option<Variables>,
    // Preview examples use these outside options; retain them without promotion.
    page_in_path: Option<bool>,
    start_page: Option<u32>,
    page_param: Option<String>,
    offset_param: Option<String>,
    limit_param: Option<String>,
});
model!(PaginationOverride {
    strategy: Option<String>,
    page_size: Option<u32>,
    max_pages: Option<u32>,
    options: Option<Variables>,
    page_in_path: Option<bool>,
    start_page: Option<u32>,
    page_param: Option<String>,
    offset_param: Option<String>,
    limit_param: Option<String>,
});
model!(Forwarding {
    #[serde(default)]
    destinations: Vec<Destination>,
});
model!(Destination {
    name: String,
    #[serde(rename = "type")]
    kind: String,
    url: Option<String>,
    method: Option<String>,
    headers: Option<Variables>,
    bootstrap_servers: Option<String>,
    connection_env: Option<String>,
    exchange: Option<String>,
    topic: Option<String>,
    partition_key: Option<String>,
    host: Option<String>,
    port: Option<u16>,
    #[serde(default = "thirty")]
    timeout_seconds: u32,
    retry_policy: Option<RetryPolicy>,
    // Dispositor-native fixture extension, not an upstream destination field.
    #[serde(skip_serializing_if = "Option::is_none")]
    authentication: Option<DestinationAuthentication>,
    #[serde(skip_serializing_if = "Option::is_none")]
    native: Option<crate::docket::native::Target>,
    routing_key: Option<String>,
    persistent: Option<bool>,
});
model!(DestinationAuthentication {
    #[serde(rename = "type")]
    kind: String,
    credential_ref: Option<String>,
    header: Option<String>,
    // Recognized only to reject these at a precise, redacted declaration path.
    secret_env: Option<String>,
    token: Option<String>,
    token_url: Option<String>,
    client_id_env: Option<String>,
    client_secret_env: Option<String>,
    scope: Option<String>,
});
model!(RetryPolicy {
    #[serde(default = "three")]
    max_attempts: u32,
    #[serde(default = "exponential")]
    backoff_strategy: String,
    #[serde(default = "one")]
    initial_delay_seconds: u32,
    #[serde(default = "sixty")]
    max_delay_seconds: u32,
    backoff: Option<String>,
});
model!(Telemetry {
    #[serde(default = "yes")]
    trace_requests: bool,
    #[serde(default = "information")]
    log_level: String,
    #[serde(default)]
    metrics: Vec<String>,
    enabled: Option<bool>,
    trace_headers: Option<bool>,
});
model!(DateVariable {
    name: String,
    #[serde(default = "zero_offset")]
    offset_expression: String,
    #[serde(default = "iso_format")]
    format: String,
    #[serde(default = "utc")]
    timezone: String,
    description: Option<String>,
});
model!(Tenant {
    tenant_id: String,
    display_name: Option<String>,
    configuration: Option<Variables>,
    date_variables: Option<Vec<DateVariable>>,
    cron_expression: Option<String>,
    #[serde(default = "yes")]
    enabled: bool,
});
model!(Endpoint {
    endpoint_id: String,
    display_name: Option<String>,
    configuration: Option<Variables>,
    date_variables: Option<Vec<DateVariable>>,
    pagination: Option<Pagination>,
    #[serde(default = "yes")]
    enabled: bool,
});
model!(TenantEndpointOverride {
    tenant_id: String,
    endpoint_id: String,
    enabled: Option<bool>,
    configuration: Option<Variables>,
    pagination: Option<PaginationOverride>,
    cron_expression: Option<String>,
    forwarding: Option<Forwarding>,
});
model!(MultiTenant {
    #[serde(default = "ten")]
    max_parallel_jobs: u32,
    #[serde(default)]
    fail_fast: bool,
    #[serde(default)]
    job_start_delay_ms: u32,
});
impl Default for MultiTenant {
    fn default() -> Self {
        Self {
            max_parallel_jobs: ten(),
            fail_fast: false,
            job_start_delay_ms: 0,
        }
    }
}
model!(ExampleConsumer {
    prefetch_count: Option<u32>,
    auto_ack: Option<bool>,
    exclusive: Option<bool>,
});
model!(ExampleErrorHandling {
    on_failure: Option<String>,
    dead_letter_queue: Option<String>,
    alert_webhook: Option<String>,
});
