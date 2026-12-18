//! Strict version-one docket compilation; contains no engine or persistence types.
pub mod http_forwarding;
pub mod http_receiver;
pub mod http_source;
pub mod native;

use crate::{PlanRevision, ResolvedTransform, keryx::MatrixPair};
use http_forwarding::HttpForwarding;
use http_receiver::HttpReceiverPolicy;
use http_source::HttpSourcePolicy;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashSet},
    str::FromStr,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Docket {
    pub version: u32,
    pub tenant: String,
    pub integration: String,
    pub transform: TransformRef,
    pub poll: Option<HttpPoll>,
    #[serde(default)]
    pub webhook: bool,
    pub destinations: Vec<HttpDestination>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransformRef {
    pub entrypoint: String,
    pub artifact_digest: String,
}
impl TransformRef {
    pub fn resolved(&self) -> ResolvedTransform {
        ResolvedTransform {
            entrypoint: self.entrypoint.clone(),
            artifact_digest: self.artifact_digest.clone(),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpPoll {
    pub url: String,
    /// Seven-field cron including seconds, in UTC. Stasis owns materialization.
    pub schedule: String,
    pub max_pages: u32,
    pub max_records_per_page: usize,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpDestination {
    pub id: String,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transform: Option<TransformRef>,
}

/// Constructed only by validation. Revision hashes canonical, default-expanded JSON.
#[derive(Clone, Debug)]
pub struct IntegrationPlan {
    docket: Docket,
    revision: PlanRevision,
    http_receiver: Option<HttpReceiverPolicy>,
    http_source: Option<HttpSourcePolicy>,
    matrix_pair: Option<MatrixPair>,
    http_forwarding: BTreeMap<String, HttpForwarding>,
    native: native::Transports,
}
impl IntegrationPlan {
    pub fn docket(&self) -> &Docket {
        &self.docket
    }
    pub fn revision(&self) -> &PlanRevision {
        &self.revision
    }
    pub fn http_receiver(&self) -> Option<&HttpReceiverPolicy> {
        self.http_receiver.as_ref()
    }
    pub fn http_source(&self) -> Option<&HttpSourcePolicy> {
        self.http_source.as_ref()
    }
    pub fn matrix_pair(&self) -> Option<&MatrixPair> {
        self.matrix_pair.as_ref()
    }
    pub fn canonical_json(&self) -> String {
        self.canonical().expect("serializable docket")
    }
    pub fn http_forwarding(&self, destination: &str) -> Option<&HttpForwarding> {
        self.http_forwarding.get(destination)
    }
    pub fn has_http_forwarding(&self) -> bool {
        !self.http_forwarding.is_empty()
    }
    pub fn native_receiver(&self) -> Option<&native::Receiver> {
        self.native.receiver.as_ref()
    }
    pub fn native_destinations(&self) -> &BTreeMap<String, native::Delivery> {
        &self.native.destinations
    }
    pub fn has_destination_transforms(&self) -> bool {
        self.docket
            .destinations
            .iter()
            .any(|d| d.transform.is_some())
    }
    pub fn destination_count(&self) -> usize {
        self.docket.destinations.len() + self.native.destinations.len()
    }
    fn canonical(&self) -> serde_json::Result<String> {
        if self.http_receiver.is_none()
            && self.http_forwarding.is_empty()
            && self.http_source.is_none()
            && self.native.is_empty()
        {
            serde_json::to_string(&self.docket)
        } else {
            serde_json::to_string(&CompiledPlan {
                docket: &self.docket,
                http_receiver: self.http_receiver.as_ref(),
                http_source: Cow::Borrowed(&self.http_source),
                matrix_pair: Cow::Borrowed(&self.matrix_pair),
                http_forwarding: Cow::Borrowed(&self.http_forwarding),
                native: Cow::Borrowed(&self.native),
            })
        }
    }
    pub(crate) fn with_http_forwarding(
        self,
        policies: BTreeMap<String, HttpForwarding>,
    ) -> Result<Self, String> {
        self.with_http_policies(None, policies)
    }
    pub(crate) fn with_http_policies(
        mut self,
        source: Option<HttpSourcePolicy>,
        policies: BTreeMap<String, HttpForwarding>,
    ) -> Result<Self, String> {
        if policies
            .keys()
            .any(|id| !self.docket.destinations.iter().any(|d| &d.id == id))
        {
            return Err("forwarding policy without matching destination".into());
        }
        self.http_source = source.or(self.http_source);
        self.http_forwarding = policies;
        if !self.has_destination_transforms() || !self.http_forwarding.is_empty() {
            self.validate_compiled_shape()?;
        }

        self.rehash()?;
        Ok(self)
    }
    pub(crate) fn with_http_source(mut self, policy: HttpSourcePolicy) -> Result<Self, String> {
        self.http_source = Some(policy);
        self.validate_compiled_shape()?;
        self.rehash()?;
        Ok(self)
    }
    pub(crate) fn with_matrix_pair(mut self, pair: MatrixPair) -> Result<Self, String> {
        if self.http_source.is_none() {
            return Err("matrix pair requires compiled HTTP source".into());
        }
        self.matrix_pair = Some(pair);
        self.validate_compiled_shape()?;
        self.rehash()?;
        Ok(self)
    }
    fn validate_compiled_shape(&self) -> Result<(), String> {
        if self.has_destination_transforms() {
            return Err("destination transforms require a native v1 HTTP docket".into());
        }
        if self.http_source.is_some() {
            crate::keryx::validate_poller_plan(self)
        } else {
            crate::keryx::validate_receiver_plan(self)
        }
        .map_err(|e| e.to_string())
    }
    pub(crate) fn with_http_receiver(mut self, policy: HttpReceiverPolicy) -> Result<Self, String> {
        policy.validate()?;
        if self.native_receiver().is_some() {
            return Err("native receiver cannot use HTTP receiver policy".into());
        }
        self.http_receiver = Some(policy);
        self.validate_compiled_shape()?;
        self.rehash()?;
        Ok(self)
    }
    fn rehash(&mut self) -> Result<(), String> {
        let bytes = self
            .canonical()
            .map_err(|_| "canonical serialization failed")?;
        self.revision = PlanRevision(format!("sha256:{:x}", Sha256::digest(bytes.as_bytes())));
        Ok(())
    }
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CompiledPlan<'a, D, P> {
    docket: D,
    #[serde(skip_serializing_if = "Option::is_none")]
    http_receiver: Option<P>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    http_forwarding: Cow<'a, BTreeMap<String, HttpForwarding>>,
    #[serde(default, skip_serializing_if = "source_absent")]
    http_source: Cow<'a, Option<HttpSourcePolicy>>,
    #[serde(default, skip_serializing_if = "pair_absent")]
    matrix_pair: Cow<'a, Option<MatrixPair>>,
    #[serde(default, skip_serializing_if = "native::Transports::is_empty")]
    native: Cow<'a, native::Transports>,
}
fn pair_absent(pair: &Option<MatrixPair>) -> bool {
    pair.is_none()
}
fn source_absent(source: &Option<HttpSourcePolicy>) -> bool {
    source.is_none()
}
/// Ledger-only decoder; ordinary M1 YAML continues to accept only `Docket`.
/// The caller must check the returned revision against the retained hash.
pub fn decode_retained(json: &str) -> Result<IntegrationPlan, String> {
    if let Ok(old) = serde_json::from_str::<Docket>(json) {
        return compile(old);
    }
    let wrapper: CompiledPlan<'_, Docket, HttpReceiverPolicy> =
        serde_json::from_str(json).map_err(|_| "corrupt plan revision")?;
    let mut plan = compile_transports(wrapper.docket, wrapper.native.into_owned())?;
    plan = plan.with_http_policies(
        wrapper.http_source.into_owned(),
        wrapper.http_forwarding.into_owned(),
    )?;
    if let Some(policy) = wrapper.http_receiver {
        plan = plan.with_http_receiver(policy)?;
    }
    if let Some(pair) = wrapper.matrix_pair.into_owned() {
        plan = plan.with_matrix_pair(pair)?;
    }
    Ok(plan)
}

pub fn compile_yaml(yaml: &str) -> Result<IntegrationPlan, String> {
    let docket: Docket = serde_yaml::from_str(yaml)
        .map_err(|_| "invalid docket YAML or unknown field".to_owned())?;
    compile(docket)
}
pub(crate) fn valid_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-.:".contains(&c))
}
pub fn compile(docket: Docket) -> Result<IntegrationPlan, String> {
    compile_transports(docket, Default::default())
}

pub(crate) fn compile_transports(
    docket: Docket,
    native: native::Transports,
) -> Result<IntegrationPlan, String> {
    fn url(s: &str) -> bool {
        url::Url::parse(s).is_ok_and(|u| {
            matches!(u.scheme(), "http" | "https")
                && u.host_str().is_some()
                && u.username().is_empty()
                && u.password().is_none()
                && u.fragment().is_none()
        })
    }
    if docket.version != 1 {
        return Err("unsupported docket version".into());
    }
    if !valid_id(&docket.tenant) || !valid_id(&docket.integration) {
        return Err("invalid tenant/integration identifier".into());
    }
    if !valid_id(&docket.transform.entrypoint) || !valid_id(&docket.transform.artifact_digest) {
        return Err("invalid pinned transform reference".into());
    }
    if !docket.webhook && docket.poll.is_none() {
        return Err("at least one ingress required".into());
    }
    if let Some(p) = &docket.poll {
        if !url(&p.url)
            || p.max_pages == 0
            || p.max_pages > 100
            || p.max_records_per_page == 0
            || p.max_records_per_page > 100
        {
            return Err("invalid poll URL or page bounds".into());
        }
        if cron::Schedule::from_str(&p.schedule).is_err() {
            return Err("invalid UTC cron schedule".into());
        }
    }
    if native
        .receiver
        .as_ref()
        .is_some_and(|r| !docket.webhook || docket.poll.is_some() || !r.valid())
    {
        return Err("invalid retained native receiver".into());
    }
    let mut ids = HashSet::new();
    if !(1..=16).contains(&(docket.destinations.len() + native.destinations.len())) {
        return Err("destination count must be 1..16".into());
    }
    if !native.is_empty() && docket.destinations.iter().any(|d| d.transform.is_some()) {
        return Err("destination transforms require a native v1 HTTP docket".into());
    }
    for d in &docket.destinations {
        if let Some(reference) = &d.transform {
            if !valid_id(&reference.entrypoint) || !valid_id(&reference.artifact_digest) {
                return Err("invalid pinned destination transform reference".into());
            }
        }
        if !valid_id(&d.id) || !ids.insert(&d.id) || !url(&d.url) {
            return Err("invalid or duplicate destination".into());
        }
    }
    for (id, delivery) in &native.destinations {
        if !valid_id(id) || !ids.insert(id) || !delivery.valid() {
            return Err("invalid or duplicate native destination".into());
        }
    }
    let mut plan = IntegrationPlan {
        docket,
        revision: PlanRevision(String::new()),
        http_receiver: None,
        http_source: None,
        matrix_pair: None,
        http_forwarding: BTreeMap::new(),
        native,
    };
    plan.rehash()?;
    Ok(plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    const YAML: &str = "version: 1\ntenant: fixture\nintegration: sample\nwebhook: true\ntransform: {entrypoint: echo, artifact_digest: native-v1}\ndestinations: [{id: a, url: 'http://127.0.0.1/a'}]\n";
    #[test]
    fn baseline_canonical_and_destination_override_validation() {
        let canonical = r#"{"version":1,"tenant":"fixture","integration":"sample","transform":{"entrypoint":"echo","artifact_digest":"native-v1"},"poll":null,"webhook":true,"destinations":[{"id":"a","url":"http://127.0.0.1/a"}]}"#;
        let plan = compile_yaml(YAML).unwrap();
        assert_eq!(plan.canonical_json(), canonical);
        assert_eq!(
            plan.revision().0,
            "sha256:ef5393c5de395f92cedf4ee22cee3c45c9fc2a6199b0716ced8d51ea01feb170"
        );
        assert_eq!(
            decode_retained(canonical).unwrap().revision(),
            plan.revision()
        );
        let override_yaml = YAML.replace("url: 'http://127.0.0.1/a'", "url: 'http://127.0.0.1/a', transform: {entrypoint: echo, artifact_digest: override-v1}");
        let mapped = compile_yaml(&override_yaml).unwrap();
        assert_ne!(mapped.revision(), plan.revision());
        assert_eq!(
            decode_retained(&mapped.canonical_json())
                .unwrap()
                .revision(),
            mapped.revision()
        );
        assert!(
            compile_yaml(&override_yaml.replace(", artifact_digest: override-v1", "")).is_err()
        );
        assert!(
            compile_yaml(&override_yaml.replace(
                "entrypoint: echo, artifact_digest: override-v1",
                "entrypoint: '', artifact_digest: override-v1"
            ))
            .is_err()
        );
        assert!(crate::keryx::validate_receiver_plan(&mapped).is_err());
        assert!(crate::keryx::validate_poller_plan(&mapped).is_err());
    }
    #[test]
    fn canonical_revision_and_strict_validation() {
        let a = compile_yaml(YAML).unwrap();
        let b = compile_yaml(&format!("# comment\n{YAML}")).unwrap();
        assert_eq!(a.revision(), b.revision());
        assert!(compile_yaml(&format!("{YAML}typo: true\n")).is_err());
        assert!(
            compile_yaml(&YAML.replace("http://127.0.0.1/a", "http://user:secret@host/a")).is_err()
        );
        assert_ne!(
            a.revision(),
            compile_yaml(&YAML.replace("native-v1", "native-v2"))
                .unwrap()
                .revision()
        );
    }
}
