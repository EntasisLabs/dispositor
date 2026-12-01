//! Strict version-one docket compilation; contains no engine or persistence types.
use crate::{PlanRevision, ResolvedTransform};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, str::FromStr};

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
}

/// Constructed only by validation. Revision hashes canonical, default-expanded JSON.
#[derive(Clone, Debug)]
pub struct IntegrationPlan {
    docket: Docket,
    revision: PlanRevision,
}
impl IntegrationPlan {
    pub fn docket(&self) -> &Docket {
        &self.docket
    }
    pub fn revision(&self) -> &PlanRevision {
        &self.revision
    }
    pub fn canonical_json(&self) -> String {
        serde_json::to_string(&self.docket).expect("serializable docket")
    }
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
    let mut ids = HashSet::new();
    if docket.destinations.is_empty() || docket.destinations.len() > 16 {
        return Err("destination count must be 1..16".into());
    }
    for d in &docket.destinations {
        if !valid_id(&d.id) || !ids.insert(&d.id) || !url(&d.url) {
            return Err("invalid or duplicate destination".into());
        }
    }
    let bytes = serde_json::to_vec(&docket).map_err(|_| "canonical serialization failed")?;
    let revision = PlanRevision(format!("sha256:{:x}", Sha256::digest(bytes)));
    Ok(IntegrationPlan { docket, revision })
}

#[cfg(test)]
mod tests {
    use super::*;
    const YAML: &str = "version: 1\ntenant: fixture\nintegration: sample\nwebhook: true\ntransform: {entrypoint: echo, artifact_digest: native-v1}\ndestinations: [{id: a, url: 'http://127.0.0.1/a'}]\n";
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
