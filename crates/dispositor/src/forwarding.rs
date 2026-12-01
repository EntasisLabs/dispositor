//! Scoped local credential resolution for compiled fixture deliveries. Values
//! are read fresh before a send and never enter a job, plan or error.
use crate::{IntegrationPlan, sdk::error};
use dispositor_core::docket::{
    HttpDestination,
    http_forwarding::{Authentication, Scheme},
};
use reqwest::header::{AUTHORIZATION, HeaderName, HeaderValue};
use sha2::{Digest, Sha256};
use stasis::domain::errors::Result;
use std::{fs::File, io::Read, path::Path};

const MAX_SECRET: usize = 4096;

fn grant_name(
    plan: &IntegrationPlan,
    destination: &HttpDestination,
    auth: &Authentication,
) -> String {
    let d = plan.docket();
    let scope = [
        &d.tenant,
        &d.integration,
        &destination.id,
        &destination.url,
        auth.scheme.name(),
        &auth.credential_ref,
    ];
    let digest = Sha256::digest(serde_json::to_vec(&scope).expect("string tuple"));
    format!("DISPOSITOR_EGRESS_FILE_{digest:X}")
}

// The path is a trusted operator grant, never a path from a docket. Trusted
// publishers atomically replace private regular files in their own directory.
fn read_credential(path: &Path) -> Option<Vec<u8>> {
    if !path.is_absolute() || !path.metadata().ok()?.is_file() {
        return None;
    }
    let file = File::open(path).ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() || metadata.len() > MAX_SECRET as u64 + 1 {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return None;
        }
    }
    let mut bytes = Vec::new();
    file.take(MAX_SECRET as u64 + 2)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
    }
    (!bytes.is_empty() && bytes.len() <= MAX_SECRET).then_some(bytes)
}

pub(crate) fn credential_header(
    plan: &IntegrationPlan,
    destination: &HttpDestination,
    auth: &Authentication,
) -> Option<(HeaderName, HeaderValue)> {
    let path = std::env::var_os(grant_name(plan, destination, auth))?;
    let secret = read_credential(Path::new(&path))?;
    let (name, mut value) = match auth.scheme {
        Scheme::ApiKey if secret.iter().all(|b| (b'!'..=b'~').contains(b)) => {
            (HeaderName::from_static("x-api-key"), Vec::new())
        }
        Scheme::Bearer if valid_bearer(&secret) => (AUTHORIZATION, b"Bearer ".to_vec()),
        _ => return None,
    };
    value.extend_from_slice(&secret);
    let mut value = HeaderValue::from_bytes(&value).ok()?;
    value.set_sensitive(true);
    Some((name, value))
}

fn valid_bearer(secret: &[u8]) -> bool {
    let split = secret
        .iter()
        .position(|b| *b == b'=')
        .unwrap_or(secret.len());
    split != 0
        && secret[..split]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || b"-._~+/".contains(b))
        && secret[split..].iter().all(|b| *b == b'=')
}

pub(crate) fn verify_credentials(plan: &IntegrationPlan) -> Result<()> {
    for (i, d) in plan.docket().destinations.iter().enumerate() {
        if let Some(auth) = plan
            .http_forwarding(&d.id)
            .and_then(|p| p.authentication.as_ref())
            && credential_header(plan, d, auth).is_none()
        {
            return Err(error(format!(
                "forwarding.destinations[{i}].authentication.credential_ref: no usable approved local credential"
            )));
        }
    }
    Ok(())
}
