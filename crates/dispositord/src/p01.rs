//! Package the declaration and explicit binding as one operator file, so one
//! rename replaces a candidate. Lowering and activation are SDK operations.
use super::{GraphemeTransform, Options, Path, Sdk, io, keryx, read_bounded};
use dispositor::ReceiverCandidate;
use serde::{Deserialize, Deserializer, de::Error};
use std::sync::Arc;

const PACKAGE_LIMIT: usize = 2 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Package {
    docket_yaml: String,
    #[serde(default, deserialize_with = "binding")]
    binding: Option<keryx::ReceiverBinding>,
}

fn binding<'de, D: Deserializer<'de>>(d: D) -> Result<Option<keryx::ReceiverBinding>, D::Error> {
    Option::deserialize(d)
        .map_err(|_| D::Error::custom("binding: invalid versioned binding object"))
}

pub(super) fn read(path: &str) -> io::Result<String> {
    String::from_utf8(read_bounded(path, PACKAGE_LIMIT)?)
        .map_err(|_| io::Error::other("receiver_package: must be UTF-8"))
}

fn package(text: &str) -> io::Result<Package> {
    serde_json::from_str(text).map_err(|e: serde_json::Error| {
        // Don't print serde's input-dependent messages (e.g. unknown keys).
        if e.to_string().starts_with("binding:") {
            io::Error::other("binding: invalid versioned binding object")
        } else {
            io::Error::other(
                "receiver_package: expected a JSON object with docket_yaml and binding",
            )
        }
    })
}

pub(super) fn candidate(text: &str) -> io::Result<ReceiverCandidate> {
    let package = package(text)?;
    let compiled = keryx::compile_yaml(&package.docket_yaml).map_err(io::Error::other)?;
    ReceiverCandidate::lower(&compiled, package.binding.as_ref()).map_err(io::Error::other)
}

pub(super) fn ready_candidate(text: &str) -> io::Result<ReceiverCandidate> {
    let candidate = candidate(text)?;
    super::p03::verify_credentials(candidate.plan())?;
    Sdk::verify_egress_credentials(candidate.plan()).map_err(io::Error::other)?;
    Ok(candidate)
}

pub(super) async fn start(
    db: &str,
    options: Options,
    input: &io::Result<String>,
    backend: Arc<GraphemeTransform>,
) -> Result<Sdk, Box<dyn std::error::Error>> {
    let proposed = input
        .as_ref()
        .map_err(|_| io::Error::other("receiver_package: could not read candidate"))
        .and_then(|text| ready_candidate(text));
    // Invalid startup on a fresh ledger must not create a database. On an
    // existing ledger, activation verifies again under the SDK intake lock.
    if !Path::new(db).try_exists()? {
        proposed
            .as_ref()
            .map_err(|e| io::Error::other(e.to_string()))?
            .capabilities(backend.as_ref())?;
    }
    let sdk = Sdk::open_with_transform(db, options, backend)?;
    let outcome = match proposed {
        Ok(candidate) => sdk
            .activate_single_keryx_receiver(&candidate)
            .await
            .map(|_| ())
            .map_err(io::Error::other),
        Err(error) => Err(error),
    };
    if let Err(rejected) = outcome {
        let Ok(retained) = sdk.resume_single_keryx_receiver().await else {
            return Err(rejected.into());
        };
        super::p03::verify_credentials(&retained)?;
        eprintln!("startup candidate rejected: {rejected}; resumed verified active revision");
    }
    Ok(sdk)
}

/// Same reviewed package/binding format, but a separate activation mode prevents
/// a bad receiver reload from silently replacing ingress with a schedule.
pub(super) fn poller(text: &str) -> io::Result<dispositor::IntegrationPlan> {
    let package = package(text)?;
    let compiled = keryx::compile_yaml(&package.docket_yaml).map_err(io::Error::other)?;
    keryx::lower_poller(&compiled, package.binding.as_ref()).map_err(io::Error::other)
}

pub(super) async fn start_poller(
    db: &str,
    options: Options,
    input: &io::Result<String>,
    backend: Arc<GraphemeTransform>,
) -> Result<Sdk, Box<dyn std::error::Error>> {
    let proposed = input
        .as_ref()
        .map_err(|_| io::Error::other("poller_package: could not read candidate"))
        .and_then(|text| poller(text));
    if !Path::new(db).try_exists()? {
        let plan = proposed
            .as_ref()
            .map_err(|e| io::Error::other(e.to_string()))?;
        Sdk::verify_source_credentials(plan)?;
        Sdk::verify_egress_credentials(plan)?;
        if dispositor::DurableTransform::verify_pinned_wasm(
            backend.as_ref(),
            &plan.docket().transform.resolved(),
        )
        .map_err(|_| {
            io::Error::other("binding.bundle_digest: cannot verify exact bundle and grants")
        })?
        .is_empty()
        {
            return Err("binding.bundle_digest: reviewed WASM dependencies required".into());
        }
    }
    let sdk = Sdk::open_with_transform(db, options, backend)?;
    if input
        .as_ref()
        .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
    {
        sdk.clear_active().await?;
        return Ok(sdk);
    }
    let result = match proposed {
        Ok(plan) => sdk
            .activate_keryx_poller(&plan, true)
            .await
            .map_err(io::Error::other),
        Err(e) => Err(e),
    };
    if let Err(rejected) = result {
        sdk.resume_single_keryx_poller()
            .await
            .map_err(|_| rejected)?;
        eprintln!("poller candidate rejected; resumed verified active revision");
    }
    Ok(sdk)
}
