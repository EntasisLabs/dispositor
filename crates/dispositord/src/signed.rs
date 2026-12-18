//! Signed HTTP ingress behind an operator-controlled HTTPS terminator.
use axum::http::HeaderMap;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::Read,
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

const MAX_AGE: u64 = 300;
const MAX_FUTURE: u64 = 30;

fn unique<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn secret(tenant: &str, integration: &str) -> Option<[u8; 32]> {
    let scope = serde_json::to_vec(&[tenant, integration]).ok()?;
    let name = format!("DISPOSITOR_SIGNED_FILE_{:X}", Sha256::digest(scope));
    let path = std::env::var_os(name)?;
    if !Path::new(&path).is_absolute() {
        return None;
    }
    // Operator controls the directory and all writers. Inspect the same open file
    // used for the bounded read, including during atomic replacement.
    let file = File::open(path).ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() || metadata.len() != 32 {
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
    file.take(33).read_to_end(&mut bytes).ok()?;
    bytes.try_into().ok()
}

fn timestamp(headers: &HeaderMap) -> Option<(u64, &str)> {
    let raw = unique(headers, "x-dispositor-timestamp")?;
    if raw.len() > 20 {
        return None;
    }
    let value: u64 = raw.parse().ok()?;
    (value.to_string() == raw).then_some((value, raw))
}

/// Only canonical unescaped route components, with no query or alternate path.
pub(super) fn route(tenant: &str, integration: &str, path: &str) -> bool {
    [tenant, integration].iter().all(|s| {
        !s.is_empty()
            && s.len() <= 256
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    }) && path == format!("/webhooks/{tenant}/{integration}")
}

pub(super) fn authenticate(
    headers: &HeaderMap,
    tenant: &str,
    integration: &str,
    event_key: &str,
    body: &[u8],
) -> Option<()> {
    let (signed_at, raw) = timestamp(headers)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
    if signed_at > now.saturating_add(MAX_FUTURE) || now.saturating_sub(signed_at) > MAX_AGE {
        return None;
    }
    let signature = unique(headers, "x-dispositor-signature")?.strip_prefix("v1=")?;
    if signature.len() != 64
        || !signature
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let mut tag = [0u8; 32];
    for (i, slot) in tag.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&signature[2 * i..2 * i + 2], 16).ok()?;
    }
    let secret = secret(tenant, integration)?;
    let mut mac = Hmac::<Sha256>::new_from_slice(&secret).ok()?;
    // All fields preceding the body exclude LF. The last field is exact raw bytes.
    mac.update(
        format!(
            "dispositor-webhook-v1\nPOST\n/webhooks/{tenant}/{integration}\n{raw}\n{event_key}\n"
        )
        .as_bytes(),
    );
    mac.update(body);
    mac.verify_slice(&tag).ok()
}
