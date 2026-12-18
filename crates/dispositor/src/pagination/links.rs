//! Bounded Link subset. Parse link-values without splitting inside URI
//! references or quoted parameters. Only the single unanchored next relation
//! may influence request construction.
use super::{INVALID, MAX_CONTINUATION, Result};
use reqwest::{
    Url,
    header::{HeaderMap, LINK},
};
use std::collections::HashSet;

const MAX_HEADER_BYTES: usize = 8192;
const MAX_LINK_VALUES: usize = 32;

pub(super) fn next(headers: &HeaderMap) -> Result<Option<&str>> {
    let (mut total, mut count, mut next) = (0, 0, None);
    for field in headers.get_all(LINK) {
        total += field.as_bytes().len();
        if total > MAX_HEADER_BYTES {
            return Err(INVALID);
        }
        let mut rest = trim(field.to_str().map_err(|_| INVALID)?);
        loop {
            count += 1;
            if count > MAX_LINK_VALUES {
                return Err(INVALID);
            }
            let (target, tail) = rest
                .strip_prefix('<')
                .and_then(|s| s.split_once('>'))
                .ok_or(INVALID)?;
            if target.contains('<')
                || target
                    .bytes()
                    .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
            {
                return Err(INVALID);
            }
            rest = trim(tail);
            let mut rel = None;
            let mut anchor = false;
            while let Some(params) = rest.strip_prefix(';') {
                let (name, tail) = token(trim(params))?;
                let (value, tail) = parameter(trim(trim(tail).strip_prefix('=').ok_or(INVALID)?))?;
                rest = trim(tail);
                if name.eq_ignore_ascii_case("rel") {
                    if rel.replace(value).is_some() {
                        return Err(INVALID);
                    }
                } else if name.eq_ignore_ascii_case("anchor") {
                    anchor = true;
                }
            }
            let rel = rel.ok_or(INVALID)?;
            let mut relations = rel.split_ascii_whitespace();
            if rel.contains(['\\', '\t']) || relations.clone().next().is_none() {
                return Err(INVALID);
            }
            let next_count = relations
                .by_ref()
                .filter(|r| r.eq_ignore_ascii_case("next"))
                .count();
            if next_count > 0
                && (next_count != 1
                    || anchor
                    || target.is_empty()
                    || next.replace(target).is_some())
            {
                return Err(INVALID);
            }
            if rest.is_empty() {
                break;
            }
            rest = trim(rest.strip_prefix(',').ok_or(INVALID)?);
        }
    }
    Ok(next)
}

fn trim(s: &str) -> &str {
    s.trim_start_matches([' ', '\t'])
}

fn token(s: &str) -> Result<(&str, &str)> {
    let end = s
        .bytes()
        .take_while(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(b))
        .count();
    if end == 0 {
        return Err(INVALID);
    }
    Ok(s.split_at(end))
}

fn parameter(s: &str) -> Result<(&str, &str)> {
    let Some(value) = s.strip_prefix('"') else {
        return token(s);
    };
    let mut escaped = false;
    for (i, b) in value.bytes().enumerate() {
        if b.is_ascii_control() {
            return Err(INVALID);
        }
        if escaped {
            escaped = false;
        } else if b == b'\\' {
            escaped = true;
        } else if b == b'"' {
            return Ok((&value[..i], &value[i + 1..]));
        }
    }
    Err(INVALID)
}

pub(super) fn scoped(base: &Url, current: &Url, raw: &str) -> Result<Url> {
    if raw.is_empty()
        || raw.len() > MAX_CONTINUATION
        || !raw.is_ascii()
        || raw
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b.is_ascii_control() || b"\\#<>\"{}".contains(&b))
        || raw.starts_with("//")
        || !valid_escapes(raw)
    {
        return Err(INVALID);
    }
    if let Some(absolute) = raw
        .strip_prefix("http://")
        .or_else(|| raw.strip_prefix("https://"))
    {
        // Reject host aliases, userinfo (even empty) and invalid ports before
        // the WHATWG parser can normalize them into a trusted origin.
        let authority = absolute.split(['/', '?']).next().ok_or(INVALID)?;
        let host = base.host_str().ok_or(INVALID)?;
        let suffix = authority.strip_prefix(host).ok_or(INVALID)?;
        if !suffix.is_empty()
            && !suffix.strip_prefix(':').is_some_and(|port| {
                !port.is_empty()
                    && port.bytes().all(|b| b.is_ascii_digit())
                    && port.parse::<u16>().is_ok_and(|p| p != 0)
            })
        {
            return Err(INVALID);
        }
    } else if raw
        .split(['/', '?'])
        .next()
        .is_some_and(|part| part.contains(':'))
    {
        return Err(INVALID);
    }
    let resolved = current.join(raw).map_err(|_| INVALID)?;
    if resolved.origin() != base.origin()
        || resolved.path() != base.path()
        || resolved.fragment().is_some()
        || !resolved.username().is_empty()
        || resolved.password().is_some()
        || resolved.as_str().len() > MAX_CONTINUATION
    {
        return Err(INVALID);
    }
    if let Some(query) = resolved.query() {
        let mut names = HashSet::new();
        // A query is a bounded map with explicit values. Do not silently
        // collapse repeated names, empty components or invalid UTF-8.
        if query.split('&').any(|pair| !pair.contains('='))
            || resolved.query_pairs().any(|(name, value)| {
                name.is_empty()
                    || name.contains('\u{fffd}')
                    || value.contains('\u{fffd}')
                    || name.chars().chain(value.chars()).any(char::is_control)
                    || !names.insert(name)
            })
        {
            return Err(INVALID);
        }
    }
    Ok(resolved)
}

fn valid_escapes(s: &str) -> bool {
    let mut bytes = s.bytes();
    while let Some(b) = bytes.next() {
        if b == b'%'
            && !(bytes.next().is_some_and(|b| b.is_ascii_hexdigit())
                && bytes.next().is_some_and(|b| b.is_ascii_hexdigit()))
        {
            return false;
        }
    }
    true
}
