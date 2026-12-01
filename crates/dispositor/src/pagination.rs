//! Compiled source pagination. Validate the checkpoint before authorizing a
//! request and the entire response before staging any child.
use crate::execution::Record;
use dispositor_core::docket::http_source::{OffsetMode, Pagination, offset_path};
use reqwest::{Url, header::HeaderMap};

mod links;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

pub(crate) const INVALID: &str = "invalid or ambiguous poll continuation";
type Result<T> = std::result::Result<T, &'static str>;

const MAX_CONTINUATION: usize = 2048;
const MAX_TARGET: usize = 8192;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Checkpoint {
    next: Next,
    visited: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Next {
    Cursor(String),
    Link(String),
}

pub(crate) enum Advance {
    Stop,
    Offset,
    Dynamic(Checkpoint),
}

fn fingerprint(url: &Url) -> String {
    // This contract admits only unique query names for Link. Compare decoded
    // pairs so parameter reordering and escape variants cannot bypass cycles.
    let mut pairs: Vec<_> = url.query_pairs().collect();
    pairs.sort_unstable();
    let pairs = serde_json::to_string(&pairs).expect("string pairs");
    crate::sdk::key(&[
        "poll-target",
        url.as_str().split('?').next().expect("URL path"),
        &pairs,
    ])
}

fn valid_digest(s: &str) -> bool {
    s.strip_prefix("dsp-").is_some_and(|h| {
        h.len() == 64
            && h.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

fn valid_cursor(s: &str) -> bool {
    !s.trim().is_empty() && s.len() <= MAX_CONTINUATION && !s.chars().any(char::is_control)
}

pub(crate) fn target(
    strategy: &Pagination,
    base: &str,
    page: u32,
    checkpoint: Option<&Checkpoint>,
) -> Result<Url> {
    let (next, visited) = match (checkpoint, page) {
        (None, _) if page == 0 || matches!(strategy, Pagination::OffsetLimit { .. }) => {
            (None, &[][..])
        }
        (Some(checkpoint), 1..)
            if checkpoint.visited.len() == page as usize
                && page < 100
                && checkpoint.visited.iter().all(|s| valid_digest(s))
                && checkpoint.visited.iter().collect::<HashSet<_>>().len()
                    == checkpoint.visited.len() =>
        {
            (Some(&checkpoint.next), checkpoint.visited.as_slice())
        }
        _ => return Err(INVALID),
    };
    let url = request_url(strategy, base, page, next)?;
    if visited.contains(&fingerprint(&url)) {
        return Err(INVALID);
    }
    Ok(url)
}

fn request_url(strategy: &Pagination, base: &str, page: u32, next: Option<&Next>) -> Result<Url> {
    match (strategy, next) {
        (Pagination::Cursor { size, .. } | Pagination::LinkHeader { size }, None) if page == 0 => {
            let mut url = Url::parse(base).map_err(|_| INVALID)?;
            url.query_pairs_mut().append_pair("size", &size.to_string());
            Ok(url)
        }
        (Pagination::Cursor { .. }, Some(Next::Cursor(cursor))) if valid_cursor(cursor) => {
            let mut url = Url::parse(base).map_err(|_| INVALID)?;
            url.query_pairs_mut().append_pair("cursor", cursor);
            if url.as_str().len() > MAX_TARGET {
                return Err(INVALID);
            }
            Ok(url)
        }
        (Pagination::LinkHeader { .. }, Some(Next::Link(link))) => {
            let base = Url::parse(base).map_err(|_| INVALID)?;
            let url = links::scoped(&base, &base, link)?;
            if url.as_str() != link {
                return Err(INVALID);
            }
            Ok(url)
        }
        (&Pagination::OffsetLimit { size, mode, path }, None) => {
            let position = mode.position(page, size).ok_or(INVALID)?;
            if path {
                Url::parse(&offset_path(base, mode, position, size).ok_or(INVALID)?)
                    .map_err(|_| INVALID)
            } else {
                let mut url = Url::parse(base).map_err(|_| INVALID)?;
                let (name, size_name) = mode.names();
                url.query_pairs_mut()
                    .append_pair(name, &position.to_string())
                    .append_pair(size_name, &size.to_string());
                Ok(url)
            }
        }
        _ => Err(INVALID),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OffsetResponse {
    records: Vec<Record>,
    offset: u32,
    size: u32,
    total: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NumberedResponse {
    records: Vec<Record>,
    page: u32,
    size: u32,
    total_pages: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FlatCursor {
    records: Vec<Record>,
    #[serde(default)]
    next: Option<String>,
    #[serde(default, deserialize_with = "nonnull")]
    has_more: Option<bool>,
    #[serde(default, deserialize_with = "nonnull")]
    size: Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NestedCursor {
    records: Vec<Record>,
    #[serde(default, deserialize_with = "nonnull")]
    paging: Option<CursorPaging>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorPaging {
    #[serde(default)]
    next: Option<String>,
    #[serde(default, deserialize_with = "nonnull")]
    has_more: Option<bool>,
    #[serde(default, deserialize_with = "nonnull")]
    size: Option<u32>,
}

fn nonnull<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

pub(crate) struct Current<'a> {
    pub base: &'a str,
    pub page: u32,
    pub url: &'a Url,
    pub checkpoint: Option<&'a Checkpoint>,
    pub headers: &'a HeaderMap,
}

impl Current<'_> {
    fn advance(&self, strategy: &Pagination, next: Next) -> Result<Advance> {
        let url = request_url(strategy, self.base, self.page + 1, Some(&next))?;
        let mut visited = self
            .checkpoint
            .map_or_else(Vec::new, |cp| cp.visited.clone());
        visited.push(fingerprint(self.url));
        if visited.contains(&fingerprint(&url)) {
            return Err(INVALID);
        }
        Ok(Advance::Dynamic(Checkpoint { next, visited }))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LinkResponse {
    records: Vec<Record>,
}

pub(crate) fn decode(
    strategy: &Pagination,
    current: Current<'_>,
    bytes: &[u8],
) -> Result<(Vec<Record>, Advance)> {
    let page = current.page;
    if !matches!(strategy, Pagination::LinkHeader { .. }) && links::next(current.headers)?.is_some()
    {
        return Err(INVALID);
    }
    match *strategy {
        Pagination::OffsetLimit { size, mode, .. } => {
            let position = mode.position(page, size).ok_or(INVALID)?;
            let (records, more) = match mode {
                OffsetMode::Offset => {
                    let r: OffsetResponse = serde_json::from_slice(bytes).map_err(|_| INVALID)?;
                    let end = position.checked_add(size).ok_or(INVALID)?;
                    if r.offset != position
                        || r.size != size
                        || position > r.total
                        || (page != 0 && position == r.total)
                        || r.records.len() > (r.total - position) as usize
                    {
                        return Err(INVALID);
                    }
                    (r.records, end < r.total)
                }
                OffsetMode::PageZero | OffsetMode::PageOne => {
                    let r: NumberedResponse = serde_json::from_slice(bytes).map_err(|_| INVALID)?;
                    if r.page != position
                        || r.size != size
                        || (page >= r.total_pages && (page != 0 || !r.records.is_empty()))
                    {
                        return Err(INVALID);
                    }
                    (
                        r.records,
                        page.checked_add(1).ok_or(INVALID)? < r.total_pages,
                    )
                }
            };
            if records.len() > size as usize {
                return Err(INVALID);
            }
            Ok((records, if more { Advance::Offset } else { Advance::Stop }))
        }
        Pagination::LinkHeader { size } => {
            let r: LinkResponse = serde_json::from_slice(bytes).map_err(|_| INVALID)?;
            if r.records.len() > size as usize {
                return Err(INVALID);
            }
            let advance = match links::next(current.headers)? {
                Some(raw) => {
                    let base = Url::parse(current.base).map_err(|_| INVALID)?;
                    let target = links::scoped(&base, current.url, raw)?;
                    current.advance(strategy, Next::Link(target.to_string()))?
                }
                None => Advance::Stop,
            };
            Ok((r.records, advance))
        }
        Pagination::Cursor { size, nested } => {
            let (records, next, has_more, reported_size) = if nested {
                let r: NestedCursor = serde_json::from_slice(bytes).map_err(|_| INVALID)?;
                let (next, more, size) = r
                    .paging
                    .map_or((None, None, None), |p| (p.next, p.has_more, p.size));
                (r.records, next, more, size)
            } else {
                let r: FlatCursor = serde_json::from_slice(bytes).map_err(|_| INVALID)?;
                (r.records, r.next, r.has_more, r.size)
            };
            if next.as_deref().is_some_and(|s| !valid_cursor(s))
                || has_more.is_some_and(|flag| flag != next.is_some())
                || reported_size.is_some_and(|n| n != size)
                || records.len() > size as usize
            {
                return Err(INVALID);
            }
            let advance = match next {
                Some(token) => current.advance(strategy, Next::Cursor(token))?,
                None => Advance::Stop,
            };
            Ok((records, advance))
        }
    }
}
