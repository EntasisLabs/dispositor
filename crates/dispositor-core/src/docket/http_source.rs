//! Revision-pinned HTTP source policy for the compiled (not legacy M1) poller.
use super::http_forwarding::Authentication;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HttpSourcePolicy {
    pub timeout_seconds: u32,
    pub authentication: Option<Authentication>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pagination: Option<Pagination>,
}

/// An executable subset, not arbitrary upstream strategy option bags.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "strategy", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Pagination {
    OffsetLimit {
        size: u32,
        mode: OffsetMode,
        path: bool,
    },
    LinkHeader {
        size: u32,
    },
    Cursor {
        size: u32,
        nested: bool,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum OffsetMode {
    Offset,
    PageZero,
    PageOne,
}

impl OffsetMode {
    pub fn position(self, page: u32, size: u32) -> Option<u32> {
        match self {
            Self::Offset => page.checked_mul(size),
            Self::PageZero => Some(page),
            Self::PageOne => page.checked_add(1),
        }
    }

    pub fn names(self) -> (&'static str, &'static str) {
        match self {
            Self::Offset => ("offset", "limit"),
            _ => ("page", "size"),
        }
    }
}

/// Expand only complete numeric path segments, never authority or query slots.
pub fn offset_path(base: &str, mode: OffsetMode, position: u32, size: u32) -> Option<String> {
    let (name, size_name) = mode.names();
    let (slot, size_slot) = (format!("{{{name}}}"), format!("{{{size_name}}}"));
    let (authority, path) = base.strip_prefix("http://")?.split_once('/')?;
    if path.contains(['?', '#']) || authority.contains(['{', '}']) {
        return None;
    }
    let mut url = format!("http://{authority}");
    let mut counts = (0, 0);
    for segment in path.split('/') {
        url.push('/');
        if segment == slot {
            counts.0 += 1;
            url.push_str(&position.to_string());
        } else if segment == size_slot {
            counts.1 += 1;
            url.push_str(&size.to_string());
        } else {
            url.push_str(segment);
        }
    }
    (counts == (1, 1)).then_some(url)
}
