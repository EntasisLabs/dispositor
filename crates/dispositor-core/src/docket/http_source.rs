//! Revision-pinned HTTP source policy for the compiled (not legacy M1) poller.
use super::http_forwarding::Authentication;
use chrono::{DateTime, Datelike, Offset, SecondsFormat, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HttpSourcePolicy {
    pub timeout_seconds: u32,
    pub authentication: Option<Authentication>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pagination: Option<Pagination>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub date_window: Option<DateWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enrichment: Option<Enrichment>,
}

/// One optional child GET per item. The guest supplies only its `id` query value.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Enrichment {
    pub url: String,
    #[serde(default = "child_timeout")]
    pub timeout_seconds: u32,
    pub authentication: Option<Authentication>,
}

fn child_timeout() -> u32 {
    10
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

const MAX_WINDOW_SECONDS: i64 = 30 * 24 * 60 * 60;
const INVALID_WINDOW: &str = "date window must be ordered, whole-second instants in years 1970..=9999 and at most 30 elapsed days";

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DateWindow {
    pub lookback_seconds: u32,
    #[serde(default = "utc")]
    pub timezone: String,
    #[serde(default)]
    pub format: WindowFormat,
}

fn utc() -> String {
    "UTC".into()
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WindowFormat {
    #[default]
    Rfc3339,
    Unix,
    UnixMs,
}

/// Checkpoint binds the exact query values, not a template or a mutable clock.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BoundWindow {
    from: DateTime<Utc>,
    until: DateTime<Utc>,
    from_query: String,
    until_query: String,
}

impl DateWindow {
    pub(crate) fn validate(&self) -> Result<(), &'static str> {
        if !(1..=MAX_WINDOW_SECONDS as u32).contains(&self.lookback_seconds) {
            return Err("scheduler.date_window.lookback_seconds: expected 1..=2592000");
        }
        if self.zone().is_none() {
            return Err("scheduler.date_window.timezone: expected a supported IANA zone");
        }
        if self.format != WindowFormat::Rfc3339 && self.timezone != "UTC" {
            return Err("scheduler.date_window.timezone: unix formats require UTC");
        }
        Ok(())
    }

    fn zone(&self) -> Option<chrono_tz::Tz> {
        (self.timezone.len() <= 64)
            .then(|| self.timezone.parse().ok())
            .flatten()
    }

    pub fn lookback(&self, at: DateTime<Utc>) -> Result<BoundWindow, &'static str> {
        let until = DateTime::from_timestamp_secs(at.timestamp()).ok_or(INVALID_WINDOW)?;
        let from = until
            .checked_sub_signed(chrono::TimeDelta::seconds(self.lookback_seconds.into()))
            .ok_or(INVALID_WINDOW)?;
        self.bind(from, until)
    }

    pub fn bind(
        &self,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<BoundWindow, &'static str> {
        self.validate()?;
        if [from, until]
            .iter()
            .any(|t| !(1970..=9999).contains(&t.year()) || t.timestamp_subsec_nanos() != 0)
            || !(1..=MAX_WINDOW_SECONDS).contains(&(until - from).num_seconds())
        {
            return Err(INVALID_WINDOW);
        }
        let zone = self.zone().ok_or("invalid date window timezone")?;
        let render = |time: DateTime<Utc>| match self.format {
            WindowFormat::Unix => Ok(time.timestamp().to_string()),
            WindowFormat::UnixMs => Ok(time.timestamp_millis().to_string()),
            WindowFormat::Rfc3339 => {
                let local = time.with_timezone(&zone);
                if local.offset().fix().local_minus_utc() % 60 != 0
                    || !(1..=9999).contains(&local.year())
                {
                    return Err("date window timezone offset is not representable in RFC3339");
                }
                Ok(local.to_rfc3339_opts(SecondsFormat::Secs, true))
            }
        };
        Ok(BoundWindow {
            from,
            until,
            from_query: render(from)?,
            until_query: render(until)?,
        })
    }

    pub fn accepts(&self, window: &BoundWindow) -> bool {
        self.bind(window.from, window.until).as_ref() == Ok(window)
    }
}

impl BoundWindow {
    pub fn append_query(&self, url: &mut url::Url) {
        url.query_pairs_mut()
            .append_pair("from", &self.from_query)
            .append_pair("until", &self.until_query);
    }
}

#[cfg(test)]
mod date_window_tests {
    use super::*;

    #[test]
    fn p08_unix_formats_and_positive_offset_encoding() {
        let time = "2026-01-01T00:00:00Z".parse().unwrap();
        for (timezone, format, expected) in [
            (
                "UTC",
                WindowFormat::Unix,
                "from=1767225599&until=1767225600",
            ),
            (
                "UTC",
                WindowFormat::UnixMs,
                "from=1767225599000&until=1767225600000",
            ),
            (
                "Asia/Kolkata",
                WindowFormat::Rfc3339,
                "from=2026-01-01T05%3A29%3A59%2B05%3A30&until=2026-01-01T05%3A30%3A00%2B05%3A30",
            ),
        ] {
            let window = DateWindow {
                lookback_seconds: 1,
                timezone: timezone.into(),
                format,
            }
            .lookback(time)
            .unwrap();
            let mut url = url::Url::parse("http://127.0.0.1/").unwrap();
            window.append_query(&mut url);
            assert_eq!(url.query(), Some(expected));
        }
    }
}
