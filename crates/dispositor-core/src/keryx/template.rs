//! Pure template previews; neither the process environment nor wall clock is read.
use super::{DateVariable, Variables};
use chrono::{DateTime, Datelike, FixedOffset, TimeDelta, Timelike, Utc};
use std::{collections::BTreeSet, fmt::Write};

pub(crate) fn offset(value: &str) -> Result<TimeDelta, &'static str> {
    if value.trim().is_empty() || value == "0" {
        return Ok(TimeDelta::zero());
    }
    let (magnitude, unit) = value
        .trim()
        .split_at_checked(value.trim().len() - 1)
        .ok_or("invalid date offset unit")?;
    let digits = magnitude.strip_prefix(['+', '-']).unwrap_or(magnitude);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid date offset magnitude");
    }
    let magnitude: i32 = digits.parse().map_err(|_| "date offset is too large")?;
    let scale = match unit {
        "y" => 365 * 86_400,
        "M" => 30 * 86_400,
        "d" => 86_400,
        "h" => 3600,
        "m" => 60,
        "s" => 1,
        _ => return Err("invalid date offset unit (expected y/M/d/h/m/s)"),
    };
    let sign = if value.trim().starts_with('-') { -1 } else { 1 };
    TimeDelta::try_seconds(i64::from(magnitude) * scale * sign).ok_or("date offset is too large")
}

/// Resolve a date against an explicit instant. Unknown zone IDs fall back to UTC
/// as in the pinned resolver. Named zones use the bundled tzdb, not host settings.
pub fn resolve_date(var: &DateVariable, at: DateTime<Utc>) -> Result<String, &'static str> {
    let time = at
        .checked_add_signed(offset(&var.offset_expression)?)
        .ok_or("date is outside the representable range")?;
    let zone = super::zones::iana_name(&var.timezone)
        .parse::<chrono_tz::Tz>()
        .unwrap_or(chrono_tz::UTC);
    let zoned = time.with_timezone(&zone).fixed_offset();
    if !((1..=9999).contains(&zoned.year())) {
        return Err("date is outside the .NET year range");
    }
    date_format(zoned, &var.format)
}

pub(crate) fn date_format(t: DateTime<FixedOffset>, format: &str) -> Result<String, &'static str> {
    if format.eq_ignore_ascii_case("unix") {
        return Ok(t.timestamp().to_string());
    }
    if format.eq_ignore_ascii_case("unix_ms") {
        return Ok(t.timestamp_millis().to_string());
    }
    let format = match format {
        "" => "MM/dd/yyyy HH:mm:ss zzz",
        "d" => "MM/dd/yyyy",
        "D" => "dddd, dd MMMM yyyy",
        "f" => "dddd, dd MMMM yyyy HH:mm",
        "F" => "dddd, dd MMMM yyyy HH:mm:ss",
        "g" => "MM/dd/yyyy HH:mm",
        "G" => "MM/dd/yyyy HH:mm:ss",
        "M" | "m" => "MMMM dd",
        "O" | "o" => "yyyy-MM-dd'T'HH:mm:ss.fffffffzzz",
        "s" => "yyyy-MM-dd'T'HH:mm:ss",
        "t" => "HH:mm",
        "T" => "HH:mm:ss",
        "Y" | "y" => "yyyy MMMM",
        "r" | "R" => {
            return date_format(t.to_utc().fixed_offset(), "ddd, dd MMM yyyy HH:mm:ss 'GMT'");
        }
        "u" => return date_format(t.to_utc().fixed_offset(), "yyyy-MM-dd HH:mm:ss'Z'"),
        f if f.chars().count() == 1 => return Err("unknown standard DateTimeOffset format"),
        f => f,
    };
    let mut out = String::new();
    let mut input = format.chars().peekable();
    while let Some(c) = input.next() {
        if c == '\\' {
            out.push(input.next().ok_or("dangling format escape")?);
            continue;
        }
        if c == '\'' || c == '"' {
            loop {
                match input.next().ok_or("unterminated format literal")? {
                    end if end == c => break,
                    '\\' => out.push(input.next().ok_or("dangling format escape")?),
                    literal => out.push(literal),
                }
            }
            continue;
        }
        let (token, n) = if c == '%' {
            let next = input.next().ok_or("dangling percent in format")?;
            if next == '%' {
                return Err("invalid percent in format");
            }
            (next, 1)
        } else {
            let mut n = 1;
            while input.next_if_eq(&c).is_some() {
                n += 1;
            }
            (c, n)
        };
        let number = match token {
            'y' if n <= 2 => Some((t.year().rem_euclid(100) as u32, n)),
            'y' => Some((t.year() as u32, n)),
            'M' if n <= 2 => Some((t.month(), n)),
            'd' if n <= 2 => Some((t.day(), n)),
            'H' => Some((t.hour(), n.min(2))),
            'h' => Some((t.hour12().1, n.min(2))),
            'm' => Some((t.minute(), n.min(2))),
            's' => Some((t.second(), n.min(2))),
            _ => None,
        };
        if let Some((v, w)) = number {
            write!(out, "{v:0w$}").unwrap();
            continue;
        }
        match token {
            'M' => out.push_str(&t.format(if n == 3 { "%b" } else { "%B" }).to_string()),
            'd' => out.push_str(&t.format(if n == 3 { "%a" } else { "%A" }).to_string()),
            't' => out.push_str(match (t.hour() < 12, n) {
                (true, 1) => "A",
                (false, 1) => "P",
                (true, _) => "AM",
                _ => "PM",
            }),
            'z' | 'K' => {
                let seconds = t.offset().local_minus_utc();
                let sign = if seconds < 0 { '-' } else { '+' };
                let minutes = seconds.unsigned_abs() / 60;
                let (h, m) = (minutes / 60, minutes % 60);
                match (token, n) {
                    ('z', 1) => write!(out, "{sign}{h}").unwrap(),
                    ('z', 2) => write!(out, "{sign}{h:02}").unwrap(),
                    _ => write!(out, "{sign}{h:02}:{m:02}").unwrap(),
                }
            }
            'f' | 'F' => {
                if n > 7 {
                    return Err("fractional date precision exceeds seven digits");
                }
                let digits = format!("{:09}", t.nanosecond());
                let mut digits = &digits[..n];
                if token == 'F' {
                    digits = digits.trim_end_matches('0');
                    if digits.is_empty() && out.ends_with('.') {
                        out.pop();
                    }
                }
                out.push_str(digits);
            }
            'g' => out.push_str("A.D."),
            _ => out.extend(std::iter::repeat_n(token, n)),
        }
    }
    Ok(out)
}

/// A URL template and the names intentionally left for later bindings.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct RenderedTemplate {
    pub text: String,
    pub unresolved: BTreeSet<String>,
}

/// Normalize `{key}` and preview-style `{{key}}` into the same lookup. Shell
/// `${NAME}` references are a separate namespace, passed through unchanged.
fn substitute(s: &str, mut lookup: impl FnMut(&str, &str) -> String) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(open) = rest.find('{') {
        let head = &rest[..open];
        out.push_str(head);
        let shell = head.ends_with('$');
        rest = &rest[open..];
        let (prefix, suffix) = if !shell && rest.starts_with("{{") {
            (2, "}}")
        } else {
            (1, "}")
        };
        let Some(end) = rest[prefix..].find(suffix).map(|n| n + prefix) else {
            if prefix == 2 {
                out.push('{');
                rest = &rest[1..];
                continue;
            }
            break;
        };
        let key = &rest[prefix..end];
        let raw = &rest[..end + suffix.len()];
        if shell || key.is_empty() || key.contains(['{', '}']) {
            out.push_str(raw);
        } else {
            out.push_str(&lookup(key, raw));
        }
        rest = &rest[end + suffix.len()..];
    }
    out.push_str(rest);
    out
}

/// Dates have precedence over static values. Pagination slots and ${ENV} are
/// never resolved by this pass. Static values may themselves reference keys;
/// cycles, missing keys, and unevaluated dates remain symbolic.
pub(crate) fn render(
    text: &str,
    vars: &Variables,
    dates: &BTreeSet<String>,
    resolved: &Variables,
    deferred: &BTreeSet<String>,
) -> Result<RenderedTemplate, &'static str> {
    struct Renderer<'a> {
        vars: &'a Variables,
        dates: &'a BTreeSet<String>,
        resolved: &'a Variables,
        deferred: &'a BTreeSet<String>,
        unresolved: BTreeSet<String>,
        active: BTreeSet<String>,
        budget: usize,
        exceeded: bool,
    }
    impl Renderer<'_> {
        fn expand(&mut self, text: &str) -> String {
            if self.active.len() > 64 || self.budget < text.len() {
                self.exceeded = true;
                return String::new();
            }
            self.budget -= text.len();
            substitute(text, |key, raw| {
                let name = super::fold(key);
                if !self.deferred.contains(&name) {
                    if let Some(value) = self.resolved.get(&name) {
                        if self.budget < value.len() {
                            self.exceeded = true;
                            return String::new();
                        }
                        self.budget -= value.len();
                        return value.clone();
                    }
                    if !self.dates.contains(&name)
                        && let Some(value) = self.vars.get(&name)
                        && self.active.insert(name.clone())
                    {
                        let result = self.expand(value);
                        self.active.remove(&name);
                        return result;
                    }
                }
                self.unresolved.insert(name);
                raw.to_owned()
            })
        }
    }
    let mut r = Renderer {
        vars,
        dates,
        resolved,
        deferred,
        unresolved: BTreeSet::new(),
        active: BTreeSet::new(),
        budget: 1024 * 1024,
        exceeded: false,
    };
    let text = r.expand(text);
    if r.exceeded {
        return Err("template expansion exceeds preview limits");
    }
    Ok(RenderedTemplate {
        text,
        unresolved: r.unresolved,
    })
}
