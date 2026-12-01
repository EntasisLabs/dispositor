use chrono::Utc;
use sha2::{Digest, Sha256};
use std::{io, time::Duration};
use tokio::{
    io::AsyncReadExt,
    net::TcpStream,
    time::{Instant, timeout_at},
};

const START: u8 = 0x0b;
const END: u8 = 0x1c;
const CR: u8 = b'\r';
pub(crate) const MAX_ACK_BYTES: usize = 512;

pub(crate) fn frame(body: &str) -> Vec<u8> {
    let mut frame = Vec::with_capacity(body.len() + 3);
    frame.push(START);
    frame.extend_from_slice(body.as_bytes());
    frame.extend_from_slice(&[END, CR]);
    frame
}

pub(crate) enum WorkBudget {
    FromFrameStart(Duration),
    Absolute(Instant),
}

pub(crate) struct Frames {
    buf: [u8; 4096],
    pos: usize,
    end: usize,
}

impl Default for Frames {
    fn default() -> Self {
        Self {
            buf: [0; 4096],
            pos: 0,
            end: 0,
        }
    }
}

impl Frames {
    pub(crate) async fn next(
        &mut self,
        stream: &mut TcpStream,
        limit: usize,
        idle: Duration,
        budget: WorkBudget,
    ) -> io::Result<Option<(Vec<u8>, Instant)>> {
        let mut deadline = match budget {
            WorkBudget::Absolute(at) => Some(at),
            WorkBudget::FromFrameStart(_) => None,
        };
        let mut body = Vec::new();
        let mut in_frame = false;
        let mut need_cr = false;
        loop {
            if self.pos == self.end {
                let now = Instant::now();
                if deadline.is_some_and(|at| now >= at) {
                    return Err(io::ErrorKind::TimedOut.into());
                }
                let idle_at = now + idle;
                let read_at = deadline.map_or(idle_at, |at| at.min(idle_at));
                self.end = timeout_at(read_at, stream.read(&mut self.buf))
                    .await
                    .map_err(|_| io::ErrorKind::TimedOut)??;
                self.pos = 0;
                if self.end == 0 {
                    return if in_frame {
                        Err(io::ErrorKind::UnexpectedEof.into())
                    } else {
                        Ok(None)
                    };
                }
                if Instant::now() >= read_at {
                    return Err(io::ErrorKind::TimedOut.into());
                }
            }
            let byte = self.buf[self.pos];
            self.pos += 1;
            if !in_frame {
                if byte != START {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                in_frame = true;
                if let WorkBudget::FromFrameStart(duration) = budget {
                    deadline = Some(Instant::now() + duration);
                }
            } else if need_cr {
                if byte != CR {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                let deadline = deadline.expect("frame has deadline");
                return if Instant::now() < deadline {
                    Ok(Some((body, deadline)))
                } else {
                    Err(io::ErrorKind::TimedOut.into())
                };
            } else if byte == END {
                need_cr = true;
            } else if byte == START || body.len() == limit {
                return Err(io::ErrorKind::InvalidData.into());
            } else {
                body.push(byte);
            }
        }
    }
}

pub(crate) fn token(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'))
}

struct Header<'a> {
    message_type: &'a str,
    control: &'a str,
}

fn parse_header(text: &str) -> Option<(Header<'_>, impl Iterator<Item = &str>)> {
    // Require original-mode, CR-delimited UTF-8 messages with standard separators.
    let text = text.strip_suffix('\r')?;
    if text.bytes().any(|b| (b < b' ' && b != CR) || b == 0x7f) {
        return None;
    }
    let mut segments = text.split('\r');
    let msh = segments.next()?.strip_prefix("MSH|^~\\&|")?;
    // After stripping MSH-1 and MSH-2, the iterator starts at MSH-3.
    let mut fields = msh.split('|');
    let message_type = fields.nth(6)?;
    let control = fields.next().filter(|v| token(v))?;
    let processing_id = fields.next()?;
    let version = fields.next()?;
    if message_type.is_empty()
        || processing_id.is_empty()
        || version.is_empty()
        || fields.nth(2).is_some_and(|v| !v.is_empty())
        || fields.next().is_some_and(|v| !v.is_empty())
    {
        return None;
    }
    Some((
        Header {
            message_type,
            control,
        },
        segments,
    ))
}

fn is_ack(message_type: &str) -> bool {
    message_type.split('^').next() == Some("ACK")
}

pub(crate) fn message_control(text: &str) -> Option<&str> {
    let (header, segments) = parse_header(text)?;
    (!is_ack(header.message_type)
        && segments
            .into_iter()
            .all(|segment| !segment.is_empty() && segment.split('|').next() != Some("MSH")))
    .then_some(header.control)
}

#[derive(Clone, Copy)]
pub(crate) enum Ack {
    Accept,
    Error,
    Reject,
}

impl Ack {
    pub(crate) fn encode(self, event_key: &str, control: &str) -> Vec<u8> {
        let code = match self {
            Self::Accept => "AA",
            Self::Error => "AE",
            Self::Reject => "AR",
        };
        let id = format!("{:x}", Sha256::digest(event_key));
        let timestamp = Utc::now().format("%Y%m%d%H%M%S");
        frame(&format!(
            "MSH|^~\\&|DISPOSITOR||||{timestamp}||ACK|ack-{}|P|2.5.1\rMSA|{code}|{control}\r",
            &id[..32]
        ))
    }

    pub(crate) fn parse(text: &str, expected: &str) -> Option<Self> {
        let (header, mut segments) = parse_header(text)?;
        if !is_ack(header.message_type) {
            return None;
        }
        let mut msa = segments.next()?.strip_prefix("MSA|")?.split('|');
        let code = msa.next()?;
        if msa.next()? != expected || !segments.all(|s| s.starts_with("ERR|")) {
            return None;
        }
        match code {
            "AA" => Some(Self::Accept),
            "AE" => Some(Self::Error),
            "AR" => Some(Self::Reject),
            _ => None,
        }
    }
}
