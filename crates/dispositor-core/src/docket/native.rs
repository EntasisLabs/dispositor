//! Revision-pinned, non-secret native transport profiles for the loopback host.
use super::{http_forwarding::Retry, valid_id};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, net::SocketAddr};

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(tag = "profile", rename_all = "snake_case", deny_unknown_fields)]
pub enum Receiver {
    Grpc {
        listen: SocketAddr,
    },
    Mllp {
        listen: SocketAddr,
        peer_ip: std::net::IpAddr,
        peer_id: String,
    },
    Rabbitmq {
        broker: Broker,
        queue: String,
        namespace: String,
        prefetch: u16,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(tag = "profile", rename_all = "snake_case", deny_unknown_fields)]
pub enum Target {
    Grpc {
        address: SocketAddr,
    },
    Mllp {
        address: SocketAddr,
    },
    Rabbitmq {
        broker: Broker,
        exchange: String,
        routing_key: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Broker {
    pub address: SocketAddr,
    pub vhost: String,
    pub credential_ref: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    pub target: Target,
    pub timeout_seconds: u32,
    pub retry: Option<Retry>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Transports {
    pub receiver: Option<Receiver>,
    pub destinations: BTreeMap<String, Delivery>,
}
impl Transports {
    pub fn is_empty(&self) -> bool {
        self.receiver.is_none() && self.destinations.is_empty()
    }
}

fn local(addr: SocketAddr) -> bool {
    addr.ip().is_loopback() && addr.port() != 0
}
fn route(value: &str) -> bool {
    value.len() <= 255 && !value.chars().any(char::is_control)
}
impl Broker {
    fn valid(&self) -> bool {
        local(self.address)
            && !self.vhost.is_empty()
            && !matches!(self.vhost.as_str(), "." | "..")
            && route(&self.vhost)
            && valid_id(&self.credential_ref)
    }
}
impl Receiver {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Grpc { .. } => "grpc",
            Self::Mllp { .. } => "tcp",
            Self::Rabbitmq { .. } => "rabbitmq",
        }
    }
    pub fn listen(&self) -> Option<SocketAddr> {
        match self {
            Self::Grpc { listen } | Self::Mllp { listen, .. } => Some(*listen),
            Self::Rabbitmq { .. } => None,
        }
    }
    pub(crate) fn valid(&self) -> bool {
        match self {
            Self::Grpc { listen } => local(*listen),
            Self::Mllp {
                listen,
                peer_ip,
                peer_id,
            } => {
                local(*listen)
                    && peer_ip.is_loopback()
                    && peer_ip.is_ipv4() == listen.is_ipv4()
                    && (1..=64).contains(&peer_id.len())
                    && peer_id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            }
            Self::Rabbitmq {
                broker,
                queue,
                namespace,
                prefetch,
            } => {
                broker.valid()
                    && !queue.is_empty()
                    && route(queue)
                    && valid_id(namespace)
                    && (1..=32).contains(prefetch)
            }
        }
    }
}
impl Target {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Grpc { .. } => "grpc",
            Self::Mllp { .. } => "tcp",
            Self::Rabbitmq { .. } => "rabbitmq",
        }
    }
    pub(crate) fn valid(&self) -> bool {
        match self {
            Self::Grpc { address } | Self::Mllp { address } => local(*address),
            Self::Rabbitmq {
                broker,
                exchange,
                routing_key,
            } => broker.valid() && route(exchange) && route(routing_key),
        }
    }
}
impl Delivery {
    pub(crate) fn valid(&self) -> bool {
        self.target.valid()
            && (1..=5).contains(&self.timeout_seconds)
            && self
                .retry
                .as_ref()
                .is_none_or(|retry| retry.validate().is_ok())
    }
}
