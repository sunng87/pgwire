//! PROXY protocol header data types.
//!
//! Parsed by `pgwire::tokio::ensure_proxy_protocol` (feature `server-api`) and
//! available to handlers through [`ClientInfo`]. Plain data with no
//! dependencies, so `pgwire::api` compiles without `server-api`.

#[cfg(doc)]
use crate::api::ClientInfo;

use std::fmt;
use std::net::SocketAddr;

use bytes::Bytes;

/// The PROXY protocol version used by the proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProxyVersion {
    /// The human-readable, line-based format.
    V1,
    /// The binary format.
    V2,
}

/// Whether the proxy relayed a client connection or connected on its own behalf.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProxyCommand {
    /// The proxy's own connection (e.g. a health check); carries no addresses.
    Local,
    /// The connection was relayed on behalf of a client.
    Proxy,
}

/// A version 2 TLV. Types not named here are preserved as-is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyTlv {
    /// The TLV type: one of the associated constants, or an application specific value.
    pub kind: u8,
    /// The raw TLV value.
    pub value: Bytes,
}

impl ProxyTlv {
    /// The ALPN protocol list negotiated between the client and the proxy (RFC 7301).
    pub const ALPN: u8 = 0x01;
    /// The host name the client connected to: its TLS SNI extension when TLS was used.
    pub const AUTHORITY: u8 = 0x02;
    /// The CRC32c checksum of the whole header.
    pub const CRC32C: u8 = 0x03;
    /// No-op, used for padding and alignment.
    pub const NOOP: u8 = 0x04;
    /// An opaque identifier that uniquely identifies the connection at the proxy.
    pub const UNIQUE_ID: u8 = 0x05;
    /// TLS information about the client-to-proxy connection, carrying nested sub-TLVs.
    pub const SSL: u8 = 0x20;
    /// The name of the Linux network namespace the client connection belongs to.
    pub const NETNS: u8 = 0x30;

    /// The value as UTF-8, for text TLVs such as [`Self::AUTHORITY`].
    pub fn as_str(&self) -> Option<&str> {
        std::str::from_utf8(&self.value).ok()
    }
}

/// A parsed PROXY protocol header. See [`ClientInfo::proxy_header`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyHeader {
    /// The protocol version used by the proxy.
    pub version: ProxyVersion,
    /// Whether the proxy relayed a client connection or connected on its own behalf.
    pub command: ProxyCommand,
    /// Client address from the header; `None` for `UNKNOWN`, `LOCAL` and
    /// unspecified or unsupported address families.
    pub client: Option<SocketAddr>,
    /// The address the client connected to, if the header carries one.
    pub destination: Option<SocketAddr>,
    /// Version 2 TLVs in wire order. Empty for version 1 and for `LOCAL` commands.
    pub tlvs: Vec<ProxyTlv>,
}

impl ProxyHeader {
    /// Returns the value of the first TLV with the given [`ProxyTlv`] type, if any.
    pub fn tlv_value(&self, kind: u8) -> Option<&[u8]> {
        self.tlvs
            .iter()
            .find(|tlv| tlv.kind == kind)
            .map(|tlv| tlv.value.as_ref())
    }

    /// Returns all TLVs with the given [`ProxyTlv`] type, in wire order.
    pub fn find_tlvs(&self, kind: u8) -> impl Iterator<Item = &ProxyTlv> {
        self.tlvs.iter().filter(move |tlv| tlv.kind == kind)
    }
}

impl fmt::Display for ProxyHeader {
    /// For logs, e.g. `PROXY v2 client=10.0.0.1:42292 destination=192.168.30.30:5433 tlvs=2`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let version = match self.version {
            ProxyVersion::V1 => 1,
            ProxyVersion::V2 => 2,
        };
        write!(f, "PROXY v{version} ")?;

        match self.command {
            ProxyCommand::Local => write!(f, "LOCAL"),
            ProxyCommand::Proxy => {
                match self.client {
                    Some(client) => write!(f, "client={client}"),
                    None => write!(f, "client=unknown"),
                }?;
                if let Some(destination) = self.destination {
                    write!(f, " destination={destination}")?;
                }
                if self.version == ProxyVersion::V2 {
                    write!(f, " tlvs={}", self.tlvs.len())?;
                }
                Ok(())
            }
        }
    }
}
