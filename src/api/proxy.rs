//! Data types describing a PROXY protocol header.
//!
//! The [PROXY protocol](http://www.haproxy.org/download/3.1/doc/proxy-protocol.txt)
//! lets a layer-4 proxy (HAProxy, nginx `stream`, a cloud load balancer, ...)
//! hand the original client address to the server. On the server side the
//! header is read and validated by `pgwire::tokio::ensure_proxy_protocol`
//! (feature `server-api`) before the connection is processed, and the result is
//! then available through [`ClientInfo`]:
//!
//! - [`ClientInfo::socket_addr`] reports the client address advertised in the
//!   header,
//! - [`ClientInfo::proxy_socket_addr`] reports the proxy's address,
//! - [`ClientInfo::proxy_header`] returns the complete header, including
//!   version 2 TLVs.
//!
//! The types in this module are plain data without dependencies, so they exist
//! whenever `pgwire::api` does; the protocol implementation lives in
//! `pgwire::tokio`.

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
    /// The proxy opened the connection itself (typically a health check). The
    /// real connection endpoints apply and the header carries no addresses.
    Local,
    /// The connection was relayed on behalf of a client.
    Proxy,
}

/// A Type-Length-Value (TLV) extension from a version 2 header.
///
/// Only the types defined by the specification are named here. Unknown types
/// (application-specific `0xE0..=0xEF`, experimental `0xF0..=0xF7`, reserved
/// `0xF8..=0xFF`) are preserved in [`ProxyTlv::kind`] and [`ProxyTlv::value`].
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

    /// Returns the value as a string for text-valued TLVs such as
    /// [`Self::AUTHORITY`], [`Self::ALPN`] and [`Self::NETNS`], or `None` if it
    /// is not valid UTF-8.
    pub fn as_str(&self) -> Option<&str> {
        std::str::from_utf8(&self.value).ok()
    }
}

/// A parsed PROXY protocol header, version 1 or 2.
///
/// Created by `pgwire::tokio::ensure_proxy_protocol` and available to handlers
/// through [`ClientInfo::proxy_header`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyHeader {
    /// The protocol version used by the proxy.
    pub version: ProxyVersion,
    /// Whether the proxy relayed a client connection or connected on its own behalf.
    pub command: ProxyCommand,
    /// The client address advertised by the proxy, if the header carries one.
    ///
    /// This is `None` when the proxy could not or did not report it: a version 1
    /// `UNKNOWN` header, a version 2 `LOCAL` command, or an unspecified or
    /// unsupported address family. The real connection endpoints apply then.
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
    /// Renders the header for logs, for example
    /// `PROXY v2 client=10.0.0.1:42292 destination=192.168.30.30:5433 tlvs=2`,
    /// `PROXY v1 client=unknown` or `PROXY v2 LOCAL`.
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

#[cfg(test)]
mod tests {
    use super::*;

    fn header(version: ProxyVersion, command: ProxyCommand) -> ProxyHeader {
        ProxyHeader {
            version,
            command,
            client: Some("10.0.0.1:42292".parse().unwrap()),
            destination: Some("192.168.30.30:5433".parse().unwrap()),
            tlvs: vec![
                ProxyTlv {
                    kind: ProxyTlv::ALPN,
                    value: Bytes::from_static(b"postgresql"),
                },
                ProxyTlv {
                    kind: ProxyTlv::NOOP,
                    value: Bytes::from_static(&[0xff]),
                },
            ],
        }
    }

    #[test]
    fn tlv_lookup_by_type() {
        let header = header(ProxyVersion::V2, ProxyCommand::Proxy);
        assert_eq!(header.tlv_value(ProxyTlv::ALPN), Some(&b"postgresql"[..]));
        assert_eq!(header.tlv_value(ProxyTlv::AUTHORITY), None);
        assert_eq!(header.find_tlvs(ProxyTlv::ALPN).count(), 1);
        assert_eq!(header.find_tlvs(ProxyTlv::SSL).count(), 0);
    }

    #[test]
    fn tlv_as_str() {
        let header = header(ProxyVersion::V2, ProxyCommand::Proxy);
        let alpn = header.find_tlvs(ProxyTlv::ALPN).next().unwrap();
        assert_eq!(alpn.as_str(), Some("postgresql"));
        let noop = header.find_tlvs(ProxyTlv::NOOP).next().unwrap();
        assert_eq!(noop.as_str(), None);
    }

    #[test]
    fn display() {
        let full = header(ProxyVersion::V2, ProxyCommand::Proxy);
        assert_eq!(
            full.to_string(),
            "PROXY v2 client=10.0.0.1:42292 destination=192.168.30.30:5433 tlvs=2"
        );

        let mut v1 = header(ProxyVersion::V1, ProxyCommand::Proxy);
        v1.tlvs.clear();
        assert_eq!(
            v1.to_string(),
            "PROXY v1 client=10.0.0.1:42292 destination=192.168.30.30:5433"
        );

        let unknown = ProxyHeader {
            version: ProxyVersion::V1,
            command: ProxyCommand::Proxy,
            client: None,
            destination: None,
            tlvs: Vec::new(),
        };
        assert_eq!(unknown.to_string(), "PROXY v1 client=unknown");

        let local = ProxyHeader {
            version: ProxyVersion::V2,
            command: ProxyCommand::Local,
            client: None,
            destination: None,
            tlvs: Vec::new(),
        };
        assert_eq!(local.to_string(), "PROXY v2 LOCAL");
    }
}
