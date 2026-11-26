//! HAProxy PROXY protocol support for the TCP server.
//!
//! [`ensure_proxy_protocol`] reads and validates the header a trusted layer-4
//! proxy prepends to a connection, and hands the socket back as a
//! [`ProxiedTcpStream`] that [`process_socket`](super::process_socket) accepts.
//! Headers are only taken from [`ProxyProtocolConfig::trusted_networks`]; by
//! default nobody is trusted.
//!
//! ```no_run
//! # use std::sync::Arc;
//! # use pgwire::api::PgWireServerHandlers;
//! # use pgwire::tokio::{ProxyProtocolConfig, ensure_proxy_protocol, process_socket};
//! # async fn run<H: PgWireServerHandlers>(socket: tokio::net::TcpStream, handlers: Arc<H>) -> std::io::Result<()> {
//! # let config = ProxyProtocolConfig::default();
//! let socket = ensure_proxy_protocol(socket, &config).await?;
//! process_socket(socket, None, handlers).await
//! # }
//! ```

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use bytes::Bytes;
use ipnet::{IpNet, Ipv4Net};
use ppp::v1;
use ppp::v2;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

use crate::api::DefaultClient;
use crate::api::proxy::{ProxyCommand, ProxyHeader, ProxyTlv, ProxyVersion};
use crate::error::{PgWireResult, ProxyProtocolErrorReason};

const DEFAULT_HEADER_TIMEOUT: Duration = Duration::from_secs(10);

const MAX_V1_HEADER_LENGTH: usize = 107; // including the CRLF
/// Signature, version and command, family and protocol, 16-bit length.
const V2_MIN_LENGTH: usize = v2::PROTOCOL_PREFIX.len() + 4;

/// Trusted proxy networks and header timeout for a PROXY protocol listener.
///
/// The default trusts nobody. Keep the listener unreachable for clients.
#[derive(Debug, Clone)]
pub struct ProxyProtocolConfig {
    /// CIDR networks proxies may connect from; other peers are rejected
    /// unread. Empty rejects everyone. IPv4-mapped IPv6 addresses are treated
    /// as IPv4, here as on the wire.
    pub trusted_networks: Vec<IpNet>,
    /// Time to wait for a complete header. 10 seconds by default.
    pub header_timeout: Duration,
}

impl Default for ProxyProtocolConfig {
    fn default() -> Self {
        Self {
            trusted_networks: Vec::new(),
            header_timeout: DEFAULT_HEADER_TIMEOUT,
        }
    }
}

impl ProxyProtocolConfig {
    /// Trusts the given networks.
    pub fn new(trusted_networks: impl IntoIterator<Item = IpNet>) -> Self {
        Self {
            trusted_networks: trusted_networks.into_iter().collect(),
            ..Self::default()
        }
    }

    /// Sets the header timeout.
    pub fn with_header_timeout(mut self, header_timeout: Duration) -> Self {
        self.header_timeout = header_timeout;
        self
    }

    fn is_trusted(&self, peer: SocketAddr) -> bool {
        let ip = peer.ip().to_canonical();
        self.trusted_networks
            .iter()
            .any(|network| canonical_network(network).contains(&ip))
    }
}

/// A [`TcpStream`] that may carry the PROXY header parsed by
/// [`ensure_proxy_protocol`].
///
/// `process_socket` and `negotiate_tls` accept it; a plain `TcpStream` converts
/// into it without a header, so a header on it always comes from
/// [`ensure_proxy_protocol`].
#[derive(Debug)]
pub struct ProxiedTcpStream {
    stream: TcpStream,
    proxy: Option<ProxyHeader>,
}

impl From<TcpStream> for ProxiedTcpStream {
    /// A direct connection.
    fn from(stream: TcpStream) -> Self {
        Self {
            stream,
            proxy: None,
        }
    }
}

impl ProxiedTcpStream {
    /// The parsed header, if any.
    pub fn proxy_header(&self) -> Option<&ProxyHeader> {
        self.proxy.as_ref()
    }

    /// The underlying stream.
    pub fn get_ref(&self) -> &TcpStream {
        &self.stream
    }

    /// Splits the stream from the header.
    pub fn into_inner(self) -> (TcpStream, Option<ProxyHeader>) {
        (self.stream, self.proxy)
    }
}

/// Reads and validates the PROXY protocol header at the start of `socket`.
///
/// Must be the first thing done with an accepted socket: the header precedes
/// the TLS handshake and the PostgreSQL protocol. Only header bytes are
/// consumed, so whatever the proxy pipelined behind them stays in the socket.
/// Nothing is sent to the client on failure; every error is a
/// [`PgWireError::ProxyProtocolError`](crate::error::PgWireError::ProxyProtocolError).
pub async fn ensure_proxy_protocol(
    mut socket: TcpStream,
    config: &ProxyProtocolConfig,
) -> PgWireResult<ProxiedTcpStream> {
    let header = check_peer_and_read_header(&mut socket, config).await?;
    Ok(ProxiedTcpStream {
        stream: socket,
        proxy: Some(header),
    })
}

async fn check_peer_and_read_header(
    socket: &mut TcpStream,
    config: &ProxyProtocolConfig,
) -> Result<ProxyHeader, ProxyProtocolErrorReason> {
    let peer = socket.peer_addr()?;
    if !config.is_trusted(peer) {
        return Err(ProxyProtocolErrorReason::UntrustedAddress(peer));
    }
    tokio::time::timeout(config.header_timeout, read_header(socket))
        .await
        .map_err(|_| ProxyProtocolErrorReason::Timeout)?
}

/// Peeks until a complete header has been seen, then consumes exactly the
/// header. Bytes are only consumed once known to be part of the header, which
/// leaves pipelined bytes in the socket and makes the next peek wait for more.
async fn read_header(socket: &mut TcpStream) -> Result<ProxyHeader, ProxyProtocolErrorReason> {
    // Header bytes seen so far; the first `consumed` have been read from the socket.
    let mut header = Vec::with_capacity(MAX_V1_HEADER_LENGTH);
    let mut consumed = 0;
    let mut peek_buf = vec![0u8; MAX_V1_HEADER_LENGTH];

    loop {
        let n = socket.peek(&mut peek_buf).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed before a complete PROXY protocol header",
            )
            .into());
        }
        header.extend_from_slice(&peek_buf[..n]);

        match inspect(&header)? {
            HeaderProgress::Complete { length, version } => {
                socket
                    .read_exact(&mut peek_buf[..length - consumed])
                    .await?;
                return parse(version, &header[..length]);
            }
            HeaderProgress::Incomplete(min_length) => {
                // All of it belongs to the header: consume it.
                socket.read_exact(&mut peek_buf[..n]).await?;
                consumed = header.len();
                if min_length > peek_buf.len() {
                    peek_buf.resize(min_length, 0);
                }
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum HeaderProgress {
    /// A complete header of this many bytes.
    Complete {
        length: usize,
        version: ProxyVersion,
    },
    /// At least this many bytes are needed.
    Incomplete(usize),
}

/// Whether `buf` holds a complete header, needs more bytes, or cannot be one.
fn inspect(buf: &[u8]) -> Result<HeaderProgress, ProxyProtocolErrorReason> {
    if buf.starts_with(v2::PROTOCOL_PREFIX) {
        if buf.len() < V2_MIN_LENGTH {
            return Ok(HeaderProgress::Incomplete(V2_MIN_LENGTH));
        }
        // Fail fast on a wrong version.
        let ver_cmd = buf[v2::PROTOCOL_PREFIX.len()];
        if ver_cmd & 0xF0 != v2::Version::Two as u8 {
            return Err(invalid(format!("unsupported version {}", ver_cmd >> 4)));
        }
        let length = u16::from_be_bytes([buf[V2_MIN_LENGTH - 2], buf[V2_MIN_LENGTH - 1]]) as usize;
        let total = V2_MIN_LENGTH + length;
        return Ok(if buf.len() < total {
            HeaderProgress::Incomplete(total)
        } else {
            HeaderProgress::Complete {
                length: total,
                version: ProxyVersion::V2,
            }
        });
    }

    if v2::PROTOCOL_PREFIX.starts_with(buf) {
        // Possibly the start of a version 2 signature.
        return Ok(HeaderProgress::Incomplete(buf.len() + 1));
    }

    let prefix = v1::PROTOCOL_PREFIX.as_bytes();
    if buf.starts_with(prefix) {
        // A line must be terminated within 107 bytes.
        let limit = buf.len().min(MAX_V1_HEADER_LENGTH);
        let line = &buf[..limit];
        if let Some(end) = find_crlf(line) {
            return Ok(HeaderProgress::Complete {
                length: end + v1::PROTOCOL_SUFFIX.len(),
                version: ProxyVersion::V1,
            });
        }
        // Any other control byte is invalid; a trailing CR may still be the terminator.
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if let Some(byte) = line
            .iter()
            .copied()
            .find(|byte| !(0x20..=0x7E).contains(byte))
        {
            return Err(invalid(format!("unexpected byte {byte:#04x}")));
        }
        if buf.len() >= MAX_V1_HEADER_LENGTH {
            return Err(invalid("no CRLF within 107 bytes"));
        }
        return Ok(HeaderProgress::Incomplete(buf.len() + 1));
    }

    if prefix.starts_with(buf) {
        return Ok(HeaderProgress::Incomplete(buf.len() + 1));
    }

    Err(invalid("not a PROXY protocol header"))
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2)
        .position(|window| window == v1::PROTOCOL_SUFFIX.as_bytes())
}

fn invalid(reason: impl Into<String>) -> ProxyProtocolErrorReason {
    ProxyProtocolErrorReason::InvalidHeader(reason.into())
}

fn parse(version: ProxyVersion, buf: &[u8]) -> Result<ProxyHeader, ProxyProtocolErrorReason> {
    match version {
        ProxyVersion::V1 => parse_v1(buf),
        ProxyVersion::V2 => parse_v2(buf),
    }
}

/// Parses a complete version 1 line, CRLF included.
fn parse_v1(buf: &[u8]) -> Result<ProxyHeader, ProxyProtocolErrorReason> {
    let Some(line) = buf.strip_suffix(v1::PROTOCOL_SUFFIX.as_bytes()) else {
        return Err(invalid("missing CRLF"));
    };
    // `ppp` accepts NUL bytes in the tail of an UNKNOWN line.
    if let Some(byte) = line
        .iter()
        .copied()
        .find(|byte| !(0x20..=0x7E).contains(byte))
    {
        return Err(invalid(format!("unexpected byte {byte:#04x}")));
    }

    // The rest of an UNKNOWN line is ignored, and `ppp` only tolerates a short one.
    let mut fields = line.splitn(3, |byte| *byte == v1::SEPARATOR as u8);
    if fields.next() == Some(v1::PROTOCOL_PREFIX.as_bytes())
        && fields.next() == Some(v1::UNKNOWN.as_bytes())
    {
        return Ok(ProxyHeader {
            version: ProxyVersion::V1,
            command: ProxyCommand::Proxy,
            client: None,
            destination: None,
            tlvs: Vec::new(),
        });
    }

    let header = v1::Header::try_from(buf).map_err(|error| invalid(error.to_string()))?;
    let (client, destination) = match header.addresses {
        v1::Addresses::Tcp4(addresses) => tcp_address_pair(
            addresses.source_address,
            addresses.source_port,
            addresses.destination_address,
            addresses.destination_port,
        ),
        v1::Addresses::Tcp6(addresses) => tcp_address_pair(
            addresses.source_address,
            addresses.source_port,
            addresses.destination_address,
            addresses.destination_port,
        ),
        v1::Addresses::Unknown => (None, None),
    };

    Ok(ProxyHeader {
        version: ProxyVersion::V1,
        command: ProxyCommand::Proxy,
        client,
        destination,
        tlvs: Vec::new(),
    })
}

/// Parses a complete version 2 header.
fn parse_v2(buf: &[u8]) -> Result<ProxyHeader, ProxyProtocolErrorReason> {
    // LOCAL is the proxy's own connection: the whole address block is ignored,
    // whatever family, protocol or length it declares.
    if buf[v2::PROTOCOL_PREFIX.len()] == v2::Version::Two | v2::Command::Local {
        return Ok(ProxyHeader {
            version: ProxyVersion::V2,
            command: ProxyCommand::Local,
            client: None,
            destination: None,
            tlvs: Vec::new(),
        });
    }

    let header = v2::Header::try_from(buf).map_err(|error| invalid(error.to_string()))?;
    // `ppp` accepts datagram headers.
    if header.protocol == v2::Protocol::Datagram {
        return Err(invalid("datagram connections are not supported"));
    }
    // Only a TCP stream carries usable endpoints: `ppp` decodes addresses by
    // family alone, also for an unspecified transport.
    let stream = header.protocol == v2::Protocol::Stream;
    let (client, destination) = match header.addresses {
        v2::Addresses::IPv4(addresses) if stream => tcp_address_pair(
            addresses.source_address,
            addresses.source_port,
            addresses.destination_address,
            addresses.destination_port,
        ),
        v2::Addresses::IPv6(addresses) if stream => tcp_address_pair(
            addresses.source_address,
            addresses.source_port,
            addresses.destination_address,
            addresses.destination_port,
        ),
        // Unspecified transport, AF_UNIX or unspecified family: the real
        // endpoints apply.
        _ => (None, None),
    };

    let mut tlvs = Vec::new();
    for tlv in header.tlvs() {
        let tlv = tlv.map_err(|error| invalid(format!("malformed TLV: {error}")))?;
        tlvs.push(ProxyTlv {
            kind: tlv.kind,
            value: Bytes::copy_from_slice(&tlv.value),
        });
    }

    Ok(ProxyHeader {
        version: ProxyVersion::V2,
        command: ProxyCommand::Proxy,
        client,
        destination,
        tlvs,
    })
}

/// An IPv4-mapped network (`::ffff:a.b.c.d/n`, n >= 96) is the IPv4 network it spells.
fn canonical_network(network: &IpNet) -> IpNet {
    match network {
        IpNet::V6(network) => network
            .prefix_len()
            .checked_sub(96)
            .zip(network.addr().to_ipv4_mapped())
            .and_then(|(prefix, address)| Ipv4Net::new(address, prefix).ok())
            .map_or(IpNet::V6(*network), IpNet::V4),
        IpNet::V4(_) => *network,
    }
}

fn tcp_address_pair<A: Into<IpAddr>>(
    source: A,
    source_port: u16,
    destination: A,
    destination_port: u16,
) -> (Option<SocketAddr>, Option<SocketAddr>) {
    // A dual-stack proxy reports IPv4 endpoints as IPv4-mapped IPv6.
    (
        Some(SocketAddr::new(source.into().to_canonical(), source_port)),
        Some(SocketAddr::new(
            destination.into().to_canonical(),
            destination_port,
        )),
    )
}

/// Per-connection state for an accepted socket, with the client address taken
/// from the header. Without a TLS handshake here, the header's `AUTHORITY` TLV
/// is the only source of the client's SNI.
pub(super) fn client_info_with_proxy<S>(
    peer: SocketAddr,
    is_secure: bool,
    proxy: Option<&ProxyHeader>,
) -> DefaultClient<S> {
    let mut client_info = DefaultClient::new(peer, is_secure);
    if let Some(header) = proxy {
        client_info.socket_addr = header.client.unwrap_or(peer);
        client_info.proxy = Some(header.clone());
        client_info.proxy_socket_addr = Some(peer);

        #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
        if !is_secure && let Some(server_name) = proxy_server_name(header) {
            client_info.sni_server_name = Some(server_name);
        }
    }
    client_info
}

/// The client's TLS server name as reported by the proxy (`AUTHORITY` TLV).
#[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
fn proxy_server_name(header: &ProxyHeader) -> Option<String> {
    let name = std::str::from_utf8(header.tlv_value(ProxyTlv::AUTHORITY)?).ok()?;
    if name.is_empty() {
        None
    } else {
        Some(name.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv6Addr;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncRead, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    use crate::api::auth::StartupHandler;
    use crate::api::auth::noop::NoopStartupHandler;
    use crate::api::query::SimpleQueryHandler;
    use crate::api::results::{DataRowEncoder, FieldFormat, FieldInfo, QueryResponse, Response};
    use crate::api::store::PortalStore;
    use crate::api::{ClientInfo, ClientPortalStore, PgWireServerHandlers, Type};
    use crate::error::PgWireResult;
    use crate::error::{PgWireError, ProxyProtocolErrorReason};

    use super::super::process_socket;

    // ---------- helpers ----------

    fn parse_addr(s: &str) -> SocketAddr {
        s.parse().unwrap()
    }

    fn v1_line(fields: &str) -> Vec<u8> {
        format!("PROXY {fields}\r\n").into_bytes()
    }

    fn v2_header(ver_cmd: u8, fam: u8, body: &[u8]) -> Vec<u8> {
        let mut header = v2::PROTOCOL_PREFIX.to_vec();
        header.extend_from_slice(&[ver_cmd, fam]);
        header.extend_from_slice(&(body.len() as u16).to_be_bytes());
        header.extend_from_slice(body);
        header
    }

    fn tcp4_body() -> Vec<u8> {
        let mut body = vec![10, 0, 0, 1, 192, 168, 30, 30];
        body.extend_from_slice(&42292u16.to_be_bytes());
        body.extend_from_slice(&5433u16.to_be_bytes());
        body
    }

    fn tcp6_body() -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&"2001:db8::1".parse::<Ipv6Addr>().unwrap().octets());
        body.extend_from_slice(&"2001:db8::2".parse::<Ipv6Addr>().unwrap().octets());
        body.extend_from_slice(&42292u16.to_be_bytes());
        body.extend_from_slice(&5433u16.to_be_bytes());
        body
    }

    fn tlv(kind: u8, value: &[u8]) -> Vec<u8> {
        let mut tlv = vec![kind];
        tlv.extend_from_slice(&(value.len() as u16).to_be_bytes());
        tlv.extend_from_slice(value);
        tlv
    }

    fn trust_localhost() -> ProxyProtocolConfig {
        ProxyProtocolConfig::new(["127.0.0.1/32".parse().unwrap()])
    }

    /// Parses a complete header the way `read_header` does.
    fn parse_complete(input: &[u8]) -> (usize, ProxyHeader) {
        match inspect(input).unwrap() {
            HeaderProgress::Complete { length, version } => {
                assert!(length <= input.len());
                (length, parse(version, &input[..length]).unwrap())
            }
            HeaderProgress::Incomplete(_) => panic!("expected a complete header"),
        }
    }

    /// Asserts that `input` is rejected by `inspect` or the parser.
    fn assert_rejected(input: &[u8]) -> ProxyProtocolErrorReason {
        match inspect(input) {
            Err(error) => error,
            Ok(HeaderProgress::Complete { length, version }) => {
                match parse(version, &input[..length]) {
                    Err(error) => error,
                    Ok(header) => panic!("expected rejection, got {header:?}"),
                }
            }
            Ok(HeaderProgress::Incomplete(_)) => panic!("expected rejection, got Incomplete"),
        }
    }

    /// Unwraps the reason from a rejected `ensure_proxy_protocol` handshake.
    fn rejection<T>(result: Result<T, PgWireError>) -> ProxyProtocolErrorReason {
        match result {
            Err(PgWireError::ProxyProtocolError(reason)) => reason,
            Err(other) => panic!("expected a PROXY protocol rejection, got {other:?}"),
            Ok(_) => panic!("expected a PROXY protocol rejection, got Ok"),
        }
    }

    // ---------- header decoding and framing ----------

    /// `ppp` owns the grammar; this checks what pgwire makes of a parsed header.
    #[test]
    fn headers_are_decoded_into_client_destination_and_tlvs() {
        let (_, header) = parse_complete(&v1_line("TCP4 10.10.10.10 192.168.30.30 42292 5433"));
        assert_eq!(header.version, ProxyVersion::V1);
        assert_eq!(header.command, ProxyCommand::Proxy);
        assert_eq!(header.client, Some(parse_addr("10.10.10.10:42292")));
        assert_eq!(header.destination, Some(parse_addr("192.168.30.30:5433")));
        assert!(header.tlvs.is_empty());

        let (_, header) = parse_complete(&v1_line("TCP6 2001:db8::1 2001:db8::2 42292 5433"));
        assert_eq!(header.client, Some(parse_addr("[2001:db8::1]:42292")));
        assert_eq!(header.destination, Some(parse_addr("[2001:db8::2]:5433")));

        // Anything may follow UNKNOWN before the CRLF, however long; no address
        // is carried.
        for fields in ["UNKNOWN", "UNKNOWN ", "UNKNOWN a b c d e f g h i j"] {
            let (length, header) = parse_complete(&v1_line(fields));
            assert_eq!(length, format!("PROXY {fields}\r\n").len(), "{fields:?}");
            assert_eq!(header.client, None, "{fields:?}");
            assert_eq!(header.destination, None, "{fields:?}");
        }

        let mut body = tcp4_body();
        body.extend(tlv(ProxyTlv::ALPN, b"postgresql"));
        body.extend(tlv(ProxyTlv::AUTHORITY, b"db.example.com"));
        body.extend(tlv(0xE0, &[0, 255])); // application specific, preserved as-is
        let (length, header) = parse_complete(&v2_header(0x21, 0x11, &body));
        assert_eq!(length, 16 + body.len());
        assert_eq!(header.version, ProxyVersion::V2);
        assert_eq!(header.command, ProxyCommand::Proxy);
        assert_eq!(header.client, Some(parse_addr("10.0.0.1:42292")));
        assert_eq!(header.destination, Some(parse_addr("192.168.30.30:5433")));
        assert_eq!(
            header.tlvs.iter().map(|tlv| tlv.kind).collect::<Vec<_>>(),
            vec![ProxyTlv::ALPN, ProxyTlv::AUTHORITY, 0xE0]
        );
        assert_eq!(
            header.tlv_value(ProxyTlv::AUTHORITY),
            Some(&b"db.example.com"[..])
        );

        let (_, header) = parse_complete(&v2_header(0x21, 0x21, &tcp6_body()));
        assert_eq!(header.client, Some(parse_addr("[2001:db8::1]:42292")));
        assert_eq!(header.destination, Some(parse_addr("[2001:db8::2]:5433")));

        // A dual-stack proxy reports IPv4 endpoints as IPv4-mapped IPv6: they are IPv4.
        let (_, header) = parse_complete(&v1_line(
            "TCP6 ::ffff:198.51.100.7 ::ffff:192.168.30.30 42292 5433",
        ));
        assert_eq!(header.client, Some(parse_addr("198.51.100.7:42292")));
        assert_eq!(header.destination, Some(parse_addr("192.168.30.30:5433")));

        let mut body = Vec::new();
        body.extend_from_slice(&"::ffff:198.51.100.7".parse::<Ipv6Addr>().unwrap().octets());
        body.extend_from_slice(&"::ffff:192.168.30.30".parse::<Ipv6Addr>().unwrap().octets());
        body.extend_from_slice(&42292u16.to_be_bytes());
        body.extend_from_slice(&5433u16.to_be_bytes());
        let (_, header) = parse_complete(&v2_header(0x21, 0x21, &body));
        assert_eq!(header.client, Some(parse_addr("198.51.100.7:42292")));
        assert_eq!(header.destination, Some(parse_addr("192.168.30.30:5433")));
    }

    #[test]
    fn local_and_unaddressable_headers_carry_no_client_address() {
        // LOCAL: the proxy's own connection, e.g. a health check. The whole
        // address block is ignored, whatever family, protocol or length it
        // declares.
        for (fam, body) in [
            (0x00, vec![]),
            (0x11, tcp4_body()),
            (0x99, vec![]),              // unassigned family
            (0x12, vec![0; 12]),         // datagram
            (0x11, vec![1, 2, 3, 4, 5]), // shorter than the address block
        ] {
            let (length, header) = parse_complete(&v2_header(0x20, fam, &body));
            assert_eq!(length, 16 + body.len());
            assert_eq!(header.command, ProxyCommand::Local);
            assert_eq!(header.client, None);
            assert_eq!(header.destination, None);
            assert!(header.tlvs.is_empty());
        }

        // No usable endpoints without a TCP stream: unspecified transport or
        // family, or AF_UNIX. The real endpoints apply.
        for (fam, body) in [
            (0x00, vec![]),
            (0x10, tcp4_body()), // IPv4, unspecified transport
            (0x20, tcp6_body()), // IPv6, unspecified transport
            (0x31, vec![0u8; 216]),
        ] {
            let (_, header) = parse_complete(&v2_header(0x21, fam, &body));
            assert_eq!(header.command, ProxyCommand::Proxy);
            assert_eq!(header.client, None, "fam={fam:#04x}");
        }
    }

    /// The checks pgwire adds on top of `ppp`.
    #[test]
    fn strictness_layer_rejects_control_bytes_and_datagrams() {
        for input in [
            &b"PROXY UNKNOWN \0\r\n"[..],                 // NUL in the tail
            b"PROXY UNKNOWN \0",                          // ... even before the CRLF
            b"PROXY UNKNOWNX\r\n",                        // not the UNKNOWN token
            b"PROXY TCP4 10.0.0.1 192.168.1.1 80 5432\n", // a lone LF is no line ending
            b"PROXY TCP4 10.0.0.1 192.168.1.1 80 5432\r\r\n",
        ] {
            let error = assert_rejected(input);
            assert!(
                matches!(error, ProxyProtocolErrorReason::InvalidHeader(_)),
                "{input:?}: {error:?}"
            );
        }

        for (ver_cmd, fam, body) in [
            (0x21, 0x12, tcp4_body()),    // UDP over IPv4
            (0x21, 0x22, tcp6_body()),    // UDP over IPv6
            (0x21, 0x32, vec![0u8; 216]), // Unix datagram
        ] {
            let error = assert_rejected(&v2_header(ver_cmd, fam, &body));
            assert!(
                matches!(error, ProxyProtocolErrorReason::InvalidHeader(ref reason) if reason.contains("datagram")),
                "{error:?}"
            );
        }

        // A malformed TLV is surfaced rather than skipped.
        let mut body = tcp4_body();
        body.extend([0x01, 0x00, 0x05, b'x']);
        assert!(matches!(
            assert_rejected(&v2_header(0x21, 0x11, &body)),
            ProxyProtocolErrorReason::InvalidHeader(_)
        ));
    }

    #[test]
    fn inspect_waits_for_a_complete_header_and_caps_v1_lines() {
        for input in [
            v1_line("TCP4 10.0.0.1 192.168.30.30 42292 5433"),
            v1_line("UNKNOWN"),
            v2_header(0x21, 0x11, &tcp4_body()),
            v2_header(0x20, 0x00, &[]),
        ] {
            // Every proper prefix is incomplete.
            for n in 1..input.len() {
                assert!(
                    matches!(inspect(&input[..n]).unwrap(), HeaderProgress::Incomplete(_)),
                    "prefix of {n} bytes of {:?}",
                    String::from_utf8_lossy(&input[..n.min(20)])
                );
            }
            assert!(matches!(
                inspect(&input).unwrap(),
                HeaderProgress::Complete { length, .. } if length == input.len()
            ));
        }
        // A trailing CR may still turn into the terminator.
        assert!(matches!(
            inspect(b"PROXY UNKNOWN\r").unwrap(),
            HeaderProgress::Incomplete(_)
        ));

        // The longest valid line is 107 bytes.
        let ffff = "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff";
        let mut longest = format!("PROXY UNKNOWN {ffff} {ffff} 65535 65535\r\n").into_bytes();
        assert_eq!(longest.len(), 107);
        assert_eq!(
            inspect(&longest).unwrap(),
            HeaderProgress::Complete {
                length: 107,
                version: ProxyVersion::V1,
            }
        );
        longest.truncate(106);
        assert_eq!(inspect(&longest).unwrap(), HeaderProgress::Incomplete(107));
        longest.resize(107, b'x');
        assert!(matches!(
            inspect(&longest),
            Err(ProxyProtocolErrorReason::InvalidHeader(_))
        ));

        // Not a header: rejected as soon as seen.
        for garbage in [
            &b"G"[..],
            b"\x16\x03",
            b"PRX",
            b"\r\n\r\n\r\n",
            b"\x00\x00\x00\x08\x04\xd2\x16\x2f",
        ] {
            assert!(
                matches!(
                    inspect(garbage),
                    Err(ProxyProtocolErrorReason::InvalidHeader(_))
                ),
                "{garbage:?}"
            );
        }

        // Bytes after the header are not part of it: they stay in the socket.
        assert_eq!(
            inspect(b"PROXY UNKNOWN\r\nEXTRA").unwrap(),
            HeaderProgress::Complete {
                length: 15,
                version: ProxyVersion::V1,
            }
        );
    }

    // ---------- configuration ----------

    #[test]
    fn trusted_networks_default_to_rejecting_everyone() {
        let config = ProxyProtocolConfig::default();
        assert!(!config.is_trusted(parse_addr("127.0.0.1:1")));
        assert_eq!(config.header_timeout, DEFAULT_HEADER_TIMEOUT);

        let config =
            ProxyProtocolConfig::new(["10.0.0.0/8".parse().unwrap(), "fd00::/8".parse().unwrap()])
                .with_header_timeout(Duration::from_secs(3));
        assert_eq!(config.header_timeout, Duration::from_secs(3));
        assert!(config.is_trusted(parse_addr("10.1.2.3:40000")));
        assert!(config.is_trusted(parse_addr("[fd00::1]:40000")));
        assert!(!config.is_trusted(parse_addr("192.168.1.1:40000")));
        assert!(!config.is_trusted(parse_addr("[2001:db8::1]:40000")));
        // An IPv4 proxy seen through a dual-stack socket is reported as IPv4-mapped IPv6.
        assert!(config.is_trusted(parse_addr("[::ffff:10.1.2.3]:40000")));
        assert!(!config.is_trusted(parse_addr("[::ffff:192.168.1.1]:40000")));

        // A mapped network is the IPv4 network it spells...
        let config = ProxyProtocolConfig::new(["::ffff:10.0.0.0/104".parse().unwrap()]);
        assert!(config.is_trusted(parse_addr("10.1.2.3:40000")));
        assert!(config.is_trusted(parse_addr("[::ffff:10.1.2.3]:40000")));
        assert!(!config.is_trusted(parse_addr("[2001:db8::1]:40000")));
        // ...while an ordinary IPv6 range matches only IPv6 peers, mapped or not.
        let config = ProxyProtocolConfig::new(["::/0".parse().unwrap()]);
        assert!(config.is_trusted(parse_addr("[2001:db8::1]:40000")));
        assert!(!config.is_trusted(parse_addr("10.1.2.3:40000")));
        assert!(!config.is_trusted(parse_addr("[::ffff:10.1.2.3]:40000")));

        // Such a range is its prefix, not the address it is written with:
        // `::ffff:127.0.0.1/0` is `::/0` and `::ffff:0:0/80` is `::/80`.
        let config = ProxyProtocolConfig::new(["::ffff:127.0.0.1/0".parse().unwrap()]);
        assert!(config.is_trusted(parse_addr("[2001:db8::1]:40000")));
        assert!(config.is_trusted(parse_addr("[::1]:40000")));
        assert!(!config.is_trusted(parse_addr("[::ffff:10.1.2.3]:40000")));
        let config = ProxyProtocolConfig::new(["::ffff:0:0/80".parse().unwrap()]);
        assert!(config.is_trusted(parse_addr("[::1]:40000")));
        assert!(!config.is_trusted(parse_addr("[2001:db8::1]:40000")));
        assert!(!config.is_trusted(parse_addr("[::ffff:10.1.2.3]:40000")))
    }

    // ---------- reader ----------

    const STARTUP_BYTES: &[u8] = &[0x00, 0x00, 0x00, 0x09, 0x00, 0x03, 0x00, 0x00, 0x00];
    const SSL_REQUEST_BYTES: &[u8] = &[0x00, 0x00, 0x00, 0x08, 0x04, 0xD2, 0x16, 0x2F];

    async fn connect(addr: SocketAddr) -> TcpStream {
        TcpStream::connect(addr).await.unwrap()
    }

    /// Accepts one connection, validates the header, reads what follows it
    /// until EOF.
    async fn accept_with_proxy(
        config: ProxyProtocolConfig,
    ) -> (
        SocketAddr,
        JoinHandle<Result<(ProxyHeader, Vec<u8>), PgWireError>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (mut socket, header) = ensure_proxy_protocol(socket, &config).await?.into_inner();
            let header = header.unwrap();
            let mut rest = Vec::new();
            let mut buf = [0u8; 256];
            loop {
                let n = tokio::time::timeout(Duration::from_secs(5), socket.read(&mut buf))
                    .await
                    .unwrap()
                    .unwrap();
                if n == 0 {
                    break;
                }
                rest.extend_from_slice(&buf[..n]);
            }
            Ok((header, rest))
        });
        (addr, handle)
    }

    async fn assert_closed_without_reply(client: &mut TcpStream) {
        let mut buf = [0u8; 16];
        match tokio::time::timeout(Duration::from_secs(5), client.read(&mut buf))
            .await
            .unwrap()
        {
            Ok(0) => {}
            Ok(n) => panic!("expected no reply, got {n} bytes"),
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
            Err(error) => panic!("{error}"),
        }
    }

    #[tokio::test]
    async fn reads_v1_header_and_leaves_pipelined_bytes_in_the_socket() {
        let (addr, server) = accept_with_proxy(trust_localhost()).await;
        let mut client = connect(addr).await;

        // A proxy may pipeline the client's first bytes behind the header.
        let mut bytes = v1_line("TCP4 10.10.10.10 192.168.30.30 42292 5433");
        bytes.extend_from_slice(STARTUP_BYTES);
        client.write_all(&bytes).await.unwrap();
        client.shutdown().await.unwrap();

        let (header, rest) = server.await.unwrap().unwrap();
        assert_eq!(header.client, Some(parse_addr("10.10.10.10:42292")));
        assert_eq!(rest, STARTUP_BYTES);
    }

    #[tokio::test]
    async fn reads_v2_header_with_tlvs() {
        let (addr, server) = accept_with_proxy(trust_localhost()).await;
        let mut client = connect(addr).await;

        let mut body = tcp6_body();
        body.extend(tlv(ProxyTlv::ALPN, b"postgresql"));
        body.extend(tlv(ProxyTlv::AUTHORITY, b"db.example.com"));
        let mut bytes = v2_header(0x21, 0x21, &body);
        bytes.extend_from_slice(SSL_REQUEST_BYTES);
        client.write_all(&bytes).await.unwrap();
        client.shutdown().await.unwrap();

        let (header, rest) = server.await.unwrap().unwrap();
        assert_eq!(header.version, ProxyVersion::V2);
        assert_eq!(header.client, Some(parse_addr("[2001:db8::1]:42292")));
        assert_eq!(
            header.tlv_value(ProxyTlv::AUTHORITY),
            Some(&b"db.example.com"[..])
        );
        assert_eq!(rest, SSL_REQUEST_BYTES);
    }

    #[tokio::test]
    async fn waits_for_a_fragmented_header() {
        let headers = [
            v1_line("TCP4 10.0.0.1 192.168.30.30 42292 5433"),
            v2_header(0x21, 0x11, &tcp4_body()),
        ];
        for header in headers {
            let (addr, server) = accept_with_proxy(trust_localhost()).await;
            let mut client = connect(addr).await;
            client.set_nodelay(true).unwrap();
            // Byte by byte, as a proxy on a slow path might deliver it.
            for byte in &header {
                client.write_all(&[*byte]).await.unwrap();
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            client.shutdown().await.unwrap();

            let (parsed, rest) = server.await.unwrap().unwrap();
            assert_eq!(
                parsed.client,
                Some(parse_addr("10.0.0.1:42292")),
                "{header:?}"
            );
            assert!(rest.is_empty());
        }
    }

    #[tokio::test]
    async fn rejects_untrusted_peers_before_reading() {
        let (addr, server) =
            accept_with_proxy(ProxyProtocolConfig::new(["10.0.0.0/8".parse().unwrap()])).await;
        let mut client = connect(addr).await;
        let peer = client.local_addr().unwrap();
        client
            .write_all(&v1_line("TCP4 10.10.10.10 192.168.30.30 42292 5433"))
            .await
            .unwrap();
        assert_closed_without_reply(&mut client).await;
        assert!(matches!(
            rejection(server.await.unwrap()),
            ProxyProtocolErrorReason::UntrustedAddress(untrusted) if untrusted.ip() == peer.ip()
        ));
    }

    #[tokio::test]
    async fn rejects_invalid_headers_and_closes_the_connection() {
        // A misconfigured HTTP client...
        let (addr, server) = accept_with_proxy(trust_localhost()).await;
        let mut client = connect(addr).await;
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: pg\r\n\r\n")
            .await
            .unwrap();
        assert_closed_without_reply(&mut client).await;
        assert!(matches!(
            rejection(server.await.unwrap()),
            ProxyProtocolErrorReason::InvalidHeader(_)
        ));

        // ...and a PostgreSQL client that bypassed the proxy.
        let (addr, server) = accept_with_proxy(trust_localhost()).await;
        let mut client = connect(addr).await;
        client.write_all(STARTUP_BYTES).await.unwrap();
        assert_closed_without_reply(&mut client).await;
        assert!(matches!(
            rejection(server.await.unwrap()),
            ProxyProtocolErrorReason::InvalidHeader(_)
        ));

        // A version 1 binary header is rejected without waiting for its body.
        let (addr, server) = accept_with_proxy(trust_localhost()).await;
        let mut client = connect(addr).await;
        let mut input = v2::PROTOCOL_PREFIX.to_vec();
        input.extend_from_slice(&[0x11, 0x11, 0xff, 0xff]);
        client.write_all(&input).await.unwrap();
        assert_closed_without_reply(&mut client).await;
        match rejection(server.await.unwrap()) {
            ProxyProtocolErrorReason::InvalidHeader(reason) => {
                assert!(reason.contains("version"), "{reason}")
            }
            other => panic!("expected InvalidHeader, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn times_out_on_an_incomplete_header() {
        let config = trust_localhost().with_header_timeout(Duration::from_millis(100));
        let (addr, server) = accept_with_proxy(config).await;
        let mut client = connect(addr).await;
        client.write_all(b"PROXY TCP4 10.10.10.10").await.unwrap();

        let started = std::time::Instant::now();
        assert!(matches!(
            rejection(server.await.unwrap()),
            ProxyProtocolErrorReason::Timeout
        ));
        assert!(started.elapsed() >= Duration::from_millis(100));
        assert_closed_without_reply(&mut client).await;
    }

    #[tokio::test]
    async fn reports_eof_before_a_complete_header() {
        let (addr, server) = accept_with_proxy(trust_localhost()).await;
        let mut client = connect(addr).await;
        client.write_all(b"PROXY TCP4 10.10.10.10").await.unwrap();
        client.shutdown().await.unwrap();

        match rejection(server.await.unwrap()) {
            ProxyProtocolErrorReason::Io(error) => {
                assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof)
            }
            other => panic!("expected UnexpectedEof, got {other:?}"),
        }
    }

    // ---------- through `process_socket` ----------

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Seen {
        query: String,
        socket_addr: SocketAddr,
        proxy_socket_addr: Option<SocketAddr>,
        proxy_header: Option<ProxyHeader>,
        is_secure: bool,
        #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
        sni_server_name: Option<String>,
    }

    /// Trust auth, one-row answer; records what the handler sees.
    #[derive(Default, Clone)]
    struct RecordingHandlers {
        seen: Arc<Mutex<Vec<Seen>>>,
    }

    #[async_trait::async_trait]
    impl NoopStartupHandler for RecordingHandlers {}

    #[async_trait::async_trait]
    impl SimpleQueryHandler for RecordingHandlers {
        async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
        where
            C: ClientInfo + ClientPortalStore + Unpin + Send + Sync,
            C::PortalStore: PortalStore,
        {
            self.seen.lock().unwrap().push(Seen {
                query: query.to_owned(),
                socket_addr: client.socket_addr(),
                proxy_socket_addr: client.proxy_socket_addr(),
                proxy_header: client.proxy_header().cloned(),
                is_secure: client.is_secure(),
                #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
                sni_server_name: client.sni_server_name().map(str::to_owned),
            });

            let f1 = FieldInfo::new("id".into(), None, None, Type::INT4, FieldFormat::Text);
            let schema = Arc::new(vec![f1]);
            let mut encoder = DataRowEncoder::new(schema.clone());
            encoder.encode_field(&Some(1))?;
            let row = encoder.take_row();
            Ok(vec![Response::Query(QueryResponse::new(
                schema,
                Box::pin(futures::stream::iter(vec![Ok(row)])),
            ))])
        }
    }

    impl PgWireServerHandlers for RecordingHandlers {
        fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
            Arc::new(self.clone())
        }

        fn startup_handler(&self) -> Arc<impl StartupHandler> {
            Arc::new(self.clone())
        }
    }

    /// Serves `process_socket` (plaintext) behind `ensure_proxy_protocol`.
    async fn spawn_proxy_server(handlers: RecordingHandlers) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let handlers = handlers.clone();
                tokio::spawn(async move {
                    let socket = match ensure_proxy_protocol(socket, &trust_localhost()).await {
                        Ok(socket) => socket,
                        Err(_) => return,
                    };
                    let _ = process_socket(socket, None, handlers).await;
                });
            }
        });
        addr
    }

    fn query_bytes(sql: &str) -> Vec<u8> {
        let mut bytes = vec![b'Q'];
        bytes.extend_from_slice(&(sql.len() as i32 + 5).to_be_bytes());
        bytes.extend_from_slice(sql.as_bytes());
        bytes.push(0);
        bytes
    }

    /// Reads until ReadyForQuery.
    async fn read_until_ready<S: AsyncRead + Unpin>(stream: &mut S) -> Vec<u8> {
        let mut received = Vec::new();
        let mut buf = [0u8; 1024];
        loop {
            let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert!(n > 0, "closed before ReadyForQuery, got {received:?}");
            received.extend_from_slice(&buf[..n]);
            if received.contains(&b'Z') {
                return received;
            }
        }
    }

    /// Sends header + startup + query, waits for ReadyForQuery; returns the
    /// client's local address.
    async fn run_query(addr: SocketAddr, header: &[u8]) -> SocketAddr {
        let mut client = connect(addr).await;
        let local = client.local_addr().unwrap();
        let mut bytes = header.to_vec();
        bytes.extend_from_slice(STARTUP_BYTES);
        bytes.extend_from_slice(&query_bytes("SELECT 1"));
        client.write_all(&bytes).await.unwrap();
        read_until_ready(&mut client).await;
        local
    }

    #[tokio::test]
    async fn process_socket_reports_the_proxied_client_address() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let addr = spawn_proxy_server(RecordingHandlers { seen: seen.clone() }).await;

        let mut body = tcp4_body();
        body.extend(tlv(ProxyTlv::UNIQUE_ID, b"conn-42"));
        let local = run_query(addr, &v2_header(0x21, 0x11, &body)).await;

        let records = seen.lock().unwrap().clone();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].query, "SELECT 1");
        assert_eq!(records[0].socket_addr, parse_addr("10.0.0.1:42292"));
        // The proxy is the peer of the server's socket, here the client itself.
        assert_eq!(records[0].proxy_socket_addr, Some(local));
        let header = records[0].proxy_header.as_ref().unwrap();
        assert_eq!(header.version, ProxyVersion::V2);
        assert_eq!(header.tlv_value(ProxyTlv::UNIQUE_ID), Some(&b"conn-42"[..]));
        assert!(!records[0].is_secure);
    }

    #[tokio::test]
    async fn local_and_unknown_headers_keep_the_peer_as_client() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let addr = spawn_proxy_server(RecordingHandlers { seen: seen.clone() }).await;

        for (header, command) in [
            (v2_header(0x20, 0x00, &[]), ProxyCommand::Local),
            (v1_line("UNKNOWN"), ProxyCommand::Proxy),
        ] {
            let local = run_query(addr, &header).await;
            let records = seen.lock().unwrap().clone();
            let last = records.last().unwrap();
            assert_eq!(last.socket_addr, local);
            assert_eq!(last.proxy_socket_addr, Some(local));
            assert_eq!(last.proxy_header.as_ref().unwrap().command, command);
            assert_eq!(last.proxy_header.as_ref().unwrap().client, None);
        }
    }

    #[tokio::test]
    async fn direct_connections_report_no_proxy() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handlers = RecordingHandlers { seen: seen.clone() };
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let handlers = handlers.clone();
                tokio::spawn(async move {
                    let _ = process_socket(socket, None, handlers).await;
                });
            }
        });

        let local = run_query(addr, &[]).await;
        let records = seen.lock().unwrap().clone();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].socket_addr, local);
        assert_eq!(records[0].proxy_socket_addr, None);
        assert_eq!(records[0].proxy_header, None);
        assert!(!records[0].is_secure);
    }

    #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
    mod tls {
        use super::*;
        use tokio_rustls::TlsAcceptor;

        use super::super::super::tls_tests::{
            install_test_crypto_provider, load_test_server_config, make_test_client_connector,
        };

        /// Serves `process_socket` (TLS) behind `ensure_proxy_protocol`.
        async fn spawn_proxy_server_tls(
            handlers: RecordingHandlers,
            acceptor: TlsAcceptor,
        ) -> SocketAddr {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    let handlers = handlers.clone();
                    let acceptor = acceptor.clone();
                    tokio::spawn(async move {
                        let socket = match ensure_proxy_protocol(socket, &trust_localhost()).await {
                            Ok(socket) => socket,
                            Err(_) => return,
                        };
                        let _ = process_socket(socket, Some(acceptor), handlers).await;
                    });
                }
            });
            addr
        }

        /// Sends header + SSLRequest, handshakes, then startup + query in TLS.
        async fn run_query_over_tls(addr: SocketAddr, header: &[u8]) -> SocketAddr {
            let mut tcp = connect(addr).await;
            let local = tcp.local_addr().unwrap();
            let mut bytes = header.to_vec();
            bytes.extend_from_slice(SSL_REQUEST_BYTES);
            tcp.write_all(&bytes).await.unwrap();

            let mut one = [0u8; 1];
            tcp.read_exact(&mut one).await.unwrap();
            assert_eq!(one[0], b'S');

            let connector = make_test_client_connector().unwrap();
            let server_name = rustls_pki_types::ServerName::try_from("localhost").unwrap();
            let mut tls = connector.connect(server_name, tcp).await.unwrap();
            let mut payload = STARTUP_BYTES.to_vec();
            payload.extend_from_slice(&query_bytes("SELECT 1"));
            tls.write_all(&payload).await.unwrap();
            read_until_ready(&mut tls).await;
            local
        }

        #[tokio::test]
        async fn tls_after_the_header_reports_the_client_address_and_own_sni() {
            install_test_crypto_provider();
            let seen = Arc::new(Mutex::new(Vec::new()));
            let acceptor = TlsAcceptor::from(Arc::new(load_test_server_config().unwrap()));
            let addr =
                spawn_proxy_server_tls(RecordingHandlers { seen: seen.clone() }, acceptor).await;

            let local = run_query_over_tls(addr, &v2_header(0x21, 0x11, &tcp4_body())).await;

            let records = seen.lock().unwrap().clone();
            assert_eq!(records.len(), 1);
            assert!(records[0].is_secure);
            assert_eq!(records[0].socket_addr, parse_addr("10.0.0.1:42292"));
            assert_eq!(records[0].proxy_socket_addr, Some(local));
            assert_eq!(records[0].sni_server_name.as_deref(), Some("localhost"));
        }

        #[tokio::test]
        async fn authority_tlv_is_the_sni_when_tls_ended_at_the_proxy() {
            install_test_crypto_provider();
            let seen = Arc::new(Mutex::new(Vec::new()));
            let addr = spawn_proxy_server(RecordingHandlers { seen: seen.clone() }).await;

            let mut body = tcp4_body();
            body.extend(tlv(ProxyTlv::AUTHORITY, b"db.example.com"));
            run_query(addr, &v2_header(0x21, 0x11, &body)).await;

            let records = seen.lock().unwrap().clone();
            assert_eq!(records.len(), 1);
            // The proxy-to-server leg is plaintext; the client's TLS is not ours.
            assert!(!records[0].is_secure);
            assert_eq!(
                records[0].sni_server_name.as_deref(),
                Some("db.example.com")
            );
        }
    }
}
