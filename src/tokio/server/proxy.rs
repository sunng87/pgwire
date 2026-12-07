//! HAProxy PROXY protocol support for the TCP server.
//!
//! A layer-4 proxy that relays connections to a pgwire server can prepend a
//! [PROXY protocol](http://www.haproxy.org/download/3.1/doc/proxy-protocol.txt)
//! header describing the original connection. [`ensure_proxy_protocol`] reads
//! and validates that header on a freshly accepted socket, before anything else
//! is read from it, and hands the socket back as a [`ProxiedTcpStream`] that
//! [`process_socket`](super::process_socket) accepts:
//!
//! ```no_run
//! # use std::sync::Arc;
//! # use pgwire::api::PgWireServerHandlers;
//! # use pgwire::tokio::{ProxyProtocolConfig, ensure_proxy_protocol, process_socket};
//! # async fn run<H: PgWireServerHandlers>(socket: tokio::net::TcpStream, handlers: Arc<H>) -> std::io::Result<()> {
//! # let config = ProxyProtocolConfig::default();
//! let socket = ensure_proxy_protocol(socket, &config).await?;
//! // `socket.proxy_header()` is available for logging before any traffic is processed.
//! process_socket(socket, None, handlers).await
//! # }
//! ```
//!
//! Headers are only accepted from the networks listed in
//! [`ProxyProtocolConfig::trusted_networks`]. The default configuration trusts
//! nobody, so enabling the protocol is always an explicit act. Sockets passed
//! to [`process_socket`](super::process_socket) directly are never examined for
//! a PROXY header.

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use ipnet::IpNet;
use ppp::v1;
use ppp::v2;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

use crate::api::DefaultClient;
use crate::api::proxy::{ProxyCommand, ProxyHeader, ProxyTlv, ProxyVersion};

/// Default time to wait for a complete header, see
/// [`ProxyProtocolConfig::header_timeout`].
pub const DEFAULT_HEADER_TIMEOUT: Duration = Duration::from_secs(10);

/// The longest valid version 1 header line, including the CRLF.
const MAX_V1_HEADER_LENGTH: usize = 107;

/// The fixed part of a version 2 header: the 12-byte signature, version and
/// command, family and protocol, and the 16-bit length.
const V2_MIN_LENGTH: usize = 16;

const V2_SIGNATURE: [u8; 12] = [
    0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51, 0x55, 0x49, 0x54, 0x0A,
];
const V1_SIGNATURE: [u8; 5] = *b"PROXY";

/// Configuration for accepting the PROXY protocol on a listener.
///
/// The default trusts no network, so every connection is rejected until
/// [`Self::trusted_networks`] names the proxies that may
/// prepend a header. Dedicate a listener to the protocol and keep it
/// unreachable for clients, for example behind a firewall or on a private
/// network.
#[derive(Debug, Clone)]
pub struct ProxyProtocolConfig {
    /// The networks proxies may connect from, as CIDR networks. Peers outside
    /// of them are rejected before anything is read.
    ///
    /// Empty by default, which rejects everyone. Use `0.0.0.0/0` and `::/0` to
    /// trust every peer of a listener that is protected by other means.
    /// IPv4-mapped IPv6 addresses are matched as IPv4, so an IPv4 network also
    /// covers a proxy seen through a dual-stack socket.
    pub trusted_networks: Vec<IpNet>,
    /// How long to wait for a complete header. The specification recommends at
    /// least three seconds to cover a TCP retransmission.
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
    /// Creates a configuration trusting the given networks, with the default
    /// header timeout.
    pub fn new(trusted_networks: impl IntoIterator<Item = IpNet>) -> Self {
        Self {
            trusted_networks: trusted_networks.into_iter().collect(),
            ..Self::default()
        }
    }

    /// Sets how long to wait for a complete header.
    pub fn with_header_timeout(mut self, header_timeout: Duration) -> Self {
        self.header_timeout = header_timeout;
        self
    }

    /// Returns whether a peer is allowed to send a PROXY header.
    pub fn is_trusted(&self, peer: SocketAddr) -> bool {
        let ip = match peer.ip() {
            IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
            ip => ip,
        };
        self.trusted_networks
            .iter()
            .any(|network| network.contains(&ip))
    }
}

/// Reasons for rejecting a connection on a PROXY protocol listener.
///
/// Nothing is ever sent to the client in these cases; the connection is closed.
#[derive(Debug, thiserror::Error)]
pub enum ProxyProtocolError {
    /// The peer is not in [`ProxyProtocolConfig::trusted_networks`].
    #[error(
        "PROXY protocol connection rejected from untrusted address {0}: add it to \
         `trusted_networks` if it is a trusted proxy"
    )]
    UntrustedAddress(SocketAddr),
    /// The header is missing, malformed, or not strictly conformant.
    #[error("invalid PROXY protocol header: {0}")]
    InvalidHeader(String),
    /// No complete header arrived within [`ProxyProtocolConfig::header_timeout`].
    #[error("timed out waiting for a complete PROXY protocol header")]
    Timeout,
    /// Reading from the socket failed, or it was closed before a complete
    /// header arrived.
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl From<ProxyProtocolError> for io::Error {
    fn from(error: ProxyProtocolError) -> Self {
        match error {
            ProxyProtocolError::UntrustedAddress(_) => {
                io::Error::new(io::ErrorKind::PermissionDenied, error)
            }
            ProxyProtocolError::Io(source) => source,
            error => io::Error::new(io::ErrorKind::InvalidData, error),
        }
    }
}

/// A server-side TCP stream that may carry the PROXY protocol header parsed by
/// [`ensure_proxy_protocol`].
///
/// [`process_socket`](super::process_socket) and
/// [`negotiate_tls`](super::negotiate_tls) accept it. A plain `TcpStream`
/// converts into it without a header, so call sites for direct connections keep
/// working unchanged. The stream delegates [`AsyncRead`] and [`AsyncWrite`].
#[derive(Debug)]
pub struct ProxiedTcpStream {
    stream: TcpStream,
    proxy: Option<ProxyHeader>,
}

impl From<TcpStream> for ProxiedTcpStream {
    /// Wraps a direct connection, i.e. one accepted on a listener that does not
    /// use the PROXY protocol.
    fn from(stream: TcpStream) -> Self {
        Self {
            stream,
            proxy: None,
        }
    }
}

impl AsyncRead for ProxiedTcpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for ProxiedTcpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

impl ProxiedTcpStream {
    /// Wraps a stream together with an already parsed header.
    pub fn new(stream: TcpStream, proxy: Option<ProxyHeader>) -> Self {
        Self { stream, proxy }
    }

    /// Returns the parsed header, if the connection was accepted through
    /// [`ensure_proxy_protocol`].
    pub fn proxy_header(&self) -> Option<&ProxyHeader> {
        self.proxy.as_ref()
    }

    /// Returns a reference to the underlying stream.
    pub fn get_ref(&self) -> &TcpStream {
        &self.stream
    }

    /// Returns the address of the peer, i.e. the proxy for a proxied connection.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.stream.peer_addr()
    }

    /// Returns the local address of the connection.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.stream.local_addr()
    }

    /// Unwraps the stream and the header.
    pub fn into_inner(self) -> (TcpStream, Option<ProxyHeader>) {
        (self.stream, self.proxy)
    }
}

/// Reads and validates the PROXY protocol header at the start of `socket`.
///
/// The header precedes everything else on a connection, including a TLS
/// handshake or an `SSLRequest`, so this must be the first thing done with a
/// freshly accepted socket:
///
/// 1. The peer address is checked against
///    [`ProxyProtocolConfig::trusted_networks`] before
///    anything is read.
/// 2. A complete header, version 1 or 2, is awaited for at most
///    [`ProxyProtocolConfig::header_timeout`]. Only header
///    bytes are consumed: whatever the proxy pipelined behind the header stays
///    in the socket for [`process_socket`](super::process_socket).
/// 3. The header is parsed strictly; malformed input is rejected.
///
/// Nothing is sent to the client on failure; the socket is dropped, which
/// closes the connection.
pub async fn ensure_proxy_protocol(
    mut socket: TcpStream,
    config: &ProxyProtocolConfig,
) -> Result<ProxiedTcpStream, ProxyProtocolError> {
    let peer = socket.peer_addr()?;
    if !config.is_trusted(peer) {
        return Err(ProxyProtocolError::UntrustedAddress(peer));
    }

    let header = tokio::time::timeout(config.header_timeout, read_header(&mut socket))
        .await
        .map_err(|_| ProxyProtocolError::Timeout)??;

    Ok(ProxiedTcpStream {
        stream: socket,
        proxy: Some(header),
    })
}

/// Peeks at the socket until a complete header has been seen, then consumes
/// exactly that header.
///
/// Peeking instead of reading keeps any bytes pipelined behind the header in
/// the socket, which a TLS handshake depends on. Peeked bytes are only consumed
/// once they are known to be part of the header; consuming them at that point
/// empties the receive buffer, so the next peek waits for more instead of
/// spinning.
async fn read_header(socket: &mut TcpStream) -> Result<ProxyHeader, ProxyProtocolError> {
    // The header as seen so far, of which `consumed` bytes have been read.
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
            HeaderProgress::Complete(length) => {
                // Consume the rest of the header; anything behind it stays in the socket.
                socket
                    .read_exact(&mut peek_buf[..length - consumed])
                    .await?;
                return parse_header(&header[..length]);
            }
            HeaderProgress::Incomplete(min_length) => {
                // Everything seen so far belongs to the header: consume it.
                socket.read_exact(&mut peek_buf[..n]).await?;
                consumed = header.len();
                if min_length > peek_buf.len() {
                    peek_buf.resize(min_length, 0);
                }
            }
        }
    }
}

/// What the bytes seen so far say about the header.
#[derive(Debug, PartialEq, Eq)]
enum HeaderProgress {
    /// A complete header of this many bytes is available.
    Complete(usize),
    /// At least this many bytes are needed before the header can be decoded.
    Incomplete(usize),
}

/// Decides whether `buf` starts with a complete header, needs more bytes, or
/// cannot be a header at all. No address is decoded before the header is
/// complete, as the specification requires for version 1.
fn inspect(buf: &[u8]) -> Result<HeaderProgress, ProxyProtocolError> {
    if buf.starts_with(&V2_SIGNATURE) {
        if buf.len() < V2_MIN_LENGTH {
            return Ok(HeaderProgress::Incomplete(V2_MIN_LENGTH));
        }
        // Fail fast on a wrong version instead of waiting for the announced body.
        let version = buf[12] >> 4;
        if version != 2 {
            return Err(invalid(format!("unsupported version {version}")));
        }
        let length = u16::from_be_bytes([buf[14], buf[15]]) as usize;
        let total = V2_MIN_LENGTH + length;
        return Ok(if buf.len() < total {
            HeaderProgress::Incomplete(total)
        } else {
            HeaderProgress::Complete(total)
        });
    }

    if V2_SIGNATURE.starts_with(buf) {
        // Too short to tell whether this is the version 2 signature.
        return Ok(HeaderProgress::Incomplete(buf.len() + 1));
    }

    if buf.starts_with(&V1_SIGNATURE) {
        // The line must be terminated within the first 107 bytes.
        let limit = buf.len().min(MAX_V1_HEADER_LENGTH);
        let line = &buf[..limit];
        if let Some(end) = find_crlf(line) {
            return Ok(HeaderProgress::Complete(end + 2));
        }
        // Without the CRLF, no other control byte can be part of a valid line;
        // a trailing CR may still turn into the terminator.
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

    if V1_SIGNATURE.starts_with(buf) {
        return Ok(HeaderProgress::Incomplete(buf.len() + 1));
    }

    Err(invalid("not a PROXY protocol header"))
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|window| window == b"\r\n")
}

fn invalid(reason: impl Into<String>) -> ProxyProtocolError {
    ProxyProtocolError::InvalidHeader(reason.into())
}

/// Parses a complete header, version 1 or 2.
fn parse_header(buf: &[u8]) -> Result<ProxyHeader, ProxyProtocolError> {
    if buf.starts_with(&V2_SIGNATURE) {
        parse_v2(buf)
    } else if buf.starts_with(&V1_SIGNATURE) {
        parse_v1(buf)
    } else {
        Err(invalid("not a PROXY protocol header"))
    }
}

/// Parses a complete version 1 line, CRLF included.
fn parse_v1(buf: &[u8]) -> Result<ProxyHeader, ProxyProtocolError> {
    if !buf.ends_with(b"\r\n") {
        return Err(invalid("missing CRLF"));
    }
    // The line is US-ASCII with no room for control bytes. `ppp` accepts NUL
    // bytes in the tail of an `UNKNOWN` line, so check the bytes here.
    if let Some(byte) = buf[..buf.len() - 2]
        .iter()
        .copied()
        .find(|byte| !(0x20..=0x7E).contains(byte))
    {
        return Err(invalid(format!("unexpected byte {byte:#04x}")));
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

/// Parses a complete version 2 header, including its address block and TLVs.
fn parse_v2(buf: &[u8]) -> Result<ProxyHeader, ProxyProtocolError> {
    let header = v2::Header::try_from(buf).map_err(|error| invalid(error.to_string()))?;
    // Only streams are meaningful here; `ppp` itself accepts datagram headers.
    if header.protocol == v2::Protocol::Datagram {
        return Err(invalid("datagram connections are not supported"));
    }

    let command = match header.command {
        v2::Command::Local => ProxyCommand::Local,
        v2::Command::Proxy => ProxyCommand::Proxy,
    };
    // A LOCAL header is the proxy's own connection: its address block is ignored.
    if command == ProxyCommand::Local {
        return Ok(ProxyHeader {
            version: ProxyVersion::V2,
            command,
            client: None,
            destination: None,
            tlvs: Vec::new(),
        });
    }

    let (client, destination) = match header.addresses {
        v2::Addresses::IPv4(addresses) => tcp_address_pair(
            addresses.source_address,
            addresses.source_port,
            addresses.destination_address,
            addresses.destination_port,
        ),
        v2::Addresses::IPv6(addresses) => tcp_address_pair(
            addresses.source_address,
            addresses.source_port,
            addresses.destination_address,
            addresses.destination_port,
        ),
        // AF_UNIX addresses have no `SocketAddr` representation, and an
        // unspecified family carries nothing usable: the real endpoints apply.
        v2::Addresses::Unix(_) | v2::Addresses::Unspecified => (None, None),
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
        command,
        client,
        destination,
        tlvs,
    })
}

fn tcp_address_pair<A: Into<IpAddr>>(
    source: A,
    source_port: u16,
    destination: A,
    destination_port: u16,
) -> (Option<SocketAddr>, Option<SocketAddr>) {
    (
        Some(SocketAddr::new(source.into(), source_port)),
        Some(SocketAddr::new(destination.into(), destination_port)),
    )
}

/// Builds the per-connection state for an accepted socket, taking the client
/// address from the PROXY header when there is one.
///
/// When TLS is not terminated here (`is_secure` is false), the server name the
/// client asked for is only known from the header's `AUTHORITY` TLV, so it is
/// used as the SNI server name. A TLS handshake on this server always wins.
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

/// The host name the client sent in its TLS SNI extension, as reported by a
/// proxy that terminated TLS itself.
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
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    use crate::api::auth::StartupHandler;
    use crate::api::auth::noop::NoopStartupHandler;
    use crate::api::query::SimpleQueryHandler;
    use crate::api::results::{DataRowEncoder, FieldFormat, FieldInfo, QueryResponse, Response};
    use crate::api::store::PortalStore;
    use crate::api::{ClientInfo, ClientPortalStore, PgWireServerHandlers, Type};
    use crate::error::PgWireResult;

    use super::super::process_socket;

    // ---------- helpers ----------

    fn parse_addr(s: &str) -> SocketAddr {
        s.parse().unwrap()
    }

    fn v1_line(fields: &str) -> Vec<u8> {
        format!("PROXY {fields}\r\n").into_bytes()
    }

    fn v2_header(ver_cmd: u8, fam: u8, body: &[u8]) -> Vec<u8> {
        let mut header = V2_SIGNATURE.to_vec();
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

    /// Feeds a complete header through `inspect` and `parse_header` the way
    /// `read_header` does, and returns the header length.
    fn parse_complete(input: &[u8]) -> (usize, ProxyHeader) {
        match inspect(input).unwrap() {
            HeaderProgress::Complete(length) => {
                assert!(length <= input.len());
                (length, parse_header(&input[..length]).unwrap())
            }
            HeaderProgress::Incomplete(_) => panic!("expected a complete header"),
        }
    }

    /// Asserts that a complete header is rejected, either while inspecting or
    /// while parsing, and returns the error.
    fn assert_rejected(input: &[u8]) -> ProxyProtocolError {
        match inspect(input) {
            Err(error) => error,
            Ok(HeaderProgress::Complete(length)) => match parse_header(&input[..length]) {
                Err(error) => error,
                Ok(header) => panic!("expected rejection, got {header:?}"),
            },
            Ok(HeaderProgress::Incomplete(_)) => panic!("expected rejection, got Incomplete"),
        }
    }

    // ---------- parser ----------

    #[test]
    fn parses_v1_tcp4_tcp6_and_unknown() {
        let (length, header) =
            parse_complete(&v1_line("TCP4 10.10.10.10 192.168.30.30 42292 5433"));
        assert_eq!(length, 49);
        assert_eq!(header.version, ProxyVersion::V1);
        assert_eq!(header.command, ProxyCommand::Proxy);
        assert_eq!(header.client, Some(parse_addr("10.10.10.10:42292")));
        assert_eq!(header.destination, Some(parse_addr("192.168.30.30:5433")));
        assert!(header.tlvs.is_empty());
        assert_eq!(
            header.to_string(),
            "PROXY v1 client=10.10.10.10:42292 destination=192.168.30.30:5433"
        );

        let (_, header) = parse_complete(&v1_line("TCP6 2001:db8::1 2001:db8::2 42292 5433"));
        assert_eq!(header.version, ProxyVersion::V1);
        assert_eq!(header.client, Some(parse_addr("[2001:db8::1]:42292")));
        assert_eq!(header.destination, Some(parse_addr("[2001:db8::2]:5433")));

        let (length, header) = parse_complete(&v1_line("UNKNOWN"));
        assert_eq!(length, 15);
        assert_eq!(header.command, ProxyCommand::Proxy);
        assert_eq!(header.client, None);
        assert_eq!(header.destination, None);
        assert_eq!(header.to_string(), "PROXY v1 client=unknown");

        // Anything may follow UNKNOWN before the CRLF.
        let (_, header) = parse_complete(&v1_line("UNKNOWN anything goes"));
        assert_eq!(header.client, None);

        // Bytes after the CRLF are not part of the header: they stay in the
        // socket for the connection itself.
        assert_eq!(
            inspect(b"PROXY UNKNOWN\r\nEXTRA").unwrap(),
            HeaderProgress::Complete(15)
        );
    }

    #[test]
    fn v1_rejects_non_conformant_lines() {
        for fields in [
            "TCP4 10.0.0.1 192.168.1.1 080 5432", // leading zero in a port
            "TCP4 10.0.0.01 192.168.1.1 80 5432", // leading zero in an address
            "TCP4 10.0.0.1  192.168.1.1 80 5432", // two spaces
            "TCP4 10.0.0.1 192.168.1.1 80 5432 ", // space before CRLF
            "TCP4 10.0.0.1 192.168.1.1 80 5432 extra", // trailing field
            "TCP4 10.0.0.1 192.168.1.1 80",       // missing port
            "TCP4 10.0.0.1 192.168.1.1 80 65536", // port out of range
            "TCP4 10.0.0.1 not-an-ip 80 5432",    // bad address
            "TCP4 ::1 ::2 80 5432",               // IPv6 with TCP4
            "UDP4 10.0.0.1 192.168.1.1 80 5432",  // unsupported protocol
            "tcp4 10.0.0.1 192.168.1.1 80 5432",  // lowercase
        ] {
            let error = assert_rejected(&v1_line(fields));
            assert!(
                matches!(error, ProxyProtocolError::InvalidHeader(_)),
                "{fields:?}: {error:?}"
            );
        }

        for line in [
            &b"PROXY\r\n"[..],
            b"proxy tcp4 10.0.0.1 192.168.1.1 80 5432\r\n",
            b"PROXY TCP4 10.0.0.1 192.168.1.1 80 5432\n",
            b"PROXY TCP4 10.0.0.1 192.168.1.1 80 5432\r\r\n",
            b"PROXY UNKNOWN \0\r\n",
            b"PROXY UNKNOWN \0",
        ] {
            let error = assert_rejected(line);
            assert!(
                matches!(error, ProxyProtocolError::InvalidHeader(_)),
                "{line:?}: {error:?}"
            );
        }
    }

    #[test]
    fn v1_line_is_capped_at_107_bytes() {
        let longest = format!(
            "PROXY TCP6 {:<39} {:<39} 65535 65535\r\n",
            "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"
        );
        assert_eq!(longest.len(), 104);
        let (length, header) = parse_complete(longest.as_bytes());
        assert_eq!(length, 104);
        assert_eq!(header.client.map(|a| a.port()), Some(65535));

        let longest_unknown = format!(
            "PROXY UNKNOWN {} {} 65535 65535\r\n",
            "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"
        );
        assert_eq!(longest_unknown.len(), 107);
        assert_eq!(parse_complete(longest_unknown.as_bytes()).0, 107);

        // Without a CRLF, 107 bytes is already too long.
        let mut too_long = b"PROXY UNKNOWN ".to_vec();
        too_long.resize(107, b'x');
        assert!(matches!(
            inspect(&too_long),
            Err(ProxyProtocolError::InvalidHeader(_))
        ));
        // A CRLF at bytes 106-107 is one byte too late.
        too_long.truncate(106);
        too_long.extend_from_slice(b"\r\n");
        assert!(matches!(
            inspect(&too_long),
            Err(ProxyProtocolError::InvalidHeader(_))
        ));
        // One byte less is merely incomplete.
        too_long.truncate(106);
        assert_eq!(inspect(&too_long).unwrap(), HeaderProgress::Incomplete(107));
    }

    #[test]
    fn parses_v2_proxy_header_with_addresses_and_tlvs() {
        let mut body = tcp4_body();
        body.extend(tlv(ProxyTlv::ALPN, b"postgresql"));
        body.extend(tlv(ProxyTlv::AUTHORITY, b"db.example.com"));
        body.extend(tlv(0xE0, &[0, 255])); // application specific, preserved
        let input = v2_header(0x21, 0x11, &body);
        let (length, header) = parse_complete(&input);
        assert_eq!(length, input.len());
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
        assert_eq!(header.tlv_value(ProxyTlv::SSL), None);
        assert_eq!(
            header.to_string(),
            "PROXY v2 client=10.0.0.1:42292 destination=192.168.30.30:5433 tlvs=3"
        );

        let (_, header) = parse_complete(&v2_header(0x21, 0x21, &tcp6_body()));
        assert_eq!(header.client, Some(parse_addr("[2001:db8::1]:42292")));
        assert_eq!(header.destination, Some(parse_addr("[2001:db8::2]:5433")));
        assert!(header.tlvs.is_empty());
    }

    #[test]
    fn v2_local_and_unaddressable_headers_carry_no_client_address() {
        // LOCAL: the proxy's own connection, e.g. a health check. The body is ignored.
        let (length, header) = parse_complete(&v2_header(0x20, 0x00, &[]));
        assert_eq!(length, 16);
        assert_eq!(header.command, ProxyCommand::Local);
        assert_eq!(header.client, None);
        assert_eq!(header.destination, None);
        assert!(header.tlvs.is_empty());
        assert_eq!(header.to_string(), "PROXY v2 LOCAL");

        let (_, header) = parse_complete(&v2_header(0x20, 0x11, &tcp4_body()));
        assert_eq!(header.command, ProxyCommand::Local);
        assert_eq!(header.client, None);

        // Unspecified family and protocol.
        let (_, header) = parse_complete(&v2_header(0x21, 0x00, &[]));
        assert_eq!(header.command, ProxyCommand::Proxy);
        assert_eq!(header.client, None);

        // AF_UNIX stream: no `SocketAddr` representation, the real endpoints apply.
        let (length, header) = parse_complete(&v2_header(0x21, 0x31, &[0u8; 216]));
        assert_eq!(length, 16 + 216);
        assert_eq!(header.command, ProxyCommand::Proxy);
        assert_eq!(header.client, None);
    }

    #[test]
    fn v2_rejects_invalid_headers() {
        fn rejected(ver_cmd: u8, fam: u8, body: &[u8]) {
            let error = assert_rejected(&v2_header(ver_cmd, fam, body));
            assert!(
                matches!(error, ProxyProtocolError::InvalidHeader(_)),
                "ver_cmd={ver_cmd:#04x} fam={fam:#04x}: {error:?}"
            );
        }

        rejected(0x11, 0x11, &tcp4_body()); // version 1 in a binary header
        rejected(0x22, 0x11, &tcp4_body()); // unassigned command
        rejected(0x21, 0x41, &tcp4_body()); // unassigned address family
        rejected(0x21, 0x13, &tcp4_body()); // unassigned protocol
        rejected(0x21, 0x12, &tcp4_body()); // UDP over IPv4
        rejected(0x21, 0x22, &tcp6_body()); // UDP over IPv6
        rejected(0x21, 0x32, &[0u8; 216]); // Unix datagram
        rejected(0x21, 0x11, &[1, 2, 3, 4, 5]); // shorter than the address block

        // A TLV whose length overruns the header.
        let mut body = tcp4_body();
        body.extend([0x01, 0x00, 0x05, b'x']);
        rejected(0x21, 0x11, &body);
        // Leftover bytes that do not form a TLV.
        let mut body = tcp4_body();
        body.push(0);
        rejected(0x21, 0x11, &body);

        // A truncated header is never complete.
        let input = v2_header(0x21, 0x11, &tcp4_body());
        assert_eq!(inspect(&input[..28]).unwrap(), HeaderProgress::Complete(28));
    }

    #[test]
    fn incomplete_headers_are_recognized_at_every_prefix() {
        let inputs = [
            v1_line("TCP4 10.0.0.1 192.168.30.30 42292 5433"),
            v1_line("UNKNOWN"),
            v2_header(0x21, 0x11, &tcp4_body()),
            v2_header(0x20, 0x00, &[]),
        ];
        for input in inputs {
            for n in 1..input.len() {
                assert!(
                    matches!(inspect(&input[..n]).unwrap(), HeaderProgress::Incomplete(_)),
                    "prefix of {n} bytes of {:?}",
                    String::from_utf8_lossy(&input[..n.min(20)])
                );
            }
            assert!(matches!(
                inspect(&input).unwrap(),
                HeaderProgress::Complete(length) if length == input.len()
            ));
        }

        // Bytes that cannot start either version are rejected as soon as they
        // are seen: a TLS ClientHello, an HTTP request, a StartupMessage...
        for garbage in [
            &b"G"[..],
            b"\x16\x03",
            b"PRX",
            b"\r\n\r\n\r\n",
            b"\x00\x00\x00\x08\x04\xd2\x16\x2f",
        ] {
            assert!(
                matches!(inspect(garbage), Err(ProxyProtocolError::InvalidHeader(_))),
                "{garbage:?}"
            );
        }
        // ...while a lone "\r" may still become a version 2 signature.
        assert_eq!(inspect(b"\r").unwrap(), HeaderProgress::Incomplete(2));
    }

    // ---------- configuration and errors ----------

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

        let config =
            ProxyProtocolConfig::new(["0.0.0.0/0".parse().unwrap(), "::/0".parse().unwrap()]);
        assert!(config.is_trusted(parse_addr("203.0.113.1:1")));
        assert!(config.is_trusted(parse_addr("[2001:db8::1]:1")));
    }

    #[test]
    fn errors_convert_to_io_errors() {
        let error: io::Error =
            ProxyProtocolError::UntrustedAddress(parse_addr("10.0.0.1:1")).into();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert!(error.to_string().contains("trusted_networks"));

        let error: io::Error = ProxyProtocolError::InvalidHeader("bad".into()).into();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        let error: io::Error = ProxyProtocolError::Timeout.into();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        let error: io::Error =
            ProxyProtocolError::Io(io::Error::new(io::ErrorKind::ConnectionReset, "reset")).into();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
    }

    // ---------- reader ----------

    const STARTUP_BYTES: &[u8] = &[0x00, 0x00, 0x00, 0x09, 0x00, 0x03, 0x00, 0x00, 0x00];
    const SSL_REQUEST_BYTES: &[u8] = &[0x00, 0x00, 0x00, 0x08, 0x04, 0xD2, 0x16, 0x2F];

    async fn connect(addr: SocketAddr) -> TcpStream {
        TcpStream::connect(addr).await.unwrap()
    }

    /// Accepts one connection, validates its header, reads everything that
    /// follows the header until the client closes its write side, and replies
    /// with the number of bytes read (as a single byte) to exercise writes.
    async fn accept_with_proxy(
        config: ProxyProtocolConfig,
    ) -> (
        SocketAddr,
        JoinHandle<Result<(ProxyHeader, Vec<u8>), ProxyProtocolError>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = ensure_proxy_protocol(socket, &config).await?;
            let header = socket.proxy_header().cloned().unwrap();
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
            socket.write_all(&[rest.len() as u8]).await.unwrap();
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

        let mut ack = [0u8; 1];
        client.read_exact(&mut ack).await.unwrap();
        assert_eq!(ack[0] as usize, STARTUP_BYTES.len());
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
            server.await.unwrap(),
            Err(ProxyProtocolError::UntrustedAddress(untrusted)) if untrusted.ip() == peer.ip()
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
            server.await.unwrap(),
            Err(ProxyProtocolError::InvalidHeader(_))
        ));

        // ...and a PostgreSQL client that bypassed the proxy.
        let (addr, server) = accept_with_proxy(trust_localhost()).await;
        let mut client = connect(addr).await;
        client.write_all(STARTUP_BYTES).await.unwrap();
        assert_closed_without_reply(&mut client).await;
        assert!(matches!(
            server.await.unwrap(),
            Err(ProxyProtocolError::InvalidHeader(_))
        ));

        // A version 1 binary header is rejected without waiting for its body.
        let (addr, server) = accept_with_proxy(trust_localhost()).await;
        let mut client = connect(addr).await;
        let mut input = V2_SIGNATURE.to_vec();
        input.extend_from_slice(&[0x11, 0x11, 0xff, 0xff]);
        client.write_all(&input).await.unwrap();
        assert_closed_without_reply(&mut client).await;
        match server.await.unwrap() {
            Err(ProxyProtocolError::InvalidHeader(reason)) => {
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
            server.await.unwrap(),
            Err(ProxyProtocolError::Timeout)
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

        match server.await.unwrap() {
            Err(ProxyProtocolError::Io(error)) => {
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

    /// Trust auth with a one-row answer to any query, recording what the
    /// handler sees of the connection.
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

    /// Accepts connections on a PROXY protocol listener and processes them
    /// with `process_socket`, plaintext.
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

    /// Connects, sends the header (if any) pipelined with a startup message
    /// and a query, waits for the reply and returns the client's local address.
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

        use super::super::super::tests::{
            install_test_crypto_provider, load_test_server_config, make_test_client_connector,
        };

        /// Accepts connections on a PROXY protocol listener and processes them
        /// with `process_socket`, with TLS terminated by pgwire.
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

        /// Sends the header pipelined with an SSLRequest, performs the TLS
        /// handshake, then startup and a query inside TLS.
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
