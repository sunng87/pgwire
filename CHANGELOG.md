# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic
Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `PgWireError::PortalAlreadyCompleted` with SQLSTATE `55000`, returned when
  executing a portal that has already run to completion.
- `Portal::finish()`, which marks a portal complete without a row stream. It
  is the counterpart of `Portal::start()` for commands like `UPDATE`.

### Fixed

- The default `ExtendedQueryHandler` no longer executes a completed portal a
  second time. After `Execute` sends `CommandComplete` for a non-row command,
  the portal is marked finished, so another `Execute` on the same portal (or
  one already drained to `CommandComplete`) answers `55000 portal "p" cannot
  be run` instead of calling `do_query` again, which could apply the same
  write twice without a new `Bind`. Like PostgreSQL, the finished portal stays
  describable and closable until `Close` or `Sync`. [#540]

## [0.45.0] - 2026-12-30

### Added

- `CopyResponse::with_row_count(n)` sets the logical row count reported in
  `COPY n` for COPY OUT and COPY BOTH, overriding message counting and
  `with_header()` without changing the stream.
- `SimpleOidcValidator::with_audience`, which sets the audience (`aud` claim)
  tokens must be issued for.
- `FromStr` for the format option types `ByteaOutput`, `DateStyleOrder`,
  `DateStyleDisplayStyle`, `IntervalStyle` and `ExtraFloatDigits`, so values
  can be parsed with `"hex".parse::<ByteaOutput>()`. The existing
  `TryFrom<&str>` impls are kept and delegate to it.
- `DecodeContext::authentication_in_progress`, which limits frontend frames to
  the size of a password message while set. The server sets it from the
  `AuthenticationInProgress` connection state.

### Changed

- Breaking: `send_copy_both_response(client, response, extended)` now takes
  the query protocol flag and returns a `CopyBothState` that preserves the
  response's header and row count settings. Pass `false` for simple queries
  or `true` for extended queries, then install the returned state with
  `PgWireConnectionState::CopyBothInProgress`.
- Breaking: binary COPY OUT no longer appends a PGCOPY trailer. Native binary
  streams must supply the final `0xffff` field count themselves. If sent as a
  separate `CopyData` message, use `CopyResponse::with_row_count(n)` with the
  number of data rows. Other binary formats need no opt-out. Removed
  `CopyEncoder::finish_copy_binary()` and `CopyResponse::without_binary_trailer()`.
- Breaking: text format `f32`/`f64` infinities are now `Infinity` /
  `-Infinity`, as
  PostgreSQL sends them, instead of `inf` / `-inf`. `FromSqlText` already
  accepts both. [#512]

### Fixed

- The `COPY n` command tag of COPY OUT and COPY BOTH no longer counts the
  header line as a row. Call `CopyResponse::with_header(true)` when the stream
  starts with a header line, as in text or CSV `COPY ... TO STDOUT WITH
  (HEADER)`; a header with no rows now reports `COPY 0`. [#531]
- Text format `f32`/`f64` output (`ToSqlText`, including array elements) now
  matches PostgreSQL's `float4out`/`float8out` for every `extra_float_digits`
  setting: scientific notation such as `1e+15` and `1e-05` outside the
  fixed-notation range, no trailing `.0`, the sign of `-0` kept, and `%g`
  rounding and precision when `extra_float_digits <= 0`. [#512]
- `FromSqlText` for nested arrays, such as `Vec<Option<Vec<Option<String>>>>`,
  now keeps quoted and escaped elements intact. `{{"a,b",c}}` used to decode
  to three elements instead of two.

### Security

- `SimpleOidcValidator` (feature `simple-oidc-validator`) now authorizes a
  connection only when the requested database user equals the token's `sub`
  claim, the one claim OIDC guarantees to be unique and never reassigned. It
  previously also accepted a matching `preferred_username` or `email`, which
  end users choose at the identity provider and which may be unverified, so
  any user of an identity provider with self-registration could log in as
  another database user by setting those claims. `preferred_username` and
  `email` are now returned in the validator result's `metadata` instead.
- `SimpleOidcValidator` (feature `simple-oidc-validator`) now requires the
  token's `aud` claim to match the audience set with
  `SimpleOidcValidator::with_audience`, and rejects tokens without an `aud`
  claim. It previously accepted any token signed by the configured issuer,
  whatever OAuth client the token was minted for, so a token for the same user
  issued to another client of the same identity provider could be used to log
  in. Validators created without `with_audience` now reject every token.
- Server: refuse a frontend frame larger than a password message as soon as
  its header arrives while authentication is in progress, instead of decoding
  every message type at its own limit. Previously a client that had not
  authenticated could declare a `Query`, `Parse`, `Bind` or `CopyData` frame
  of up to 1 GiB and make the server buffer it until the 60 second startup
  timeout, on every connection, with no credentials.
  [GHSA-8rj9-9hhv-8qxc]

## [0.44.0] - 2026-12-20

### Added

- Add the `pg-type-uuid` feature: text format `FromSqlText` and `ToSqlText`
  support for `uuid::Uuid`, plus binary support through `postgres-types`.
- Support the HAProxy PROXY protocol (versions 1 and 2) on the server side.
  `ensure_proxy_protocol` reads and strictly validates the header a trusted
  proxy prepends to a connection, from configured trusted networks only, and
  the client address it carries becomes `ClientInfo::socket_addr()`. The new
  `ClientInfo::proxy_header` and `ClientInfo::proxy_socket_addr` expose the
  rest of the header and the proxy's address. Rejections are reported as
  `PgWireError::ProxyProtocolError(ProxyProtocolErrorReason)`; IPv4-mapped
  IPv6 addresses are treated as IPv4, in headers and in `trusted_networks`.
  [#503]
- Server: detect client disconnects (EOF or read error, including a
  write-half shutdown) while a message is being processed. A handler can opt
  the current query in with the new `ClientInfo::set_cancel_on_disconnect`,
  e.g. for a long-running analytical query, and the server then calls
  `CancelHandler::on_cancel_request` when the client disconnects. The opt-in
  is reset once the server sends `ReadyForQuery`. [#496]
- `MAX_SCRAM_ITERATIONS`: the upper bound on SCRAM iteration counts in both
  directions. The client-side authenticator rejects server-first messages
  above it (1,000,000, matching PgBouncer 1.26.0, CVE-2026-6669): the count is
  the server's choice and the client pays for it with one PBKDF2 run, so an
  unbounded value let a malicious server stall the connecting task for
  minutes. `gen_salted_password` refuses counts above it as well, so a server
  built with pgwire never advertises a count its own client would refuse.

### Changed

- `gen_salted_password` returns `PgWireResult<Vec<u8>>` instead of panicking
  when the iteration count is outside `1..=MAX_SCRAM_ITERATIONS`. Callers
  implement `AuthSource` and already return `PgWireResult`, so this is a `?`
  at the call site.

- `process_socket` and `negotiate_tls` take `impl Into<ProxiedTcpStream>`
  instead of `TcpStream`. Existing call sites compile unchanged: a plain
  `TcpStream` converts into a `ProxiedTcpStream` without a header. [#503]
- `PgWireError` has a new variant, `ProxyProtocolError`. Exhaustive matches on
  it need a wildcard arm. [#503]

### Fixed

- Client: a SCRAM server-first message with `i=0`, or an iteration count that
  does not fit in a `u32`, panicked the client (`i=4294967296` truncated to
  `0`); it is now rejected with an error. `ServerFirst` parsing rejects `i=0`
  per RFC 5802.
- Client: the SCRAM client now verifies that the server nonce starts with its
  own client nonce and is extended by the server, as RFC 5802 §5.1 requires
  (libpq does the same). Previously a server-first message with an unrelated
  nonce was accepted.
- `DefaultClient::client_certificates` now returns the TLS client certificate
  chain captured during negotiation. [#496]

## [0.43.0] - 2026-12-05

### Added

- Add optional Jiff 1.0 support for PostgreSQL date and time types via
  `pg-type-jiff`. [#491]

### Changed

- Chrono type support is no longer enabled by default. Enable `pg-type-chrono`
  to keep using Chrono types with pgwire. [#491]
- Replace the `x509-certificate` dependency, which unconditionally pulled in
  `ring`, with RustCrypto's `x509-cert` for computing `tls-server-end-point`
  channel-binding data. The `server-api-aws-lc-rs` and `client-api-aws-lc-rs`
  backends no longer compile `ring`. [#501]

### Fixed

- Follow RFC 5929 §2 when computing `tls-server-end-point` channel-binding
  data: certificates whose signature algorithm does not imply SHA-384 or
  SHA-512 (Ed25519, SHA-224, RSA-PSS, ...) now use SHA-256 instead of being
  rejected by `configure_certificate`. ECDSA-with-SHA-512 certificates are
  also accepted now. [#501]
- Channel binding is only enabled when client is using a secure
  connection. [#495]

## [0.42.3] - 2026-11-13

### Fixed

- Return errors instead of panicking on truncated frontend and backend message
  bodies. [#483]
- Isolate message bodies during decoding so malformed frames cannot consume bytes
  from subsequent frames. [#484]

## [0.42.2] - 2026-11-09

### Fixed

- Server: refuse the connection when plaintext data arrives between the
  `SSLRequest` and the TLS handshake, instead of decoding it inside the
  encrypted session after the handshake completes (CVE-2021-23214 shape).
  [GHSA-95f6-gpr7-g65r]
  Previously, a client or an on-path attacker could pipeline a plaintext
  `Startup` and queries right after the `SSLRequest`; those messages were
  carried across the TLS upgrade and executed as if the authenticated TLS
  client had sent them, with `is_secure()` reporting `true`. Introduced in
  0.34.2.

## [0.42.1] - 2026-10-21

### Fixed

- SCRAM channel binding negotiation and proof validation, aligning with
  RFC 5802 section 6. [#476]
  - reject a `p=` gs2 channel binding flag in the client-first message
    when no server certificate is configured, or when it names a binding
    type other than `tls-server-end-point`; previously a client could
    request an unsupported channel binding on the plain `SCRAM-SHA-256`
    mechanism and still authenticate
  - reject the `y` gs2 flag when the server supports channel binding,
    preventing downgrade attacks where a MITM strips the `-PLUS`
    mechanism from the advertisement
  - reject overlong or short client proofs on the verifier-based path;
    the proof must be exactly one hash output long (32 bytes for
    SHA-256). Previously trailing bytes were silently truncated by the
    proof verification, so a valid proof with appended junk still
    authenticated

## [0.42.0] - 2026-10-20

### Added

- Composable startup authentication API. [#469]
  - `AuthMechanism`: stateful, per-connection authentication state
    machines, driven by `begin`/`next` until `AuthState::Ok` or
    `AuthState::Failed`
  - `AuthMechanismFactory`: creates a fresh mechanism per connection;
    implemented by `CleartextPasswordAuth`, `Md5PasswordAuth`, the
    `SaslMechanisms` registry, `ScramAuth` and `Oauth`
  - `AuthDriver`: reusable mechanism driver for custom `StartupHandler`
    implementations; runs the mechanism state machine and completes the
    startup protocol
- `AuthSource::get_scram_secret` returning `ScramSecret`: servers that
  only store postgres-style SCRAM verifiers (`stored_key`/`server_key`)
  can now authenticate without password material. [#469]
- `PgWireError::NoAuthenticationInProgress`, returned when a
  password-family message arrives while no authentication handshake is
  running. [#469]
- `LoginInfo` now carries the TLS context (`sni_server_name`,
  `client_certificates`), so `AuthSource` implementations can make
  certificate-based decisions
- `AuthSource` is now identity-aware (`AuthSource<I>`):
  `verify_password` delegates verification to the source and returns
  the authenticated identity (default: compare against
  `get_password`); `get_scram_secret` returns the identity alongside
  the credential.

### Changed

- `CleartextPasswordAuthStartupHandler`, `Md5PasswordAuthStartupHandler`
  and `SASLAuthStartupHandler` are now implemented over `AuthDriver` and
  the mechanism API. Per-connection authentication state no longer lives
  in the shared handler, fixing interleaved authentication state when a
  single handler serves concurrent connections. [#469]
- SCRAM parser strictness, aligning with postgres and RFC5802:
  - reject non-empty `authzid` in the client-first message
  - reject the reserved `m=` attribute in client-first and server-first
    messages
  - reject selections of non-advertised SASL mechanism names
  - verify the client-final nonce against the server-first nonce
- SCRAM proofs are now verified against the messages exactly as
  transmitted, so clients sending optional RFC5802 extensions no longer
  fail authentication. Both server and client sides.

## [0.41.1] - 2026-09-29

### Changed

- Set `tcp_nodelay` for client socket. `client-api`. [#464]
- Reject messages other than `Sync` and `Flush` during `COPY FROM STDIN`. [#465],[#466]

## [0.41.0] - 2026-09-04

### Added

- Client API: transaction status tracking. `ClientInfo::transaction_status`
  reports the status carried by the last `ReadyForQuery` message (idle, in
  transaction, or in a failed transaction), updated automatically on every
  code path: startup, simple and extended query, and the error-recovery
  drains.
- Client API: protocol version negotiation. `Config::protocol_version`
  selects the version to advertise in the startup message, defaulting to 3.0.
  Following libpq, a test version `3.9999` is available to request the newest
  minor version a server supports: the client handles the server's
  `NegotiateProtocolVersion` response (both the full 32-bit version form used
  by PostgreSQL 18+ and the minor-only form used by older servers) and adopts
  the negotiated version for the rest of the connection.

### Changed

- Breaking: `QueryParser::parse_sql` now returns
  `PgWireResult<Option<Self::Statement>>`, and `StoredStatement::parse`
  correspondingly returns `Option<StoredStatement<S>>`. `None` denotes an
  empty query: it is stored as an empty statement and executes to
  `EmptyQueryResponse`. This allows a query parser to report its own notion
  of empty query; syntactically empty queries (semicolons and whitespace
  only) are still never passed to the parser.
- Breaking: `PortalStore` now represents empty statements and portals.
  `get_statement` returns `Option<Entry<StoredStatement<S>>>` and
  `get_portal` returns `Option<Entry<Portal<S>>>`: the new `Entry::Empty`
  variant marks a name under which an empty prepared statement or portal is
  stored, alongside the new `put_empty_statement`/`put_empty_portal`
  methods. Like every `put_*`, storing an empty entry replaces whatever was
  previously stored under that name, and `rm_*`/`clear_portals` remove
  empty entries along with regular ones. `StoredStatement` and `Portal`
  themselves are unchanged — the impact is limited to `PortalStore`
  implementors and code calling `get_statement`/`get_portal` directly
  (`Entry::value` helps with the migration).
- Updated pg_interval to 0.6

### Fixed

- Extended query protocol: empty queries (a query string without any
  statement, such as `""` or `";;"`) are now handled like PostgreSQL instead
  of being dispatched to the query parser: `Parse` succeeds without calling
  `QueryParser` and stores an empty statement, `Describe` answers
  `ParameterDescription` (no parameters) + `NoData`, `Bind` succeeds
  (rejecting bound parameters with `08P01`) and stores an empty portal, and
  `Execute` returns `EmptyQueryResponse` without reaching `do_query`. An
  empty `Parse` replaces any statement previously stored under the same
  name, and `Close`/`Sync` drop empty statements and the unnamed empty
  portal like real ones. Behavior verified message-for-message against
  PostgreSQL 18.
- Client API: backend messages are now decoded with the rules of the protocol
  version the client actually advertised, instead of always 3.2. Previously a
  4-byte protocol 3.0 cancel key was decoded as `SecretKey::Bytes` instead of
  `SecretKey::I32`.

## [0.40.7] - 2026-08-12

### Fixed

- Treat semicolons-only query strings (e.g. `;;`, `;;;`, `; ;`) as empty queries
  in the simple query protocol, returning `EmptyQueryResponse` like PostgreSQL.
  Previously only the empty string and a single `;` were recognized as empty.

## [0.40.6] - 2026-08-09

### Changed

- Add strict check for count based decoding [#451]
- Combine a few socket writes into batch [#452]

## [0.40.5] - 2026-07-26

### Fixed

- Customisible type size and modifier for RowDescription [#449]

## [0.40.4] - 2026-06-29

### Fixed

- Panic when retrieve mTLS client ceritificates [#446]

## [0.40.3] - 2026-06-18

### Changed

- Revert `pg_interval` 0.6 update.

## [0.40.2] - 2026-06-17 (yanked)

### Fixed

- `CopyFail` message codec error. [#442]

## [0.40.1] - 2026-06-06

### Fixed

- Use full version number in protocol negotiation. [#439]
- Close socket when client sends Termination [#438]

## [0.40.0] - 2026-05-06

### Added

- APIs on `Portal` to support cursor operations. [#433]

### Changed

- Changed default PID generate use sequential number [#431]
- Switch pg_interval crate to original [#432]

### Fixed

- `Sync` message will no longer clear all portals but unnamed portal. [#433]

## [0.39.0] - 2026-04-20

### Added

- New `ConnectionManager`, `PidSecretKeyGenerator` and new
  `DefaultCancelHandler` for our high-level query cancellation support. By
  configuring `ConnectionManager` and `DefaultCancelHandler`, we will provide
  default implementation for query cancel. See `examples/cancel.rs` for
  instance. [#427]
- Add `Any` trait to `PortalStore` trait to allow downcast and usage in
  `SimpleQueryHandler` [#421]
- Add more error fields [#423]
- Add `session_extension` mechanism for extending `ClientInfo` [#409]
- Experimental client API for extended query [#250]

### Changed

- Make `StoredStatement::parse` public for writing custom `ExtendedQueryHandler`
  [#425]

## [0.38.3] - 2026-04-08

### Fixed

- Cleanup portals on SYNC message [#424]

## [0.38.2] - 2026-03-25

### Changed

- Removed size limit for ParameterDescription message [#418]

## [0.38.1] - 2026-03-18

### Added

- Client API: SCRAM authentication [#414]

### Fixed

- Added more ISO datetime string format for timestamp, timestamptz and date types [#417]
- Panic when parsing non null terminated cstring [#407]

## [0.38.0] - 2026-02-15

### Added

- CopyEncoder, PGCOPY protocol and full Copy out API support [#403]

### Fixed

- TLS handshake in client API [#400]
- ClientConfig compilation on Windows [#392]
- Resetting DecodeContext fields [#394]

### Changed

- `FromSqlText` is no longer implemented for `Vec<T>`, use `Vec<Option<T>>`
  instead [#395]
- `standard_string_conforming` is always on now [#388]

## [0.37.3] - 2026-01-23

### Fixed

- Issue with `postgres` DateStyle [#387]

## [0.37.2] - 2026-01-22

### Changed

- Add auto `FromSqlText` implementation for `Vec<Option<T>>` where T is
  `FromSqlText`. We are going to remove `FromSqlText` for `Vec<T>` in
  next breaking release due to conflicts and lack of NULL semantic. [#385]

## [0.37.1] - 2026-01-22

### Added

- New data type supported: PostGIS types [#382]
- New data type supported: Interval [#383]
- UDS server and client socket support [#381] [#379]

## [0.37.0] - 2025-12-18

### Added

- Postgres 18 OAuth Authentication support [#349]
- More `ToSqlText` implementations [#364]

### Changed

- Deprecated `finish()` and make `DataRowEncoder` reusable for a massive
  performance gain [#366]
- Parameter type and result schema functions added to `QueryParser` trait,
  for default implementation of describe statement and portal in
  ExtendedQueryHandler. This change allow us to provide postgres compatible
  default behavior for describing statement.[#356]

## Fixed

- `ToSqlText` for String array with backslash and empty strings [#361]
- `FromSqlText` for timestamps [#363]

## [0.36.3] - 2025-12-04

### Fixed

- `FromSqlText` implementation for text and bytea arrays, with backslash or
empty string [#361]
- `FromSqlText` implementation for date time when JDBC encode `.0` in timestamp
string [#363]

### Added

- `FromSqlText` implementation for timestamp array and timestamptz array. [#363]

## [0.36.2] - 2025-11-28

### Fixed

- Fixed text decoding for `NaiveTime` and `SystemTime`. [#358]

## [0.36.1] - 2025-11-24

### Changed

- Add and correct more implements of `FromSqlText`: new implementations are
  added for `Vec<Option<T>>` where T is `FromSqlText`. Corrected parsing for
  timestamp and date types. [#353]

## [0.36.0] - 2025-11-21

### Changed

- Client provided parameter types are now stored as `Vec<Option<Type>>`. If
  the OID of client provided type is 0, we use `None` here. Previously we will
  default to `UNKNOWN` type but it has different semantics. [#350]
- Extended query parameter parsing now respects format code, we will use
  `FromSqlText` to parse those types encoded as text. More type to be supported
  for `FromSqlText`. [#351]
- Unnamed portal is automatically dropped when execution finished [#348]

### Fixed

- Issue with client-api when decoding data [#347]

## [0.35.0] - 2025-11-05

### Added

- Customisible `DateStyle`, `IntervalStyle`, `extra_float_digits` support.

### Changed

- Updated `ToSqlText` and `FromSqlText` interface to include a new
  `FormatOptions` for postgres' additional options on text representation of
  some types.

## [0.34.2] - 2025-10-21

### Added

- Exposed more functions from `pgwire::tokio::server`. [#333]

### Changed

- Removed `BufReader` wrapper on socket [#332]

## [0.34.1] - 2025-10-20

### Changed

- Update `pg_type_*` feature flags to `pg-type-*` following our previous naming
  pattern. [#331]

## [0.34.0] - 2025-10-18

### Added

- Access SNI server name from `ClientInfo` [#323]
- Added encode API for `serde_json::Value`/json in postgres [#321]
- Added `Debug` to `Response` enum [#325]

### Changed

- No-op handlers now returns error [#319]
- Make `pgwire::tokio::server` public [#329]

### Fixed

- Potential busy loop with peeking data [#330]


## [0.33.0] - 2025-09-22

### Added

- Portal suspension support, aka server-side cursor in extended query. This
  feature allows client to send `Execute` with a `max_row` property to limit how
  many rows to return. Client can send further `Execute` against the same portal
  until all rows returned. [#303]

### Changed

- Simplified and removed lifetime specifier from `Response` and
  `QueryResponse`. Breaking change.
- Changed SCRAM authentication implementation. SASL is now a framework to
  support multiple authentication mechanisms. Breaking change. [#302]
- Added `Send` to client in `StartupHandler`.
- Added `Debug` requirement for `AuthSource`.

### Removed

- `scram` feature is removed, it's enabled with either of `ring` or `aws-lc-rs`
  is on.

## [0.32.1] - 2025-08-12

### Fixed

- Correct packet length check [#295]
- Potential panic on direct TLS when it is not configured [#296]
- Timeout on getting startup message on Windows [#297]

## [0.32.0] - 2025-08-07

### Added

- Added support for GSSAPI handshake. This fixes connection issue with psql 14
  homebrew on Mac. [#290]
- Added authentication timeout (60s). Unauthenticated connection will be dropped
  after timeout. [#293]
- Added validation on packet length. [#292]

### Changed

- Corrected typo for `MESSAGE_TYPE_BYTE_PASSWORD_MESSAGE_FAMILY`

## [0.31.1] - 2025-07-31

### Added

- The default implementation of `SimpleQueryHandler#on_query`,
  `ExtendedQueryHandler#on_execute` and `ExtendedQueryHandler#on_describe` and
  moved to `SimpleQueryHandler#_on_query`, `ExtendedQueryHandler#_on_execute`
  and `ExtendedQueryHandler#_on_describe`. This allows you to reuse the
  implementation in your own `on_query`/`on_execute`/`on_describe` without
  copying the code. [#287]

### Fixed

- `NegotiateProtocolVersion` code and member visibility [#288]

## [0.31.0] - 2025-07-04

### Added

- Initial support for Postgres 18 new proptocol version 3.2, and protocol
  negotiation for future protocol upgrades [#281]
- CancelRequest message and initial (unstable) API, made backend key and secret
  key configurable by user [#266] [#267]

### Changed

- Updated `PgWireServerHandlers` to use `impl trait` style return value, this
  allow us to define default implementation easier, which requires less
  boilerplate code. [#269]
- Updated message decode functions to take an additional `DecodeContext`. It
  provides some state information like protocol version, connection state, with
  which we can not decode `SslRequest`, `Startup` messages in the `decode`
  function. [#282]
- Using `arrow-pg` crate for duckdb example [#273]

## [0.30.2] - 2025-06-03

### Changed

- Add `QUOTE_CHECK` and `QUOTE_ESCAPE` back to types public APIs [#264]

## [0.30.1] - 2025-05-28

### Changed

- Set chrono version to `0.4` as we don't require features in `0.4.40`

## [0.30.0] - 2025-05-28

### Changed

- Lifetime specifier of do_query methods in query handlers, it doesn't have to
  be same with query input at all [#260]
- Provide `ClientInfo` to `QueryParser` for context-aware parsing [#263]

### Fixed

- Scram authentication failure error [#257]

## [0.29.1] - 2025-05-21

### Changed

- Released version restrictions on chrono [#259]

## [0.29.0] - 2025-05-07

### Added

- New API `client_certificates` in `ClientInfo` for retrieving clietn
  certificate information. [#255]
- A few unfinished client API. These APIs are disabled with feature gate by
  default.

### Changed

- Reverted API change for optional TLS feature introduced in 0.27. Now the API
  signature stays unchanged when TLS disabled, you will still need to pass
  `None` as `TlsAcceptor` in `process_socket`. [#228]
- Previously we treat all error as fatal internal error but some of them are due
  to client invalid input. This version corrected this and return `ERROR` for
  these type of errors. [#240]
- For direct SSL negotiation, we now check ALPN strictly. [#243]
- Changed default server_version format for compatibility. [#233]

### Fixed

- Avoid panic for `get_string` on empty buffer [#247]


## [0.28.0] - 2024-12-07

### Added

- `ErrorHandler` for centralized error processing [#222]

### Changed

- `PgWireHandlerFactory` is renamed to `PgWireServerHandlers` to avoid
  confusion. This trait doesn't require generating new instance for each
  call. [#226]

### Fixed

- Text encoding for bytea type [#224]

## [0.27.0] - 2024-11-30

### Added

- `on_flush` handler for extended query handler [#220]

### Fixed

- `Parse` message encoding [#219]

### Changed

- MSRV to 1.75
- Made TLS an optional feature. `server-api` now provides no TLS functionality
  [#218]


## [0.26.0] - 2024-11-02

### Added

- New `Response` type for transforming transaction state: `TransactionStart` and
  `TransactionEnd`. [#200]

### Fixed

- oid output for tags [#211]
- array type serialization [#212]

### Changed

- Update MSRV to 1.74
- Breaking: Rewrite `NoopStartupHandler` to be a trait. You can provide an empty
  implementation to keep original behaviour. And it's now possible to customize
  some behaviour by adding a `post_startup` implementation.

## [0.25.0] - 2024-09-28

### Fixed

- Dead-loop when client connects without send packets or sending insufficient
  bytes [#206], [#207]

### Changes

- Removed unneeded `Arc` for handler factory [#202]
- `PgWireFrontendMessage::SslRequest` now carries an optional `SslRequest`
  message where `None` indicates the client doesn't issue `SslRequest` and
  starts directly. [#207]
- Add `AwaitingSslRequest` state. [#207]

## [0.24.2] - 2024-09-14

### Fixed

- Array encoding issues for date and time types [#194]
- String array quote and escape [#198]

## [0.24.1] - 2024-08-06

### Fixed

- Codec error when decoding authentication messages [#190]
- Codec error when decoding parameters larger than 32767 [#192]
- Panic when client sends invalid authentication message type [#191]

## [0.24.0] - 2024-08-03

### Added

- `ToSqlText` support for `Decimal` [#186]
- Direct SSL startup, a new feature introduced in PostgreSQL 17. It allows
  ssl handshake once tcp connected, which saves a roundtrip on secure connection
  startup. [#189]

### Changed

- Improvement our API for COPY. [#185]
  - Added `CopyInProgress` for `PgWireConnectionState` to track connection in
    COPY
  - Changed `on_copy_fail` in `CopyHandler` to return an `Error` as Postgres
    document specified.
  - Corrected behaviour for error handling when COPY is initialized via extended
    subprotocol.

## [0.23.0] - 2024-06-14

### Added

- New `CopyHandler` API for processing postgres `COPY`-in operations.

### Changed

- Updated the API of `pgwire::tokio::process_socket` to accept new
  `PgWireHandlerFactory` instead of each subprotocol handler individually, to
  keep API clean, also reduce some of boilerplate code.
- `MakeHandler` trait and its implementation are removed. You will need to
  implement those logic with new `PgWireHandlerFactory`. For stateful handlers,
  like most `ExtenededQueryHandler` implementations, it need to be created for
  every call to `extended_query_handler`. For stateless ones, it can be cached.

### Fixed

- Include API usage on random nonce generate [#182]


## [0.22.0] - 2024-04-29

### Changed

- SCRAM authenticator is now an optional feature that is turned off by
  default. To use SCRAM authenticator, add feature flag `scram`. [#180]
- `aws-lc-rs` based crypto backend is the default when using TLS or SCRAM. Use
  `default-features=false` and `server-api-ring` to use the ring backend. [#179]
- Use `default-features=false` if you only uses message codecs from this
  library. [#177]
- BREAKING CHANGE: ready state code is now presented in enum
  `TransactionStatus`. There is an update of `ReadyForQuery`'s `new`. [#176]

### Fixed

- panic when decoding SASL messages [#175]

## [0.21.0] - 2024-04-18

### Added

- You can now customize command tag for `QueryResponse`. [#173]

### Fixed

- Text representation of NULL values in array, and bool values are now fixed to
  align with postgres. [#174]

## [0.20.0] - 2024-03-17

### Changed

- Changed `do_describe` API from `ExtendedQueryHandler` to more specific
  `do_descirbe_statement` and `do_describe_portal`. This is a breaking change,
  see sqlite example for how to migrate. [#164]
- Improved performance of `DataRowEncoder`, updated how we store data in
  `DataRow`. Breaking change for message layer users. [#165] [#166]

## [0.19.2] - 2024-01-31

### Fixed

- Error on `Parse` command when using pgcli client [#152]
- Remove `'static` bound for handler implementations [#149]

## [0.19.1] - 2024-01-14

### Fixed

- Simple query client blocks on error [#148]

## [0.19.0] - 2024-01-08

### Changed

- Updated `Tag` constructors for including ObjectID. [#147]
- Removed some getters and setters, use direct field access. [#144]

### Fixed

- Message sequences fixes [#145] [#146]

## [0.18.0] - 2023-12-23

### Changed

- Associated `PortalStore` to client as how PostgreSQL is designed. This is a
  regression design issue introduced in `0.8`.

## [0.17.0] - 2023-12-07

### Added

- Added `SslRequest` and `SslResponse` message [#116] [#117]
- Added `NotificationResponse` message for Postgres `LISTEN/NOTIFY` feature
  [#136]
- Added encoding support for array data type [#130]

### Changed

- Allow sending custom message from `SimpleQueryHandler` by changing `Client`
  reference to mutable [#133]
- Updated tokio-rustls to 0.25 [#135]
- Using `feed` for sending response [#128]

## [0.16.1] - 2023-09-28

### Fixed

- Fixed message decode for `flush` [#113]
- Add a fix for potential panic on `startup`. [#112]

## [0.16.0] - 2023-08-04

### Changed

- Changed `Portal::parameter` function to require a `&Type` argument for
  deserialization. Previously we relies on client specified types but it doesn't
  work when the client driver requires type inference on server-side. The new
  function signature allows you to provide an type. [#106]
- Changed `DefaultServerParameterProvider` API to allow modification of built-in
  parameters. [#97]

## [0.15.0] - 2023-06-23

### Added

- Codecs for `Copy` messages. [#91]

### Changed

- Made `parse_sql` from `QueryParser` an async function because some
  implementation requires async operation [#96]

## [0.14.1] - 2023-06-01

### Fixed

- Corrected how server handler responds `Sync` message. Fixed compatibility with
  rust sqlx client. #90

## [0.14.0] - 2023-05-04

### Added

- Exposed `send_describe_response` and `send_execution_response` as helper
  functions for custom `ExtendedQueryHandler` implementation.

### Changed

- `tcp_nodelay` is turned on by default within pgwire for performance
  consideration.
- Changed getters of `QueryResponse` to return owned data.

## [0.13.1] - 2023-04-30

### Added

- A new helper function `send_query_response` is added for convenience of custom
  query handler implementation

## [0.13.0] - 2023-04-08

### Added

- Message `NoData` that sends from backend when `Describe` sent on an empty
  query.
- Add `EmptyQuery` to `Response` enum to represent response for empty query.
- Add `no_data` constructor to `DescribeResponse` for empty query.

### Changed

- Improved empty query check for `SimpleQueryHandler`. #75

## [0.12.0] - 2023-03-26

### Added

- `ToSqlText` trait and default implementation for some types. This trait is
  similar to `ToSql` from `postgres-types` package. It provide text format
  encoding while `ToSql` are binary by default.

### Changed

- Updated `DataRowEncoder` encode API with unified `encode_field` for both
  binary and text encoding. `DataRowEncoder::new` now accepts
  `Arc<Vec<FieldInfo>>` instead of column count. The encoder now has type and
  format information for each column. `encode_field` no longer requires `Type`
  and `FieldFormat`. A new `encode_field_with_type_and_format` is provided for
  custom use-case.
- Updated `do_describe` API from `ExtendedQueryHandler` to include full
  information about requested `Statement` or `Portal`.
- `query_response` function is replaced by `QueryResponse::new`

## [0.11.1] - 2023-02-26

### Fixed

- lifetime binding in `on_query` functions if the implementation has its own
  lifetime specifier

## [0.11.0] - 2023-02-26

Further improve extended query support. Now the server can respond statement
describe correctly.

### Added

- Add some docs.
- Add `integer_datetimes` parameter on startup so clients like jdbc will parse
  time types as integer.
- `DescribeResponse` that contains information for both `ParameterDescription`
  and `RowDescription`.

### Changed

- Update `do_describe` of `ExtendedQueryHandler`. Add new bool argument
  `inference_parameters` to check if parameter types from statement is required
  to return.
- Updated resultset `Response::QueryResponse` lifetime from `'static` to portal
  or query string, this allows reference of portal in stream.

### Fixed

- The default implementation of `ExtendedQueryHandler` now correctly responds
  `Close` message with `CloseComplete`
- Correct SCRAM mechanism name in plain connection

## [0.10.0] - 2023-02-08

This release reverts design to use `MakeHandler` in `process_socket`, since it
stops shared implementation between `StartupHandler` and query handlers.

### Changed

- Update `process_socket` to accept `StartupHandler`, `SimpleQueryHandler` and
  `ExtendedQueryHandler`. `MakeHandler` should be called upon new socket
  incoming. Check our updated examples for usage.
- Removed `Password`, `SASLInitialResponse` and `SASLResponse` from frontend
  message enum to avoid confusion. `PasswordMessageFamily` is now an enum that
  contains all these message forms and a raw form. This is because in postgres
  protocol, password message can only be decoded into concrete type when there
  is a context. See our MD5 and SCRAM authenticator for usage.

## [0.9.1] - 2023-02-02

Fixes compatibility with rust-postgres client's prepared statement
implementation. It sends Parse-Describe-Sync on `Client::prepare_typed`.

### Fixed

- `Parse` and `Bind` completion response is now fixed
- Responding statement describe request with parameter description, and ready
  for query

## [0.9.0] - 2023-02-01

### Changed

- Updated `QueryParser` API to provide parameter types for implementation.
- Updated `Portal` API, it now holds `Arc` reference to related
  `StoredStatement`.
- Updated `ExtendedQueryHandler::do_describe` arguments, it now takes a borrowed
  `StoredStatement`. Compared to previews API, parameter types are provided as
  well.
- Renamed `StoredStatement::type_oids()` to `parameter_types()`

## [0.8.0] - 2023-01-29

### Changed

- `ExtendedQueryHandler` trait now has two new component: `PortalStore` and
  `QueryParser`. `PortalStore` replaced statement and portal cache on
  `ClientInfo`, these data will now be cached with `PortalStore` from
  `ExtendedQueryHandler` implementation.
- A default `PortalStore` implementation, `MemPortalStore`, is provided for most
  usecase.
- `Statement` API now renamed to `StoredStatement`. The new API holds parsed
  statement from `QueryParser` implementation.
- `Portal` API, like it's statement counterpart, no longer stores statement as
  string, it shares same statement type with `StoredStatement`, `QueryParser`
  and `ExtendedQueryHandler`.
- `PasswordVerifier` and `AuthDB` are now merged into `AuthSource` API. The new
  API asks developer to fetch password and an optional salt. The password can
  either be hashed or cleattext, depends on which authentication mechanism is
  used.

### Added

- `SCRAM-SHA-256-PLUS` authentication is supported when you provide server
  certificate.
- `do_describe` is added to `ExtendedQueryHandler`, now it's possible to
  `Describe` a statement or portal without execution. The implementation is also
  required to be capable with this.
- `DefaultServerParameterProvider` implementation is provided to include minimal
  parameters for JDBC and psycopg2 working.
- `PlaceholderExtendedQueryHandler` to simplify example and demo when extended
  query is not supported.
- `Flush` message added. @penberg
