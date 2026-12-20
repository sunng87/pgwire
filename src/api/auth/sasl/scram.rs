use std::borrow::Cow;
use std::fmt;
use std::fmt::Write;
use std::num::NonZeroU32;
use std::ops::BitXor;
use std::str::{FromStr, Split};
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rustls_pki_types::{CertificateDer, pem::PemObject};
use x509_cert::Certificate;
use x509_cert::der::Decode;
use x509_cert::der::asn1::ObjectIdentifier;

use super::SaslMechanismFactory;
use crate::api::ClientInfo;
use crate::api::auth::mechanism::{AuthMechanism, AuthMechanismFactory, AuthState};
/// Re-exports client-side SCRAM authentication types.
#[cfg(feature = "client-api")]
pub use crate::api::auth::sasl::scram::client::*;
use crate::api::auth::{AuthSource, LoginInfo, Password};
use crate::error::{PgWireError, PgWireResult};
use crate::messages::startup::{Authentication, PasswordMessageFamily};
use async_trait::async_trait;

use super::SASLState;

#[cfg(feature = "_aws-lc-rs")]
use aws_lc_rs::{digest, hmac, pbkdf2};
#[cfg(all(feature = "_ring", not(feature = "_aws-lc-rs")))]
use ring::{digest, hmac, pbkdf2};

/// Default SCRAM iteration count.
pub const SCRAM_ITERATIONS: usize = 4096;

/// Maximum SCRAM iteration count supported by this crate.
///
/// The iteration count is chosen by the server: it is stored with the
/// verifier and sent in the server-first message, and the client has to run
/// PBKDF2 for that many rounds before it can answer. One bound applies in
/// both directions: the client-side authenticator rejects a server-first
/// message above it (an unbounded value lets a malicious or compromised
/// server, or an active intermediary on a connection without TLS, stall the
/// client for as long as it likes), and [`gen_salted_password`] refuses to
/// derive with a count above it, so a server built with pgwire never
/// advertises a count its own client would refuse. PostgreSQL's default is
/// 4096 rounds; the value matches the cap PgBouncer introduced in 1.26.0
/// (CVE-2026-6669).
pub const MAX_SCRAM_ITERATIONS: usize = 1_000_000;

/// SCRAM credential material used to authenticate a client.
///
/// Servers that know (or can compute) the client's salted password use
/// [`ScramSecret::SaltedPassword`]. Servers that only store a
/// postgres-style verifier
/// (`SCRAM-SHA-256$<iterations>:<salt>:<stored_key>:<server_key>`) use
/// [`ScramSecret::Verifier`] and never need access to password material.
pub enum ScramSecret {
    /// The salted password `Hi(password, salt, iterations)` and its salt.
    SaltedPassword {
        /// salt used to derive the salted password
        salt: Vec<u8>,
        /// salted password
        salted_password: Vec<u8>,
    },
    /// Postgres-style verifier: salt, iterations, stored key and server key.
    ///
    /// The client proof is verified against `stored_key` and the server
    /// signature is computed from `server_key`, so the salted password never
    /// has to be present on the server.
    Verifier {
        /// salt used to derive the verifier
        salt: Vec<u8>,
        /// iteration count used to derive the verifier
        iterations: usize,
        /// `SHA256(ClientKey)`
        stored_key: Vec<u8>,
        /// `HMAC(SaltedPassword, "Server Key")`
        server_key: Vec<u8>,
    },
}

impl fmt::Debug for ScramSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // never render key material; salt and iterations are not secret
        // (they are transmitted in the clear in the SCRAM exchange)
        match self {
            ScramSecret::SaltedPassword { salt, .. } => f
                .debug_struct("SaltedPassword")
                .field("salt", salt)
                .field("salted_password", &"<REDACTED>")
                .finish(),
            ScramSecret::Verifier {
                salt, iterations, ..
            } => f
                .debug_struct("Verifier")
                .field("salt", salt)
                .field("iterations", iterations)
                .field("stored_key", &"<REDACTED>")
                .field("server_key", &"<REDACTED>")
                .finish(),
        }
    }
}

impl ScramSecret {
    /// Derives a [`ScramSecret::Verifier`] from a salted password.
    pub fn verifier_from_salted_password(
        salt: Vec<u8>,
        salted_password: Vec<u8>,
        iterations: usize,
    ) -> Self {
        let client_key = hmac(&salted_password, b"Client Key");
        let stored_key = h(&client_key);
        let server_key = hmac(&salted_password, b"Server Key");
        Self::Verifier {
            salt,
            iterations,
            stored_key,
            server_key,
        }
    }
}

/// SCRAM authentication configuration and state.
#[derive(Debug)]
pub struct ScramAuth<I = ()> {
    auth_db: Arc<dyn AuthSource<I>>,
    authenticator: ScramServerAuth,
}

impl<I> Clone for ScramAuth<I> {
    fn clone(&self) -> Self {
        Self {
            auth_db: self.auth_db.clone(),
            authenticator: self.authenticator.clone(),
        }
    }
}

impl<I> ScramAuth<I> {
    /// Creates a new SCRAM auth instance.
    pub fn new(auth_db: Arc<dyn AuthSource<I>>) -> ScramAuth<I> {
        ScramAuth {
            auth_db,
            authenticator: ScramServerAuth::new(),
        }
    }

    /// enable channel binding (SCRAM-SHA-256-PLUS) by configuring server
    /// certificate.
    ///
    /// Original pem data is required here. We will decode pem and use the first
    /// certificate as server certificate.
    pub fn configure_certificate(&mut self, certs_pem: &[u8]) -> PgWireResult<()> {
        self.authenticator.configure_certificate(certs_pem)?;
        Ok(())
    }

    /// Set password hash iteration count, according to SCRAM RFC, a minimal of
    /// 4096 is required.
    ///
    /// Note that this implementation does not hash password, it just tells
    /// client to hash with this iteration count. You have to implement password
    /// hashing in your `AuthSource` implementation, either after fetching
    /// cleartext password, or before storing hashed password. And this number
    /// should be identical to your `AuthSource` implementation.
    pub fn set_iterations(&mut self, iterations: usize) {
        self.authenticator.set_iterations(iterations);
    }

    /// Returns `true` if channel binding is configured.
    pub fn supports_channel_binding(&self) -> bool {
        self.authenticator.supports_channel_binding()
    }

    fn mechanism_names_for_secure(&self, is_secure: bool) -> Vec<String> {
        let mut mechanisms = vec![super::SCRAM_SHA_256_METHOD.to_owned()];
        if is_secure && self.supports_channel_binding() {
            mechanisms.push(super::SCRAM_SHA_256_PLUS_METHOD.to_owned());
        }
        mechanisms
    }
}

/// Per-connection SCRAM state machine created by [`ScramAuth`].
struct ScramMechanism<I> {
    auth: ScramAuth<I>,
    state: SASLState,
    identity: Option<I>,
}

#[async_trait]
impl<I> AuthMechanism<I> for ScramMechanism<I>
where
    I: Send + 'static,
{
    async fn begin(
        &mut self,
        client: &(dyn ClientInfo + Send + Sync),
    ) -> PgWireResult<AuthState<I>> {
        Ok(AuthState::InProgress(Authentication::SASL(
            self.auth.sasl_mechanism_names_for(client),
        )))
    }

    async fn next(
        &mut self,
        client: &(dyn ClientInfo + Send + Sync),
        message: PasswordMessageFamily,
    ) -> PgWireResult<AuthState<I>> {
        let (response, new_state, identity) = self
            .auth
            .process_scram_message(client, message, &self.state)
            .await?;
        self.state = new_state;
        if let Some(identity) = identity {
            self.identity = Some(identity);
        }

        match response {
            Authentication::SASLContinue(_) => Ok(AuthState::InProgress(response)),
            Authentication::SASLFinal(_) => Ok(AuthState::Ok {
                final_message: Some(response),
                identity: self.identity.take(),
            }),
            _ => Err(PgWireError::InvalidSASLState),
        }
    }
}

impl<I> AuthMechanismFactory<I> for ScramAuth<I>
where
    I: Send + 'static,
{
    fn create(&self) -> Box<dyn AuthMechanism<I>> {
        Box::new(ScramMechanism {
            auth: self.clone(),
            state: SASLState::ScramClientFirstReceived,
            identity: None,
        })
    }
}

impl<I> SaslMechanismFactory<I> for ScramAuth<I>
where
    I: Send + 'static,
{
    fn sasl_mechanism_names(&self) -> Vec<String> {
        self.mechanism_names_for_secure(true)
    }

    fn sasl_mechanism_names_for(&self, client: &dyn ClientInfo) -> Vec<String> {
        self.mechanism_names_for_secure(client.is_secure())
    }
}

/// Compute salted password from raw password as defined in
/// [RFC5802](https://www.rfc-editor.org/rfc/rfc5802#section-3)
///
/// ```text
/// SaltedPassword  := Hi(Normalize(password), salt, i)
/// ```
///
/// This is a helper function for `AuthSource` implementation if passwords are
/// stored in cleartext.
///
/// Returns [`PgWireError::InvalidScramMessage`] unless `iters` is in
/// `1..=MAX_SCRAM_ITERATIONS`: the same bound the client-side authenticator
/// enforces on counts received from a server, so a count derived here is
/// always one a pgwire client accepts.
pub fn gen_salted_password(password: &str, salt: &[u8], iters: usize) -> PgWireResult<Vec<u8>> {
    let iterations = u32::try_from(iters)
        .ok()
        .and_then(NonZeroU32::new)
        .filter(|iterations| iterations.get() as usize <= MAX_SCRAM_ITERATIONS)
        .ok_or_else(|| {
            PgWireError::InvalidScramMessage(format!(
                "SCRAM iteration count must be in 1..={MAX_SCRAM_ITERATIONS}, got {iters}"
            ))
        })?;

    // according to postgres doc, if we failed to normalize password, use
    // original password instead of throwing error
    let normalized_pass = stringprep::saslprep(password).unwrap_or(Cow::Borrowed(password));
    let pass_bytes = normalized_pass.as_ref().as_bytes();
    Ok(hi(pass_bytes, salt, iterations))
}

/// Generates a random nonce for SCRAM authentication.
pub fn random_nonce() -> String {
    STANDARD.encode(rand::random::<[u8; 18]>())
}

impl<I> ScramAuth<I>
where
    I: Send + 'static,
{
    /// Process incoming message and return the response, the new state
    /// and, on the client-first message, the identity resolved alongside
    /// the SCRAM credential.
    pub async fn process_scram_message<C>(
        &self,
        client: &C,
        msg: PasswordMessageFamily,
        state: &SASLState,
    ) -> PgWireResult<(Authentication, SASLState, Option<I>)>
    where
        C: ClientInfo + ?Sized,
    {
        match state {
            SASLState::ScramClientFirstReceived => {
                // initial response, client_first
                let msg = msg.into_sasl_initial_response()?;

                if !self
                    .mechanism_names_for_secure(client.is_secure())
                    .iter()
                    .any(|m| m == &msg.auth_method)
                {
                    return Err(PgWireError::UnsupportedSASLAuthMethod(
                        msg.auth_method.clone(),
                    ));
                }

                let resp = msg.data.as_ref().ok_or_else(|| {
                    PgWireError::InvalidScramMessage("Empty client-first".to_owned())
                })?;

                let login_info = LoginInfo::from_client_info(client);
                let (secret, identity) = self.auth_db.get_scram_secret(&login_info).await?;

                let mut authenticator = self.authenticator.clone();
                authenticator.set_channel_binding_supported(client.is_secure());
                let (server_first, authenticator) =
                    authenticator.on_client_first_message_with_secret(resp, secret)?;

                Ok((
                    Authentication::SASLContinue(server_first.into()),
                    SASLState::ScramServerFirstSent(Box::new(authenticator)),
                    identity,
                ))
            }
            SASLState::ScramServerFirstSent(authenticator) => {
                // second response, client_final
                let resp = msg.into_sasl_response()?;
                let server_final = authenticator.on_client_final_message(&resp.data)?;

                Ok((
                    Authentication::SASLFinal(server_final.into()),
                    SASLState::Finished,
                    None,
                ))
            }
            _ => Err(PgWireError::InvalidSASLState),
        }
    }
}

/// State machine for SCRAM server-side authentication.
///
/// When a server certificate is configured via
/// [`Self::configure_certificate`], channel binding (`tls-server-end-point`) is
/// considered supported by default so low-level callers get strict RFC 5802
/// downgrade protection out of the box. Call
/// [`Self::set_channel_binding_supported`] on a per-connection clone to disable
/// channel binding on non-TLS connections.
#[derive(Debug, Clone)]
pub struct ScramServerAuth {
    /// base64 encoded certificate signature for tls-server-end-point channel binding
    server_cert_sig: Option<Arc<String>>,
    /// whether the current connection supports channel binding (e.g. TLS is active)
    channel_binding_supported: bool,
    /// iterations
    iterations: usize,
}

impl Default for ScramServerAuth {
    fn default() -> Self {
        Self::new()
    }
}

impl ScramServerAuth {
    /// Creates a new SCRAM server authenticator.
    pub fn new() -> Self {
        Self {
            server_cert_sig: None,
            channel_binding_supported: true,
            iterations: SCRAM_ITERATIONS,
        }
    }

    /// enable channel binding (SCRAM-SHA-256-PLUS) by configuring server
    /// certificate.
    ///
    /// Original pem data is required here. We will decode pem and use the first
    /// certificate as server certificate.
    pub fn configure_certificate(&mut self, certs_pem: &[u8]) -> PgWireResult<()> {
        self.server_cert_sig = Some(Arc::new(
            STANDARD.encode(compute_cert_signature(certs_pem)?),
        ));
        Ok(())
    }

    /// Sets whether the current connection supports channel binding (for
    /// example, `true` on TLS connections and `false` on plaintext connections).
    ///
    /// Channel binding is active only when both a server certificate is
    /// configured ([`Self::configure_certificate`]) and this flag is `true`.
    /// Defaults to `true` so low-level [`ScramServerAuth`] callers remain strict
    /// whenever a certificate is configured.
    pub fn set_channel_binding_supported(&mut self, supported: bool) {
        self.channel_binding_supported = supported;
    }

    /// Set password hash iteration count, according to SCRAM RFC, a minimal of
    /// 4096 is required.
    ///
    /// Note that this implementation does not hash password, it just tells
    /// client to hash with this iteration count. You have to implement password
    /// hashing in your `AuthSource` implementation, either after fetching
    /// cleartext password, or before storing hashed password. And this number
    /// should be identical to your `AuthSource` implementation.
    pub fn set_iterations(&mut self, iterations: usize) {
        self.iterations = iterations;
    }

    /// Returns `true` if channel binding is active (a server certificate is
    /// configured and channel binding is supported on the connection).
    pub fn supports_channel_binding(&self) -> bool {
        self.channel_binding_supported && self.server_cert_sig.is_some()
    }

    /// Client first message with expected username (optional) and expected password
    pub fn on_client_first_message(
        &self,
        client_first_message: &[u8],
        expected_password: Password,
    ) -> PgWireResult<(String, ScramServerAuthWaitingForClientFinal)> {
        let salt = expected_password
            .salt()
            .map(|s| s.to_vec())
            .ok_or_else(|| {
                PgWireError::InvalidScramMessage("Salt required for SCRAM auth source".to_owned())
            })?;
        let secret = ScramSecret::SaltedPassword {
            salt,
            salted_password: expected_password.password().to_vec(),
        };
        self.on_client_first_message_with_secret(client_first_message, secret)
    }

    /// Client first message with a [`ScramSecret`], which allows both
    /// salted-password based and verifier-based authentication.
    pub fn on_client_first_message_with_secret(
        &self,
        client_first_message: &[u8],
        secret: ScramSecret,
    ) -> PgWireResult<(String, ScramServerAuthWaitingForClientFinal)> {
        let client_first = ClientFirst::from_str(decode_str(client_first_message)?)?;

        // RFC 5802 section 6: upon receipt of the client-first message,
        // the server checks the gs2 channel binding flag:
        //
        // - a "p" flag must name a channel binding type the server
        //   supports (only `tls-server-end-point`, and only when a server
        //   certificate is configured and the connection is over TLS),
        //   otherwise authentication MUST fail;
        // - a "y" flag means the client believed the server does not
        //   support channel binding: if channel binding is supported on
        //   this connection (the -PLUS mechanism was advertised), this
        //   indicates a downgrade attack and authentication MUST fail.
        let channel_binding_supported = self.supports_channel_binding();
        match (
            &client_first.gs2header.c_bind_flag,
            channel_binding_supported,
        ) {
            (CBindFlag::CbName(_), false) => {
                return Err(PgWireError::InvalidScramMessage(
                    "Channel binding requested but not supported by server".to_owned(),
                ));
            }
            (CBindFlag::CbName(name), true) if name != "tls-server-end-point" => {
                return Err(PgWireError::InvalidScramMessage(format!(
                    "Unsupported channel binding type: {name}"
                )));
            }
            (CBindFlag::Y, true) => {
                return Err(PgWireError::InvalidScramMessage(
                    "Channel binding downgrade detected: server supports channel binding but client sent \"y\" gs2-cbind-flag".to_owned(),
                ));
            }
            _ => {}
        }

        // create server_first and send
        let mut new_nonce = client_first.bare.nonce.clone();
        new_nonce.push_str(random_nonce().as_str());

        let (salt, iterations) = match &secret {
            ScramSecret::SaltedPassword { salt, .. } => (salt, self.iterations),
            ScramSecret::Verifier {
                salt, iterations, ..
            } => (salt, *iterations),
        };

        let server_first = ServerFirst::new(new_nonce, STANDARD.encode(salt), iterations);

        Ok((
            server_first.to_string(),
            ScramServerAuthWaitingForClientFinal {
                server_cert_sig: if channel_binding_supported {
                    self.server_cert_sig.clone()
                } else {
                    None
                },
                secret,
                channel_binding: client_first.gs2header,
                client_first_message_bare: client_first.bare,
                server_first_message: server_first,
            },
        ))
    }
}

/// Follow-up of [`ScramServerAuth`] waiting for the client final message
#[derive(Debug)]
pub struct ScramServerAuthWaitingForClientFinal {
    server_cert_sig: Option<Arc<String>>,
    secret: ScramSecret,
    channel_binding: Gs2Header,
    client_first_message_bare: ClientFirstBare,
    server_first_message: ServerFirst,
}

impl ScramServerAuthWaitingForClientFinal {
    /// Processes the client final message and verifies the proof.
    pub fn on_client_final_message(&self, client_final_message: &[u8]) -> PgWireResult<String> {
        let client_final = ClientFinal::from_str(decode_str(client_final_message)?)?;

        let channel_binding = compute_channel_binding(
            self.server_cert_sig.as_ref().map(|s| s.as_str()),
            &self.channel_binding,
        );
        if client_final.without_proof.channel_binding != channel_binding {
            return Err(PgWireError::InvalidScramMessage(
                "Channel binding mismatch".to_owned(),
            ));
        }

        if client_final.without_proof.nonce != self.server_first_message.nonce {
            return Err(PgWireError::InvalidScramMessage(
                "Nonce mismatch".to_owned(),
            ));
        }

        match &self.secret {
            ScramSecret::SaltedPassword {
                salted_password, ..
            } => {
                let computed_client_proof = compute_client_proof(
                    salted_password,
                    &self.client_first_message_bare,
                    &self.server_first_message,
                    &client_final.without_proof,
                );
                if computed_client_proof == client_final.proof {
                    let verifier = compute_server_signature(
                        salted_password,
                        &self.client_first_message_bare,
                        &self.server_first_message,
                        &client_final.without_proof,
                    );
                    Ok(ServerFinal::Success { verifier }.to_string())
                } else {
                    Err(PgWireError::InvalidPassword(
                        self.client_first_message_bare.username.clone(),
                    ))
                }
            }
            ScramSecret::Verifier {
                stored_key,
                server_key,
                ..
            } => {
                let auth_message = format!(
                    "{},{},{}",
                    self.client_first_message_bare,
                    self.server_first_message,
                    client_final.without_proof
                );
                let client_proof = STANDARD
                    .decode(&client_final.proof)
                    .map_err(|e| PgWireError::InvalidScramMessage(e.to_string()))?;
                // ClientProof is exactly one hash output long (32 bytes
                // for SHA-256): reject short or overlong proofs instead
                // of letting `xor` silently truncate them.
                if client_proof.len() != stored_key.len() {
                    return Err(PgWireError::InvalidScramMessage(format!(
                        "Invalid client proof length: expected {}, got {}",
                        stored_key.len(),
                        client_proof.len()
                    )));
                }

                // ClientKey = ClientProof XOR ClientSignature where
                // ClientSignature = HMAC(StoredKey, AuthMessage)
                let client_signature = hmac(stored_key, auth_message.as_bytes());
                let client_key = xor(&client_proof, &client_signature);
                if h(&client_key) == *stored_key {
                    let verifier = STANDARD.encode(hmac(server_key, auth_message.as_bytes()));
                    Ok(ServerFinal::Success { verifier }.to_string())
                } else {
                    Err(PgWireError::InvalidPassword(
                        self.client_first_message_bare.username.clone(),
                    ))
                }
            }
        }
    }
}

#[cfg(feature = "client-api")]
mod client {
    use super::*;
    use crate::error::{PgWireClientError, PgWireClientResult};

    /// Client-side SCRAM authenticator.
    pub struct ScramClientAuth {
        username: String,
        password: String,
    }

    impl ScramClientAuth {
        /// Creates a new SCRAM client authenticator.
        pub fn new(username: String, password: String) -> Self {
            Self { username, password }
        }

        /// Starts authentication and build the client first message
        pub fn build_client_first(
            &self,
        ) -> PgWireClientResult<(String, ScramClientAuthWaitingForServerFirst)> {
            let username = stringprep::saslprep(&self.username)
                .map_err(|e| PgWireClientError::InvalidConfig(format!("Invalid username: {e}")))?
                .into_owned();
            let nonce = random_nonce();
            let raw = format!("n={username},r={nonce}");
            let client_first_message_bare = ClientFirstBare {
                raw,
                username,
                nonce,
            };
            let c_bind_flag = CBindFlag::N; // TODO: support channel bindings
            let channel_binding = Gs2Header {
                c_bind_flag: c_bind_flag.clone(),
                authzid: None,
            };
            let client_first_message = ClientFirst {
                gs2header: channel_binding.clone(),
                bare: client_first_message_bare.clone(),
            };
            Ok((
                client_first_message.to_string(),
                ScramClientAuthWaitingForServerFirst {
                    client_first_message_bare,
                    channel_binding,
                    password: self.password.clone(),
                },
            ))
        }
    }

    /// Follow-up of [`ScramClientAuth`] waiting for the server first message
    pub struct ScramClientAuthWaitingForServerFirst {
        client_first_message_bare: ClientFirstBare,
        channel_binding: Gs2Header,
        password: String,
    }

    impl ScramClientAuthWaitingForServerFirst {
        /// Reacts on server first message reply and build the client final message
        ///
        /// The server-first message is untrusted input: its nonce must extend
        /// the client nonce sent in the client-first message (RFC 5802
        /// section 5.1), and its iteration count must not exceed
        /// [`MAX_SCRAM_ITERATIONS`]. Violations are reported as
        /// [`PgWireClientError::ScramError`].
        pub fn build_client_final(
            &self,
            server_first_message: &[u8],
        ) -> PgWireClientResult<(String, ScramClientAuthWaitingForServerFinal)> {
            let server_first_message = ServerFirst::from_str(decode_str(server_first_message)?)?;

            // RFC 5802 section 5.1: the server nonce is the client nonce
            // followed by the server's own part. A server that does not echo
            // our nonce is not taking part in this exchange; libpq rejects
            // this as well.
            let client_nonce = &self.client_first_message_bare.nonce;
            if !server_first_message.nonce.starts_with(client_nonce)
                || server_first_message.nonce.len() == client_nonce.len()
            {
                return Err(PgWireClientError::ScramError(
                    "Server nonce does not extend the client nonce".to_owned(),
                ));
            }

            // The iteration count is the server's choice and the client pays
            // for it with one PBKDF2 run on the connecting task; refuse
            // values that would stall the connection for minutes.
            if server_first_message.iteration_count > MAX_SCRAM_ITERATIONS {
                return Err(PgWireClientError::ScramError(format!(
                    "SCRAM iteration count {} exceeds the maximum of {MAX_SCRAM_ITERATIONS}",
                    server_first_message.iteration_count
                )));
            }

            let channel_binding = compute_channel_binding(None, &self.channel_binding);
            let raw = format!("c={channel_binding},r={}", server_first_message.nonce);
            let client_final_without_proof = ClientFinalWithoutProof {
                raw,
                channel_binding: channel_binding.clone(),
                nonce: server_first_message.nonce.clone(),
            };

            let salted_password = gen_salted_password(
                &self.password,
                &STANDARD.decode(&server_first_message.salt).map_err(|e| {
                    PgWireClientError::ScramError(format!("Invalid salt base64 encoding: {e}"))
                })?,
                server_first_message.iteration_count,
            )?;
            let client_proof = compute_client_proof(
                &salted_password,
                &self.client_first_message_bare,
                &server_first_message,
                &client_final_without_proof,
            );

            let client_final_message = ClientFinal {
                without_proof: client_final_without_proof.clone(),
                proof: client_proof,
            };
            Ok((
                client_final_message.to_string(),
                ScramClientAuthWaitingForServerFinal {
                    salted_password,
                    client_first_message_bare: self.client_first_message_bare.clone(),
                    server_first_message,
                    client_final_without_proof,
                },
            ))
        }
    }

    /// Follow-up of [`ScramClientAuth`] waiting for the server final message
    pub struct ScramClientAuthWaitingForServerFinal {
        salted_password: Vec<u8>,
        client_first_message_bare: ClientFirstBare,
        server_first_message: ServerFirst,
        client_final_without_proof: ClientFinalWithoutProof,
    }

    impl ScramClientAuthWaitingForServerFinal {
        /// Verifies that the server final message is a success
        pub fn verify_server_final(&self, server_final_message: &[u8]) -> PgWireClientResult<()> {
            match ServerFinal::from_str(decode_str(server_final_message)?)? {
                ServerFinal::Success { verifier } => {
                    let expected_verifier = compute_server_signature(
                        &self.salted_password,
                        &self.client_first_message_bare,
                        &self.server_first_message,
                        &self.client_final_without_proof,
                    );
                    if expected_verifier == verifier {
                        Ok(())
                    } else {
                        Err(PgWireClientError::ScramError(
                            "Invalid verifier returned by the server".into(),
                        ))
                    }
                }
                ServerFinal::Error { value } => Err(PgWireClientError::ScramError(value)),
            }
        }
    }
}

fn compute_channel_binding(
    server_cert_sig: Option<&str>,
    client_channel_binding: &Gs2Header,
) -> String {
    match &client_channel_binding.c_bind_flag {
        CBindFlag::CbName(p) if p == "tls-server-end-point" => {
            format!(
                "{}{}",
                STANDARD.encode(client_channel_binding.to_string()),
                server_cert_sig.unwrap_or("")
            )
        }
        _ => STANDARD.encode(client_channel_binding.to_string()),
    }
}

fn compute_client_proof(
    salted_password: &[u8],
    client_first_message_bare: &ClientFirstBare,
    server_first_message: &ServerFirst,
    client_final_without_proof: &ClientFinalWithoutProof,
) -> String {
    let client_key = hmac(salted_password, b"Client Key");
    let stored_key = h(&client_key);
    let auth_msg = format!(
        "{},{},{}",
        client_first_message_bare, server_first_message, client_final_without_proof
    );
    let client_signature = hmac(&stored_key, auth_msg.as_bytes());

    STANDARD.encode(xor(&client_key, &client_signature))
}

fn compute_server_signature(
    salted_password: &[u8],
    client_first_message_bare: &ClientFirstBare,
    server_first_message: &ServerFirst,
    client_final_without_proof: &ClientFinalWithoutProof,
) -> String {
    let server_key = hmac(salted_password, b"Server Key");
    let auth_msg = format!(
        "{},{},{}",
        client_first_message_bare, server_first_message, client_final_without_proof
    );
    STANDARD.encode(hmac(&server_key, auth_msg.as_bytes()))
}

fn decode_str(data: &[u8]) -> PgWireResult<&str> {
    str::from_utf8(data).map_err(|e| PgWireError::InvalidScramMessage(e.to_string()))
}

#[derive(Debug)]
struct ClientFirst {
    gs2header: Gs2Header,
    bare: ClientFirstBare,
}

impl FromStr for ClientFirst {
    type Err = PgWireError;
    fn from_str(s: &str) -> PgWireResult<Self> {
        // client-first-message = gs2-header client-first-message-bare
        // gs2-header = gs2-cbind-flag "," [ authzid ] ","
        // authzid = "a=" saslname
        // gs2-cbind-flag = ("p=" cb-name) / "n" / "y"
        // client-first-message-bare = [reserved-mext ","] username "," nonce ["," extensions]
        // reserved-mext = "m=" 1*(value-char)
        // username = "n=" saslname
        // nonce = "r=" c-nonce [s-nonce]

        let mut parts = ScamMessageChunker::new(s);

        let c_bind_flag = match parts.next_required()? {
            "y" => CBindFlag::Y,
            "n" => CBindFlag::N,
            c_bind_flag => {
                if let Some(cb_name) = c_bind_flag.strip_prefix("p=") {
                    CBindFlag::CbName(cb_name.into())
                } else {
                    return Err(PgWireError::InvalidScramMessage(s.to_owned()));
                }
            }
        };

        let authzid = parts.next_required()?;
        if !authzid.is_empty() {
            return Err(PgWireError::InvalidScramMessage(s.to_owned()));
        }

        let username = parts.next_required()?;
        if username.starts_with("m=") {
            return Err(PgWireError::InvalidScramMessage(s.to_owned()));
        }
        let Some(username) = username.strip_prefix("n=") else {
            return Err(PgWireError::InvalidScramMessage(s.to_owned()));
        };

        let Some(nonce) = parts.next_required()?.strip_prefix("r=") else {
            return Err(PgWireError::InvalidScramMessage(s.to_owned()));
        };

        let bare = s
            .splitn(3, ',')
            .nth(2)
            .ok_or_else(|| PgWireError::InvalidScramMessage(s.to_owned()))?;

        Ok(Self {
            gs2header: Gs2Header {
                c_bind_flag,
                authzid: None,
            },
            bare: ClientFirstBare {
                raw: bare.to_owned(),
                username: username.to_owned(),
                nonce: nonce.to_owned(),
            },
        })
    }
}

impl fmt::Display for ClientFirst {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.gs2header.fmt(f)?;
        self.bare.fmt(f)
    }
}

#[derive(Debug, Clone)]
struct Gs2Header {
    c_bind_flag: CBindFlag,
    authzid: Option<String>,
}

impl fmt::Display for Gs2Header {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.c_bind_flag.fmt(f)?;
        f.write_char(',')?;
        if let Some(authzid) = &self.authzid {
            f.write_str("a=")?;
            f.write_str(authzid)?;
        }
        f.write_char(',')
    }
}

#[derive(Debug, Clone)]
enum CBindFlag {
    CbName(String),
    N,
    Y,
}

impl fmt::Display for CBindFlag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CbName(name) => {
                f.write_str("p=")?;
                f.write_str(name)
            }
            Self::N => f.write_str("n"),
            Self::Y => f.write_str("y"),
        }
    }
}

#[derive(Debug, Clone)]
struct ClientFirstBare {
    raw: String,
    username: String,
    nonce: String,
}

impl fmt::Display for ClientFirstBare {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw)
    }
}

#[derive(Debug, new)]
struct ServerFirst {
    nonce: String,
    salt: String,
    iteration_count: usize,
}

impl FromStr for ServerFirst {
    type Err = PgWireError;

    fn from_str(s: &str) -> PgWireResult<Self> {
        //  server-first-message = [reserved-mext ","] nonce "," salt "," iteration-count ["," extensions]
        // reserved-mext = "m=" 1*(value-char)
        // nonce = "r=" c-nonce [s-nonce]
        // salt = "s=" base64
        // iteration-count = "i=" posit-number

        let mut parts = ScamMessageChunker::new(s);

        let reserved_mex_or_nonce = parts.next_required()?;
        if reserved_mex_or_nonce.starts_with("m=") {
            return Err(PgWireError::InvalidScramMessage(s.to_owned()));
        }
        let nonce = reserved_mex_or_nonce;
        let Some(nonce) = nonce.strip_prefix("r=") else {
            return Err(PgWireError::InvalidScramMessage(s.to_owned()));
        };

        let Some(salt) = parts.next_required()?.strip_prefix("s=") else {
            return Err(PgWireError::InvalidScramMessage(s.to_owned()));
        };

        let Some(iteration_count) = parts.next_required()?.strip_prefix("i=") else {
            return Err(PgWireError::InvalidScramMessage(s.to_owned()));
        };
        let Ok(iteration_count) = iteration_count.parse() else {
            return Err(PgWireError::InvalidScramMessage(s.to_owned()));
        };
        // RFC 5802 defines `posit-number` without `0`, and a count of 0 is
        // undefined for PBKDF2 anyway.
        if iteration_count == 0 {
            return Err(PgWireError::InvalidScramMessage(s.to_owned()));
        }

        Ok(Self {
            nonce: nonce.to_owned(),
            salt: salt.to_owned(),
            iteration_count,
        })
    }
}

impl fmt::Display for ServerFirst {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("r=")?;
        f.write_str(&self.nonce)?;
        f.write_str(",s=")?;
        f.write_str(&self.salt)?;
        f.write_str(",i=")?;
        self.iteration_count.fmt(f)
    }
}

#[derive(Debug)]
struct ClientFinal {
    without_proof: ClientFinalWithoutProof,
    proof: String,
}

impl FromStr for ClientFinal {
    type Err = PgWireError;

    fn from_str(s: &str) -> PgWireResult<Self> {
        // client-final-message = client-final-message-without-proof "," proof
        // client-final-message-without-proof = channel-binding "," nonce ["," extensions]
        // channel-binding = "c=" base64
        // nonce = "r=" c-nonce [s-nonce]
        // proof = "p=" base64

        let proof_start = s
            .rfind(",p=")
            .ok_or_else(|| PgWireError::InvalidScramMessage(s.to_owned()))?;
        let without_proof_raw = &s[..proof_start];

        let mut parts = ScamMessageChunker::new(without_proof_raw);

        let Some(channel_binding) = parts.next_required()?.strip_prefix("c=") else {
            return Err(PgWireError::InvalidScramMessage(s.to_owned()));
        };

        let Some(nonce) = parts.next_required()?.strip_prefix("r=") else {
            return Err(PgWireError::InvalidScramMessage(s.to_owned()));
        };

        let proof = &s[proof_start + 3..];

        Ok(Self {
            without_proof: ClientFinalWithoutProof {
                raw: without_proof_raw.to_owned(),
                channel_binding: channel_binding.to_owned(),
                nonce: nonce.to_owned(),
            },
            proof: proof.to_owned(),
        })
    }
}

impl fmt::Display for ClientFinal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.without_proof.fmt(f)?;
        f.write_str(",p=")?;
        f.write_str(&self.proof)
    }
}

#[derive(Debug, Clone)]
struct ClientFinalWithoutProof {
    raw: String,
    channel_binding: String,
    nonce: String,
}

impl fmt::Display for ClientFinalWithoutProof {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw)
    }
}

#[derive(Debug, new)]
enum ServerFinal {
    Success { verifier: String },
    Error { value: String },
}

impl FromStr for ServerFinal {
    type Err = PgWireError;

    fn from_str(s: &str) -> PgWireResult<Self> {
        // server-final-message = (server-error / verifier) ["," extensions]
        // server-error = "e=" server-error-value
        // verifier = "v=" base64

        let mut parts = ScamMessageChunker::new(s);
        let next = parts.next_required()?;
        if let Some(verifier) = next.strip_prefix("v=") {
            Ok(Self::Success {
                verifier: verifier.to_owned(),
            })
        } else if let Some(value) = next.strip_prefix("e=") {
            Ok(Self::Error {
                value: value.to_owned(),
            })
        } else {
            Err(PgWireError::InvalidScramMessage(s.to_owned()))
        }
    }
}

impl fmt::Display for ServerFinal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Success { verifier } => {
                f.write_str("v=")?;
                f.write_str(verifier)
            }
            Self::Error { value } => {
                f.write_str("e=")?;
                f.write_str(value)
            }
        }
    }
}

struct ScamMessageChunker<'a> {
    message: &'a str,
    iter: Split<'a, char>,
}

impl<'a> ScamMessageChunker<'a> {
    fn new(message: &'a str) -> Self {
        Self {
            message,
            iter: message.split(','),
        }
    }

    fn next_required(&mut self) -> PgWireResult<&'a str> {
        self.iter
            .next()
            .ok_or_else(|| PgWireError::InvalidScramMessage(self.message.to_owned()))
    }
}

fn hi(normalized_password: &[u8], salt: &[u8], iterations: NonZeroU32) -> Vec<u8> {
    let mut buf = [0u8; 32];

    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        iterations,
        salt,
        normalized_password,
        &mut buf,
    );
    buf.to_vec()
}

fn hmac(key: &[u8], msg: &[u8]) -> Vec<u8> {
    let mac = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::sign(&mac, msg).as_ref().to_vec()
}

fn h(msg: &[u8]) -> Vec<u8> {
    digest::digest(&digest::SHA256, msg).as_ref().to_vec()
}

fn xor(lhs: &[u8], rhs: &[u8]) -> Vec<u8> {
    lhs.iter()
        .zip(rhs.iter())
        .map(|(l, r)| l.bitxor(r))
        .collect()
}

/// Compute the `tls-server-end-point` channel-binding data for the server
/// certificate, as defined in [RFC 5929 §2]: hash the DER-encoded certificate
/// with the hash function implied by its signature algorithm.
///
/// - SHA-1, SHA-224 and SHA-256 signatures use SHA-256 (RFC 5929 requires
///   SHA-256 in place of SHA-1 and SHA-224)
/// - SHA-384 signatures use SHA-384
/// - SHA-512 signatures use SHA-512
/// - every other signature algorithm (Ed25519, RSA-PSS, ...) uses SHA-256,
///   which is what the RFC mandates for algorithms that do not imply one of
///   the hashes above
///
/// Only the first certificate of the PEM bundle is used.
///
/// [RFC 5929 §2]: https://www.rfc-editor.org/rfc/rfc5929#section-2
fn compute_cert_signature(cert_pem: &[u8]) -> PgWireResult<Vec<u8>> {
    const SHA1_WITH_RSA: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.5");
    const SHA256_WITH_RSA: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.11");
    const SHA384_WITH_RSA: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.12");
    const SHA512_WITH_RSA: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.13");
    const ECDSA_WITH_SHA256: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10045.4.3.2");
    const ECDSA_WITH_SHA384: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10045.4.3.3");
    const ECDSA_WITH_SHA512: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10045.4.3.4");

    let der = CertificateDer::pem_slice_iter(cert_pem)
        .next()
        .ok_or_else(|| PgWireError::ApiError("no PEM certificate found".into()))?
        .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
    let cert =
        Certificate::from_der(der.as_ref()).map_err(|e| PgWireError::ApiError(Box::new(e)))?;

    let hash = match cert.signature_algorithm().oid {
        SHA1_WITH_RSA | SHA256_WITH_RSA | ECDSA_WITH_SHA256 => &digest::SHA256,
        SHA384_WITH_RSA | ECDSA_WITH_SHA384 => &digest::SHA384,
        SHA512_WITH_RSA | ECDSA_WITH_SHA512 => &digest::SHA512,
        _ => &digest::SHA256,
    };
    Ok(digest::digest(hash, der.as_ref()).as_ref().to_vec())
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_scram_secret_debug_redacts_key_material() {
        let salted = ScramSecret::SaltedPassword {
            salt: vec![1, 2, 3],
            salted_password: vec![4, 5, 6],
        };
        assert_eq!(
            format!("{salted:?}"),
            r#"SaltedPassword { salt: [1, 2, 3], salted_password: "<REDACTED>" }"#
        );

        let verifier = ScramSecret::Verifier {
            salt: vec![1, 2, 3],
            iterations: 4096,
            stored_key: vec![4, 5, 6],
            server_key: vec![7, 8, 9],
        };
        assert_eq!(
            format!("{verifier:?}"),
            r#"Verifier { salt: [1, 2, 3], iterations: 4096, stored_key: "<REDACTED>", server_key: "<REDACTED>" }"#
        );
    }

    fn bare(raw: &str) -> super::ClientFirstBare {
        super::ClientFirstBare {
            raw: raw.to_owned(),
            username: String::new(),
            nonce: String::new(),
        }
    }

    fn without_proof(raw: &str) -> super::ClientFinalWithoutProof {
        super::ClientFinalWithoutProof {
            raw: raw.to_owned(),
            channel_binding: String::new(),
            nonce: String::new(),
        }
    }

    use super::*;
    #[cfg(feature = "client-api")]
    use crate::error::PgWireClientResult;

    #[test]
    fn test_client_first_roundtrip() {
        assert_eq!(
            ClientFirst::from_str("n,,n=user,r=fyko+d2lbbFgONRv9qkxdawL")
                .unwrap()
                .to_string(),
            "n,,n=user,r=fyko+d2lbbFgONRv9qkxdawL"
        );
        assert_eq!(
            ClientFirst::from_str("y,,n=user,r=fyko+d2lbbFgONRv9qkxdawL")
                .unwrap()
                .to_string(),
            "y,,n=user,r=fyko+d2lbbFgONRv9qkxdawL"
        );
        assert_eq!(
            ClientFirst::from_str("n,,n=user,r=fyko+d2lbbFgONRv9qkxdawL")
                .unwrap()
                .to_string(),
            "n,,n=user,r=fyko+d2lbbFgONRv9qkxdawL"
        );
        assert_eq!(
            ClientFirst::from_str("p=foo,,n=user,r=fyko+d2lbbFgONRv9qkxdawL")
                .unwrap()
                .to_string(),
            "p=foo,,n=user,r=fyko+d2lbbFgONRv9qkxdawL"
        );
        assert_eq!(
            ClientFirst::from_str("n,,n=user,r=fyko+d2lbbFgONRv9qkxdawL,foo=bar")
                .unwrap()
                .to_string(),
            "n,,n=user,r=fyko+d2lbbFgONRv9qkxdawL,foo=bar"
        );
        assert!(ClientFirst::from_str("n,,m=foo,n=user,r=fyko+d2lbbFgONRv9qkxdawL").is_err());
        assert!(ClientFirst::from_str("n,a=user,n=user,r=fyko+d2lbbFgONRv9qkxdawL").is_err());
    }

    #[test]
    fn test_server_first_roundtrip() {
        assert_eq!(
            ServerFirst::from_str(
                "r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,s=QSXCR+Q6sek8bf92,i=4096"
            )
            .unwrap()
            .to_string(),
            "r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,s=QSXCR+Q6sek8bf92,i=4096"
        );
        assert!(
            ServerFirst::from_str(
                "m=foo,r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,s=QSXCR+Q6sek8bf92,i=4096"
            )
            .is_err()
        );
    }

    #[test]
    fn test_client_final_roundtrip() {
        assert_eq!(
            ClientFinal::from_str(
                "c=biws,r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,foo=bar,p=v0X8v3Bz2T0CJGbJQyF0X+HI4Ts="
            )
            .unwrap()
            .to_string(),
            "c=biws,r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,foo=bar,p=v0X8v3Bz2T0CJGbJQyF0X+HI4Ts="
        );
    }

    #[test]
    fn test_server_final_roundtrip() {
        assert_eq!(
            ServerFinal::from_str("v=rmF9pqV8S7suAoZWja4dJRkFsKQ=")
                .unwrap()
                .to_string(),
            "v=rmF9pqV8S7suAoZWja4dJRkFsKQ="
        );

        assert_eq!(
            ServerFinal::from_str("e=invalid-encoding")
                .unwrap()
                .to_string(),
            "e=invalid-encoding"
        );
    }

    #[cfg(feature = "client-api")]
    #[test]
    fn test_auth_roundtrip() -> PgWireClientResult<()> {
        assert_auth_roundtrip("test", "foo", b"bar", 12)
    }

    #[cfg(feature = "client-api")]
    #[test]
    fn test_auth_roundtrip_with_special_characters() -> PgWireClientResult<()> {
        assert_auth_roundtrip("é =", "é\n=", b"bar", 12)
    }

    #[cfg(feature = "client-api")]
    fn assert_auth_roundtrip(
        username: &str,
        password: &str,
        salt: &[u8],
        iterations: usize,
    ) -> PgWireClientResult<()> {
        let client = ScramClientAuth::new(username.into(), password.into());
        let mut server = ScramServerAuth::new();
        server.set_iterations(iterations);
        let (client_first_message, client) = client.build_client_first()?;
        let (server_first_message, server) = server.on_client_first_message(
            client_first_message.as_bytes(),
            Password::new(
                Some(salt.into()),
                gen_salted_password(password, salt, iterations)?,
            ),
        )?;
        let (client_final_message, client) =
            client.build_client_final(server_first_message.as_bytes())?;
        let server_final_message =
            server.on_client_final_message(client_final_message.as_bytes())?;
        client.verify_server_final(server_final_message.as_bytes())
    }

    #[cfg(feature = "client-api")]
    #[test]
    fn test_auth_with_bad_password() -> PgWireClientResult<()> {
        let client = ScramClientAuth::new("foo".into(), "bar".into());
        let server = ScramServerAuth::new();
        let (client_first_message, client) = client.build_client_first()?;
        let (server_first_message, server) = server.on_client_first_message(
            client_first_message.as_bytes(),
            Password::new(
                Some(b"salt".into()),
                b"baz".into(), // Another password
            ),
        )?;
        let (client_final_message, _) =
            client.build_client_final(server_first_message.as_bytes())?;
        assert!(matches!(
            server
                .on_client_final_message(client_final_message.as_bytes())
                .unwrap_err(),
            PgWireError::InvalidPassword(_)
        ));
        Ok(())
    }

    #[cfg(feature = "client-api")]
    #[test]
    fn test_auth_roundtrip_with_extensions() {
        let username = "user";
        let password = "pencil";
        let salt = b"bar".as_slice();
        let iterations = 12;
        let salted_password = gen_salted_password(password, salt, iterations).unwrap();

        let client = ScramClientAuth::new(username.into(), password.into());
        let mut server = ScramServerAuth::new();
        server.set_iterations(iterations);

        let (client_first_message, _) = client.build_client_first().unwrap();
        let extended_first = format!("{client_first_message},foo=bar");
        let (server_first_message, server) = server
            .on_client_first_message(
                extended_first.as_bytes(),
                Password::new(Some(salt.into()), salted_password.clone()),
            )
            .unwrap();

        let server_first = ServerFirst::from_str(&server_first_message).unwrap();
        let cb = compute_channel_binding(
            None,
            &Gs2Header {
                c_bind_flag: CBindFlag::N,
                authzid: None,
            },
        );
        let without_proof_raw = format!("c={cb},r={},foo=bar", server_first.nonce);
        let bare_raw = extended_first.strip_prefix("n,,").unwrap();
        let proof = compute_client_proof(
            &salted_password,
            &bare(bare_raw),
            &server_first,
            &without_proof(&without_proof_raw),
        );
        let client_final_message = format!("{without_proof_raw},p={proof}");

        let server_final_message = server
            .on_client_final_message(client_final_message.as_bytes())
            .unwrap();

        let expected_verifier = compute_server_signature(
            &salted_password,
            &bare(bare_raw),
            &server_first,
            &without_proof(&without_proof_raw),
        );
        assert_eq!(server_final_message, format!("v={expected_verifier}"));
    }

    #[cfg(feature = "client-api")]
    #[test]
    fn test_client_final_nonce_mismatch_rejected() {
        let password = "pencil";
        let salt = b"bar".as_slice();
        let iterations = 12;
        let salted_password = gen_salted_password(password, salt, iterations).unwrap();

        let client = ScramClientAuth::new("user".into(), password.into());
        let mut server = ScramServerAuth::new();
        server.set_iterations(iterations);
        let (client_first_message, _) = client.build_client_first().unwrap();
        let (server_first_message, server) = server
            .on_client_first_message(
                client_first_message.as_bytes(),
                Password::new(Some(salt.into()), salted_password.clone()),
            )
            .unwrap();

        let server_first = ServerFirst::from_str(&server_first_message).unwrap();
        let cb = compute_channel_binding(
            None,
            &Gs2Header {
                c_bind_flag: CBindFlag::N,
                authzid: None,
            },
        );
        let without_proof_raw = format!("c={cb},r=tampered-nonce");
        let bare_raw = client_first_message.strip_prefix("n,,").unwrap();
        let proof = compute_client_proof(
            &salted_password,
            &bare(bare_raw),
            &server_first,
            &without_proof(&without_proof_raw),
        );
        let client_final_message = format!("{without_proof_raw},p={proof}");

        let error = server
            .on_client_final_message(client_final_message.as_bytes())
            .unwrap_err();
        assert!(error.to_string().contains("Nonce mismatch"));
    }

    // --- server-first validation on the client (RFC 5802 section 5.1) ---------

    #[test]
    fn test_server_first_rejects_zero_iterations() {
        // RFC 5802: `iteration-count = "i=" posit-number`, and a count of 0
        // is undefined for PBKDF2. This used to panic inside `hi()`.
        assert!(ServerFirst::from_str("r=abc,s=QSXCR+Q6sek8bf92,i=0").is_err());
    }

    #[test]
    fn test_gen_salted_password_rejects_out_of_range_iterations() {
        for iterations in [
            0usize,
            MAX_SCRAM_ITERATIONS + 1,
            u32::MAX as usize + 1,
            usize::MAX,
        ] {
            let error = gen_salted_password("password", b"salt", iterations).unwrap_err();
            assert!(
                matches!(error, PgWireError::InvalidScramMessage(ref msg) if msg.contains("iteration count")),
                "expected iteration count error for {iterations}, got {error:?}"
            );
        }
        // the cap itself is accepted
        assert!(gen_salted_password("password", b"salt", MAX_SCRAM_ITERATIONS).is_ok());
    }

    /// A client waiting for the server-first message, together with the
    /// client nonce it sent.
    #[cfg(feature = "client-api")]
    fn client_waiting_for_server_first() -> (ScramClientAuthWaitingForServerFirst, String) {
        let (client_first, waiting) = ScramClientAuth::new("user".into(), "password".into())
            .build_client_first()
            .unwrap();
        let client_nonce = client_first
            .split("r=")
            .nth(1)
            .expect("client-first carries `r=<nonce>`")
            .to_owned();
        (waiting, client_nonce)
    }

    #[cfg(feature = "client-api")]
    fn server_first(nonce: &str, iterations: usize) -> Vec<u8> {
        ServerFirst::new(nonce.to_owned(), "QSXCR+Q6sek8bf92".to_owned(), iterations)
            .to_string()
            .into_bytes()
    }

    #[cfg(feature = "client-api")]
    fn build_client_final_error(
        waiting: &ScramClientAuthWaitingForServerFirst,
        server_first: &[u8],
    ) -> crate::error::PgWireClientError {
        waiting
            .build_client_final(server_first)
            .map(|_| ())
            .unwrap_err()
    }

    #[cfg(feature = "client-api")]
    #[test]
    fn test_client_rejects_iteration_count_above_cap() {
        // Values that used to stall the client for minutes (unbounded PBKDF2
        // rounds) or panic (`as u32` truncation to 0 in `hi()`)
        let (waiting, nonce) = client_waiting_for_server_first();
        for iterations in [MAX_SCRAM_ITERATIONS + 1, u32::MAX as usize + 1, usize::MAX] {
            let server_first = server_first(&format!("{nonce}server-part"), iterations);
            let error = build_client_final_error(&waiting, &server_first);
            assert!(
                matches!(error, crate::error::PgWireClientError::ScramError(ref msg) if msg.contains("iteration count")),
                "expected iteration count error for {iterations}, got {error:?}"
            );
        }
    }

    #[cfg(feature = "client-api")]
    #[test]
    fn test_client_accepts_iteration_count_at_cap() {
        let (waiting, nonce) = client_waiting_for_server_first();
        assert!(
            waiting
                .build_client_final(&server_first(
                    &format!("{nonce}server-part"),
                    MAX_SCRAM_ITERATIONS
                ))
                .is_ok()
        );
    }

    #[cfg(feature = "client-api")]
    #[test]
    fn test_client_rejects_server_nonce_without_client_prefix() {
        // RFC 5802 section 5.1: the client verifies that the server nonce
        // starts with the client nonce it sent. The nonce is what binds the
        // server-first message to this exchange.
        let (waiting, _) = client_waiting_for_server_first();
        let error = build_client_final_error(&waiting, &server_first("foreign-nonce", 4096));
        assert!(
            matches!(error, crate::error::PgWireClientError::ScramError(ref msg) if msg.contains("nonce")),
            "expected nonce error, got {error:?}"
        );
    }

    #[cfg(feature = "client-api")]
    #[test]
    fn test_client_rejects_server_nonce_without_server_part() {
        // The server must append its own nonce; echoing ours back verbatim
        // contributes no entropy to the exchange.
        let (waiting, nonce) = client_waiting_for_server_first();
        let error = build_client_final_error(&waiting, &server_first(&nonce, 4096));
        assert!(
            matches!(error, crate::error::PgWireClientError::ScramError(ref msg) if msg.contains("nonce")),
            "expected nonce error, got {error:?}"
        );
    }

    #[cfg(feature = "client-api")]
    #[test]
    fn test_client_accepts_extending_server_nonce() {
        let (waiting, nonce) = client_waiting_for_server_first();
        assert!(
            waiting
                .build_client_final(&server_first(&format!("{nonce}server-part"), 4096))
                .is_ok()
        );
    }

    #[tokio::test]
    async fn test_unsupported_mechanism_name_rejected() {
        use crate::api::SessionExtensions;
        use crate::messages::startup::SASLInitialResponse;
        use async_trait::async_trait;
        use std::collections::HashMap;
        use std::net::SocketAddr;

        struct StubClient {
            metadata: HashMap<String, String>,
            extensions: SessionExtensions,
        }

        impl ClientInfo for StubClient {
            fn socket_addr(&self) -> SocketAddr {
                "127.0.0.1:5432".parse().unwrap()
            }
            fn is_secure(&self) -> bool {
                false
            }
            fn protocol_version(&self) -> crate::messages::ProtocolVersion {
                crate::messages::ProtocolVersion::PROTOCOL3_0
            }
            fn set_protocol_version(&mut self, _v: crate::messages::ProtocolVersion) {}
            fn pid_and_secret_key(&self) -> (i32, crate::messages::startup::SecretKey) {
                (0, crate::messages::startup::SecretKey::I32(0))
            }
            fn set_pid_and_secret_key(
                &mut self,
                _pid: i32,
                _key: crate::messages::startup::SecretKey,
            ) {
            }
            fn state(&self) -> &crate::api::PgWireConnectionState {
                &crate::api::PgWireConnectionState::AuthenticationInProgress
            }
            fn set_state(&mut self, _s: crate::api::PgWireConnectionState) {}
            fn transaction_status(&self) -> crate::messages::response::TransactionStatus {
                crate::messages::response::TransactionStatus::Idle
            }
            fn set_transaction_status(&mut self, _s: crate::messages::response::TransactionStatus) {
            }
            fn metadata(&self) -> &HashMap<String, String> {
                &self.metadata
            }
            fn metadata_mut(&mut self) -> &mut HashMap<String, String> {
                &mut self.metadata
            }
            fn session_extensions(&self) -> &SessionExtensions {
                &self.extensions
            }
            #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
            fn sni_server_name(&self) -> Option<&str> {
                None
            }
            #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
            fn client_certificates<'a>(&self) -> Option<&[rustls_pki_types::CertificateDer<'a>]> {
                None
            }
        }

        #[derive(Debug)]
        struct FixedSource;

        #[async_trait]
        impl AuthSource for FixedSource {
            async fn get_password(&self, _login: &LoginInfo) -> PgWireResult<Password> {
                Ok(Password::new(
                    Some(b"salt".into()),
                    gen_salted_password("pencil", b"salt", SCRAM_ITERATIONS)?,
                ))
            }
        }

        let scram = ScramAuth::new(Arc::new(FixedSource));
        let client = StubClient {
            metadata: HashMap::from([("user".to_owned(), "foo".to_owned())]),
            extensions: SessionExtensions::new(),
        };

        let client_first = "n,,n=foo,r=clientnonce";
        for method in ["SCRAM-SHA-512", "SCRAM-SHA-256-PLUS", "ANONYMOUS"] {
            let msg = PasswordMessageFamily::SASLInitialResponse(SASLInitialResponse::new(
                method.to_owned(),
                Some(client_first.into()),
            ));
            let error = scram
                .process_scram_message(&client, msg, &SASLState::ScramClientFirstReceived)
                .await
                .unwrap_err();
            assert!(
                matches!(error, PgWireError::UnsupportedSASLAuthMethod(ref m) if m == method),
                "expected UnsupportedSASLAuthMethod for {method}, got {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_channel_binding_adds_plus_mechanism() {
        use crate::api::SessionExtensions;
        use crate::messages::startup::SASLInitialResponse;
        use async_trait::async_trait;
        use std::collections::HashMap;
        use std::net::SocketAddr;

        struct StubClient {
            metadata: HashMap<String, String>,
            extensions: SessionExtensions,
            secure: bool,
        }

        impl ClientInfo for StubClient {
            fn socket_addr(&self) -> SocketAddr {
                "127.0.0.1:5432".parse().unwrap()
            }
            fn is_secure(&self) -> bool {
                self.secure
            }
            fn protocol_version(&self) -> crate::messages::ProtocolVersion {
                crate::messages::ProtocolVersion::PROTOCOL3_0
            }
            fn set_protocol_version(&mut self, _v: crate::messages::ProtocolVersion) {}
            fn pid_and_secret_key(&self) -> (i32, crate::messages::startup::SecretKey) {
                (0, crate::messages::startup::SecretKey::I32(0))
            }
            fn set_pid_and_secret_key(
                &mut self,
                _pid: i32,
                _key: crate::messages::startup::SecretKey,
            ) {
            }
            fn state(&self) -> &crate::api::PgWireConnectionState {
                &crate::api::PgWireConnectionState::AuthenticationInProgress
            }
            fn set_state(&mut self, _s: crate::api::PgWireConnectionState) {}
            fn transaction_status(&self) -> crate::messages::response::TransactionStatus {
                crate::messages::response::TransactionStatus::Idle
            }
            fn set_transaction_status(&mut self, _s: crate::messages::response::TransactionStatus) {
            }
            fn metadata(&self) -> &HashMap<String, String> {
                &self.metadata
            }
            fn metadata_mut(&mut self) -> &mut HashMap<String, String> {
                &mut self.metadata
            }
            fn session_extensions(&self) -> &SessionExtensions {
                &self.extensions
            }
            #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
            fn sni_server_name(&self) -> Option<&str> {
                None
            }
            #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
            fn client_certificates<'a>(&self) -> Option<&[rustls_pki_types::CertificateDer<'a>]> {
                None
            }
        }

        #[derive(Debug)]
        struct FixedSource;

        #[async_trait]
        impl AuthSource for FixedSource {
            async fn get_password(&self, _login: &LoginInfo) -> PgWireResult<Password> {
                Ok(Password::new(
                    Some(b"salt".into()),
                    gen_salted_password("pencil", b"salt", SCRAM_ITERATIONS)?,
                ))
            }
        }

        let mut scram = ScramAuth::new(Arc::new(FixedSource));
        let plain_client = StubClient {
            metadata: HashMap::from([("user".to_owned(), "foo".to_owned())]),
            extensions: SessionExtensions::new(),
            secure: false,
        };
        let tls_client = StubClient {
            metadata: HashMap::from([("user".to_owned(), "foo".to_owned())]),
            extensions: SessionExtensions::new(),
            secure: true,
        };
        let client_first = "n,,n=foo,r=clientnonce";
        let plus = || {
            PasswordMessageFamily::SASLInitialResponse(SASLInitialResponse::new(
                crate::api::auth::sasl::SCRAM_SHA_256_PLUS_METHOD.to_owned(),
                Some(client_first.into()),
            ))
        };

        let error = scram
            .process_scram_message(&tls_client, plus(), &SASLState::ScramClientFirstReceived)
            .await
            .unwrap_err();
        assert!(matches!(error, PgWireError::UnsupportedSASLAuthMethod(_)));

        let cert = std::fs::read("examples/ssl/server.crt").unwrap();
        scram.configure_certificate(&cert).unwrap();

        // Plaintext connection still rejects -PLUS and does not advertise it
        let error = scram
            .process_scram_message(&plain_client, plus(), &SASLState::ScramClientFirstReceived)
            .await
            .unwrap_err();
        assert!(matches!(error, PgWireError::UnsupportedSASLAuthMethod(_)));
        assert_eq!(
            scram.sasl_mechanism_names_for(&plain_client),
            vec![crate::api::auth::sasl::SCRAM_SHA_256_METHOD.to_owned()]
        );

        let mut plain_mech = scram.create();
        assert!(matches!(
            plain_mech.begin(&plain_client).await.unwrap(),
            AuthState::InProgress(Authentication::SASL(methods))
                if methods == vec![crate::api::auth::sasl::SCRAM_SHA_256_METHOD.to_owned()]
        ));

        // TLS connection advertises and accepts -PLUS
        assert_eq!(
            scram.sasl_mechanism_names_for(&tls_client),
            vec![
                crate::api::auth::sasl::SCRAM_SHA_256_METHOD.to_owned(),
                crate::api::auth::sasl::SCRAM_SHA_256_PLUS_METHOD.to_owned(),
            ]
        );
        let mut tls_mech = scram.create();
        assert!(matches!(
            tls_mech.begin(&tls_client).await.unwrap(),
            AuthState::InProgress(Authentication::SASL(methods))
                if methods == vec![
                    crate::api::auth::sasl::SCRAM_SHA_256_METHOD.to_owned(),
                    crate::api::auth::sasl::SCRAM_SHA_256_PLUS_METHOD.to_owned(),
                ]
        ));

        scram
            .process_scram_message(&tls_client, plus(), &SASLState::ScramClientFirstReceived)
            .await
            .unwrap();
    }

    fn configured_scram_server_auth() -> ScramServerAuth {
        let mut server = ScramServerAuth::new();
        let cert = std::fs::read("examples/ssl/server.crt").unwrap();
        server.configure_certificate(&cert).unwrap();
        server
    }

    fn scram_password() -> Password {
        Password::new(
            Some(b"bar".to_vec()),
            gen_salted_password("pencil", b"bar", 12).unwrap(),
        )
    }

    #[test]
    fn test_channel_binding_rejected_when_not_configured() {
        // RFC 5802 section 6: a "p" gs2-cbind-flag must fail when the
        // server does not support the requested channel binding type.
        // Without a server certificate no binding is supported at all,
        // so every "p" client-first must be rejected.
        let server = ScramServerAuth::new();
        for client_first in [
            "p=tls-server-end-point,,n=user,r=clientnonce",
            "p=tls-unique,,n=user,r=clientnonce",
            "p=tls-exporter,,n=user,r=clientnonce",
        ] {
            let error = server
                .on_client_first_message(client_first.as_bytes(), scram_password())
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("Channel binding requested but not supported by server"),
                "expected channel binding rejection for {client_first}, got {error:?}"
            );
        }
    }

    #[test]
    fn test_unknown_channel_binding_type_rejected() {
        // With channel binding configured, only tls-server-end-point is
        // supported: unknown binding names must be rejected.
        let server = configured_scram_server_auth();
        let error = server
            .on_client_first_message(
                "p=tls-unique,,n=user,r=clientnonce".as_bytes(),
                scram_password(),
            )
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Unsupported channel binding type"),
            "expected unsupported channel binding type error, got {error:?}"
        );
    }

    #[test]
    fn test_y_flag_rejected_when_channel_binding_supported() {
        // RFC 5802 section 6: a "y" gs2-cbind-flag means the client
        // believed the server does not support channel binding. If the
        // server does (a certificate is configured and SCRAM-SHA-256-PLUS
        // is advertised), this is a downgrade indication and the server
        // MUST fail the authentication.
        let server = configured_scram_server_auth();
        let error = server
            .on_client_first_message("y,,n=user,r=clientnonce".as_bytes(), scram_password())
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Channel binding downgrade detected"),
            "expected channel binding downgrade error, got {error:?}"
        );

        // without a certificate the server indeed does not support
        // channel binding, so "y" is fine
        let server = ScramServerAuth::new();
        server
            .on_client_first_message("y,,n=user,r=clientnonce".as_bytes(), scram_password())
            .unwrap();
    }

    #[test]
    fn test_y_flag_accepted_when_channel_binding_disabled_on_connection() {
        // When a server certificate is configured on the shared authenticator
        // but a per-connection clone marks channel binding unsupported (e.g. a
        // plaintext connection), SCRAM-SHA-256-PLUS was not advertised, so "y"
        // is legitimate while "p=..." must be rejected.
        let mut server = configured_scram_server_auth();
        assert!(server.supports_channel_binding());

        server.set_channel_binding_supported(false);
        assert!(!server.supports_channel_binding());

        server
            .on_client_first_message("y,,n=user,r=clientnonce".as_bytes(), scram_password())
            .unwrap();

        let error = server
            .on_client_first_message(
                "p=tls-server-end-point,,n=user,r=clientnonce".as_bytes(),
                scram_password(),
            )
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Channel binding requested but not supported by server"),
            "expected channel binding rejection on non-TLS connection, got {error:?}"
        );
    }

    #[test]
    fn test_n_flag_accepted_with_channel_binding_configured() {
        // a client that does not support channel binding may still
        // authenticate with the non-PLUS mechanism
        let server = configured_scram_server_auth();
        server
            .on_client_first_message("n,,n=user,r=clientnonce".as_bytes(), scram_password())
            .unwrap();
    }

    fn verifier_secret() -> ScramSecret {
        let salt = b"bar".as_slice();
        let iterations = 12;
        let salted_password = gen_salted_password("pencil", salt, iterations).unwrap();
        ScramSecret::verifier_from_salted_password(salt.to_vec(), salted_password, iterations)
    }

    /// Runs a full exchange against the verifier-based secret, applying
    /// `tamper_proof` to the decoded proof bytes, and returns the
    /// `on_client_final_message` result.
    fn verifier_exchange_with_tampered_proof(
        tamper_proof: impl FnOnce(Vec<u8>) -> Vec<u8>,
    ) -> PgWireResult<String> {
        let server = ScramServerAuth::new();
        let client_first = "n,,n=user,r=clientnonce";
        let (server_first_message, server) = server
            .on_client_first_message_with_secret(client_first.as_bytes(), verifier_secret())?;
        let server_first = ServerFirst::from_str(&server_first_message)?;

        let bare_raw = client_first.strip_prefix("n,,").unwrap();
        let cb = compute_channel_binding(
            None,
            &Gs2Header {
                c_bind_flag: CBindFlag::N,
                authzid: None,
            },
        );
        let without_proof_raw = format!("c={cb},r={}", server_first.nonce);
        let client_final_without_proof = without_proof(&without_proof_raw);

        // build a valid proof from the client's salted password, then
        // apply the tampering function
        let salted_password = gen_salted_password("pencil", b"bar", 12)?;
        let client_key = hmac(&salted_password, b"Client Key");
        let stored_key = h(&client_key);
        let auth_message = format!(
            "{},{},{}",
            bare(bare_raw),
            server_first,
            client_final_without_proof
        );
        let client_signature = hmac(&stored_key, auth_message.as_bytes());
        let proof = tamper_proof(xor(&client_key, &client_signature));

        let client_final = format!("{without_proof_raw},p={}", STANDARD.encode(proof));
        server.on_client_final_message(client_final.as_bytes())
    }

    #[test]
    fn test_verifier_auth_roundtrip() {
        let server_final = verifier_exchange_with_tampered_proof(|proof| proof).unwrap();
        assert!(
            server_final.starts_with("v="),
            "expected successful server-final verifier, got {server_final}"
        );
    }

    #[test]
    fn test_verifier_rejects_overlong_proof() {
        // appending junk bytes to a valid proof must not verify: `xor`
        // used to zip-truncate overlong proofs, accepting them
        let error = verifier_exchange_with_tampered_proof(|mut proof| {
            proof.extend_from_slice(&[0xAA, 0xBB, 0xCC]);
            proof
        })
        .unwrap_err();
        assert!(
            error.to_string().contains("Invalid client proof length"),
            "expected proof length error, got {error:?}"
        );
    }

    #[test]
    fn test_verifier_rejects_short_proof() {
        let error =
            verifier_exchange_with_tampered_proof(|proof| proof[..31].to_vec()).unwrap_err();
        assert!(
            error.to_string().contains("Invalid client proof length"),
            "expected proof length error, got {error:?}"
        );
    }

    // --- tls-server-end-point channel binding (RFC 5929 §2) -------------------
    //
    // Known answers are `openssl x509 -in <cert> -outform DER | openssl dgst
    // -<hash> -binary | base64`, i.e. HASH(DER) where the hash is the one RFC
    // 5929 §2 selects from the certificate's signature algorithm. The fixtures
    // under `scram/testdata/` are throwaway self-signed certificates (public
    // halves only) created with
    // `openssl req -x509 -newkey <rsa:2048|ec|ed25519> -nodes -<-sha*> -days 3650`.

    #[test]
    fn test_compute_cert_signature_known_answers() {
        let cases: &[(&str, &[u8], &str)] = &[
            (
                "sha1WithRSAEncryption -> SHA-256",
                include_bytes!("scram/testdata/rsa-sha1.crt").as_slice(),
                "I4s4/fPTZFZUEX4jVCe7N6SWcVA4YSOn3klsrZ7mFdI=",
            ),
            (
                "sha256WithRSAEncryption -> SHA-256",
                include_bytes!("scram/testdata/rsa-sha256.crt").as_slice(),
                "DqhmQJ5dNHVqF8PoBqHLlQKtZ+xsJ5dXixcKdmvCLug=",
            ),
            (
                "ecdsa-with-SHA256 -> SHA-256",
                include_bytes!("scram/testdata/ecdsa-sha256.crt").as_slice(),
                "Jq1Rzxpu+kxs98BfEtdSeD/C2fJ6c2hyU1Acn3TR27o=",
            ),
            (
                "sha384WithRSAEncryption -> SHA-384",
                include_bytes!("scram/testdata/rsa-sha384.crt").as_slice(),
                "l9H6tWxQh30cHfQScvg4or8eYOgGB+4bpr/o7AisAGh/7IWIB6yz+HH2qz7ngcQe",
            ),
            (
                "ecdsa-with-SHA384 -> SHA-384",
                include_bytes!("scram/testdata/ecdsa-sha384.crt").as_slice(),
                "3ZYjQKB1nNfunyzxGf1km9pavPr/CioUBI89zthFchIp3ZvlhHiOrK+QrUDlAgdX",
            ),
            (
                "sha512WithRSAEncryption -> SHA-512",
                include_bytes!("scram/testdata/rsa-sha512.crt").as_slice(),
                "qiGzWmkCnvzpaGcGI8T5Ed5xODVjrfXgrIqZl3nGnYWJue/chQHBwXY+5CObxEQ20wWiWx8SGZ4O+027NtAdkw==",
            ),
            (
                "ecdsa-with-SHA512 -> SHA-512",
                include_bytes!("scram/testdata/ecdsa-sha512.crt").as_slice(),
                "X+1gSd4WlZ0Gv2Pvw1dfF3WIICulrUnBxOD4+hTZfEkN/DDCu3DcWZFX7DCqAYEICzpjCFkpgZe15/hpmhjgtQ==",
            ),
            // RFC 5929 §2: algorithms without one of the hashes above use SHA-256
            (
                "sha224WithRSAEncryption -> SHA-256",
                include_bytes!("scram/testdata/rsa-sha224.crt").as_slice(),
                "rHIXbd4EhbDfrHbWjjyjTpu1oxysk+kMWrLMbP4KWNw=",
            ),
            (
                "ED25519 -> SHA-256",
                include_bytes!("scram/testdata/ed25519.crt").as_slice(),
                "lZgLUvvswixdFfj9EAkx1YBc4802AqGQ2K2H/IVzSvo=",
            ),
        ];
        for (name, pem, expected) in cases {
            let got = compute_cert_signature(pem).unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(&STANDARD.encode(got), expected, "{name}");
        }
    }

    #[test]
    fn test_compute_cert_signature_rejects_missing_or_malformed_pem() {
        assert!(matches!(
            compute_cert_signature(b""),
            Err(PgWireError::ApiError(_))
        ));
        assert!(matches!(
            compute_cert_signature(b"not a pem"),
            Err(PgWireError::ApiError(_))
        ));
        // well-formed PEM, but the payload is not an X.509 certificate
        let bogus = format!(
            "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
            STANDARD.encode(b"hello")
        );
        assert!(matches!(
            compute_cert_signature(bogus.as_bytes()),
            Err(PgWireError::ApiError(_))
        ));
    }
}
