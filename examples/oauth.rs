/// This example shows how to use pgwire with OAuth.
/// To connect with psql:
/// 1. Install libpq-oauth: sudo apt-get install libpq-oauth
/// 2. Connect, replacing `<token-sub>` with the `sub` claim of your token: the
///    subject identifier your identity provider assigns to your account (an
///    opaque UUID on Keycloak, for instance).
///
///    psql "postgres://<token-sub>@localhost:5432/db?oauth_issuer=http://localhost:8080/realms/postgres-realm&oauth_client_id=my-app-client-id"
///
///    The issuer is served over plain http in this example, which libpq only
///    allows with PGOAUTHDEBUG=UNSAFE set.
use std::fs::File;
use std::io::{Error as IOError, ErrorKind};
use std::sync::Arc;

use pgwire::api::PgWireServerHandlers;
use pgwire::api::auth::sasl::SASLAuthStartupHandler;
use pgwire::api::auth::sasl::oauth::Oauth;
use pgwire::api::auth::simple_oidc_validator::SimpleOidcValidator;
use pgwire::api::auth::{DefaultServerParameterProvider, StartupHandler};
use pgwire::tokio::process_socket;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::crypto::aws_lc_rs;

/// configure TlsAcceptor and get server cert for SCRAM channel binding
fn setup_tls() -> Result<TlsAcceptor, IOError> {
    let cert = CertificateDer::pem_reader_iter(File::open("examples/ssl/server.crt")?)
        .collect::<Result<Vec<CertificateDer>, _>>()
        .map_err(|err| IOError::new(ErrorKind::InvalidData, err))?;

    let key = PrivateKeyDer::from_pem_reader(File::open("examples/ssl/server.key")?)
        .map_err(|err| IOError::new(ErrorKind::InvalidData, err))?;

    let config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|err| IOError::new(ErrorKind::InvalidInput, err))?
        .with_no_client_auth()
        .with_single_cert(cert, key)
        .map_err(|err| IOError::new(ErrorKind::InvalidInput, err))?;

    Ok(TlsAcceptor::from(Arc::new(config)))
}

struct DummyProcessorFactory {
    startup_handler: Arc<SASLAuthStartupHandler<DefaultServerParameterProvider>>,
}
impl PgWireServerHandlers for DummyProcessorFactory {
    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.startup_handler.clone()
    }
}

#[tokio::main]
pub async fn main() {
    let iss = "http://localhost:8080/realms/postgres-realm";
    // The audience tokens must be issued for: this server's OAuth client_id at
    // the issuer, the same value psql sends as `oauth_client_id` above. Tokens
    // the issuer signed for other clients are rejected.
    let client_id = "my-app-client-id";
    // The requested database user must equal the token's `sub` claim: the one
    // claim the identity provider keeps unique and never reassigns.
    // `preferred_username` and `email` are not used to authorize.
    let validator = SimpleOidcValidator::new(iss)
        .await
        .expect("Failed to create OIDC validator")
        .with_audience(client_id);

    let oauth = Oauth::new(
        iss.to_string(),
        "openid email".to_string(),
        Arc::new(validator),
    );

    let startup_handler = Arc::new(
        SASLAuthStartupHandler::new(Arc::new(DefaultServerParameterProvider::default()))
            .with_oauth(oauth),
    );

    let factory = Arc::new(DummyProcessorFactory { startup_handler });

    let server_addr = "127.0.0.1:5432";
    let tls_acceptor = setup_tls().unwrap();
    let listener = TcpListener::bind(server_addr).await.unwrap();
    println!("Listening to {}", server_addr);
    loop {
        let incoming_socket = listener.accept().await.unwrap();
        let tls_acceptor_ref = tls_acceptor.clone();

        let factory_ref = factory.clone();

        tokio::spawn(async move {
            process_socket(incoming_socket.0, Some(tls_acceptor_ref), factory_ref).await
        });
    }
}
