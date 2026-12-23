use std::{collections::HashMap, sync::Arc};

use async_trait::async_trait;
use base64::{Engine, prelude::BASE64_URL_SAFE_NO_PAD};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use rsa::{
    BoxedUint, PublicKey,
    pkcs8::{EncodePublicKey, LineEnding},
};
use serde::Deserialize;
use tokio::sync::RwLock;

use crate::{
    api::auth::sasl::oauth::{OauthValidator, ValidatorModuleResult},
    error::{PgWireError, PgWireResult},
};

#[derive(Debug, Deserialize)]
struct SimpleOidcDiscovery {
    jwks_uri: String,
}

#[derive(Debug, Deserialize)]
struct Jwks {
    keys: Vec<Jwk>,
}

#[derive(Debug, Deserialize)]
struct Jwk {
    /// jey id
    kid: String,
    /// key type. we only support RSA for this
    kty: String,
    n: Option<String>,
    e: Option<String>,
}

/// Claims read from the token. Only `sub` is used to authorize the
/// connection; `preferred_username` and `email` are reported as metadata.
#[derive(Debug, Deserialize)]
struct Claims {
    sub: String,
    #[serde(default)]
    scope: Option<String>,
    #[serde(default)]
    preferred_username: Option<String>,
    #[serde(default)]
    email: Option<String>,
}

/// A simple OIDC validator that works with most identity providers
///
/// Tokens are checked for a valid signature from the issuer's JWKS, the
/// configured issuer, the required scopes, the requested user, and the
/// audience set with [`SimpleOidcValidator::with_audience`]. Call it after
/// [`SimpleOidcValidator::new`]: until an audience is set, every token is
/// rejected.
///
/// A connection is authorized when the requested database user equals the
/// token's `sub` claim: the one claim OIDC Core (5.7) guarantees to be unique
/// and never reassigned by the issuer. `preferred_username` and `email` are
/// chosen by the end user and may be unverified, so they are returned in the
/// result's `metadata` but never matched against the requested user.
#[derive(Debug)]
pub struct SimpleOidcValidator {
    issuer: String,
    /// The `aud` value tokens must carry. `None` until `with_audience` is
    /// called; `validate` rejects every token then.
    audience: Option<String>,
    client: reqwest::Client,
    key_cache: Arc<RwLock<HashMap<String, String>>>,
    jwks_uri: Arc<RwLock<Option<String>>>,
}

impl SimpleOidcValidator {
    /// Creates a new validator by fetching the JWKS URI from the issuer's discovery endpoint.
    ///
    /// The validator rejects every token until an expected audience is set with
    /// [`SimpleOidcValidator::with_audience`].
    pub async fn new(issuer: impl Into<String>) -> Result<Self, PgWireError> {
        let issuer = issuer.into();
        let client = reqwest::Client::new();

        let uri = Self::fetch_jwks_uri(&client, &issuer).await?;

        Ok(Self {
            issuer,
            audience: None,
            client,
            key_cache: Arc::new(RwLock::new(HashMap::new())),
            jwks_uri: Arc::new(RwLock::new(Some(uri))),
        })
    }

    /// Sets the audience tokens must have been issued for.
    ///
    /// `audience` is matched against the token's `aud` claim (a string or an
    /// array of strings): the token must carry this value, and tokens without
    /// an `aud` claim are rejected. Pass the value your identity provider puts
    /// in `aud` for tokens meant for this server: its OAuth `client_id` for ID
    /// tokens, or the resource indicator configured for access tokens.
    ///
    /// An issuer signs tokens for all of its clients with the same keys, so
    /// without this check a token the issuer signed for another client, for the
    /// same user, would be accepted here just the same.
    pub fn with_audience(mut self, audience: impl Into<String>) -> Self {
        self.audience = Some(audience.into());
        self
    }

    async fn fetch_jwks_uri(client: &reqwest::Client, issuer: &str) -> Result<String, PgWireError> {
        let url = format!(
            "{}/.well-known/openid-configuration",
            issuer.trim_end_matches('/')
        );

        let discovery: SimpleOidcDiscovery = client
            .get(&url)
            .send()
            .await
            .map_err(|e| PgWireError::OAuthValidationError(format!("Discovery failed: {}", e)))?
            .json()
            .await
            .map_err(|e| PgWireError::OAuthValidationError(format!("Invalid discovery: {}", e)))?;

        Ok(discovery.jwks_uri)
    }

    /// retrieve uri from the cache
    async fn get_uri(&self) -> Result<String, PgWireError> {
        let cache = self.jwks_uri.read().await;
        if let Some(uri) = cache.as_ref() {
            return Ok(uri.clone());
        }

        // incase the uri is empty during startup
        let uri = Self::fetch_jwks_uri(&self.client, &self.issuer).await?;
        let mut cache = self.jwks_uri.write().await;
        *cache = Some(uri.clone());
        Ok(uri)
    }

    fn jwk_to_pem(&self, jwk: &Jwk) -> Result<String, PgWireError> {
        if jwk.kty != "RSA" {
            return Err(PgWireError::OAuthValidationError(format!(
                "only RSA key type is supported. Got: {}",
                jwk.kty
            )));
        }

        let n = jwk
            .n
            .as_ref()
            .ok_or_else(|| PgWireError::OAuthValidationError("modulus is missing".to_string()))?;
        let e = jwk
            .e
            .as_ref()
            .ok_or_else(|| PgWireError::OAuthValidationError("exponent is missing".to_string()))?;

        let n_bytes = BASE64_URL_SAFE_NO_PAD
            .decode(n)
            .map_err(|e| PgWireError::OAuthValidationError(e.to_string()))?;
        let e_bytes = BASE64_URL_SAFE_NO_PAD
            .decode(e)
            .map_err(|e| PgWireError::OAuthValidationError(e.to_string()))?;

        let public_key = PublicKey::new(
            BoxedUint::from_be_slice_vartime(&n_bytes),
            BoxedUint::from_be_slice_vartime(&e_bytes),
        )
        .map_err(|e| PgWireError::OAuthValidationError(e.to_string()))?;

        public_key
            .to_public_key_pem(LineEnding::LF)
            .map_err(|e| PgWireError::OAuthValidationError(e.to_string()))
    }

    fn check_scopes(granted: Option<&str>, required: &str) -> bool {
        if required.is_empty() {
            return true;
        }
        let granted: Vec<&str> = granted.unwrap_or("").split_whitespace().collect();
        required.split_whitespace().all(|r| granted.contains(&r))
    }

    // get the public keu
    async fn get_pk(&self, kid: &str) -> Result<DecodingKey, PgWireError> {
        // check if it is present in the cache first
        {
            let cache = self.key_cache.read().await;
            if let Some(pem) = cache.get(kid) {
                return DecodingKey::from_rsa_pem(pem.as_bytes())
                    .map_err(|err| PgWireError::OAuthValidationError(err.to_string()));
            }
        }

        let uri = self.get_uri().await?;
        let jwks: Jwks = self
            .client
            .get(&uri)
            .send()
            .await
            .map_err(|err| {
                PgWireError::OAuthValidationError(format!(
                    "failed to fetch jwks from uri: {uri}. Err: {}",
                    err
                ))
            })?
            .json()
            .await
            .map_err(|err| {
                PgWireError::OAuthValidationError(format!("invalid jwks format. Err {}", err))
            })?;

        let jwk: Jwk = jwks
            .keys
            .into_iter()
            .find(|k| k.kid == kid)
            .ok_or_else(|| PgWireError::OAuthValidationError(format!("key not found: {}", kid)))?;

        let pem = self.jwk_to_pem(&jwk)?;
        // keep it in the cache
        {
            let mut cache = self.key_cache.write().await;
            cache.insert(kid.to_string(), pem.clone());
        }

        DecodingKey::from_rsa_pem(pem.as_bytes())
            .map_err(|err| PgWireError::OAuthValidationError(err.to_string()))
    }
}

#[async_trait]
impl OauthValidator for SimpleOidcValidator {
    async fn validate(
        &self,
        token: &str,
        username: &str,
        _issuer: &str,
        required_scopes: &str,
    ) -> PgWireResult<ValidatorModuleResult> {
        let audience = self.audience.as_deref().ok_or_else(|| {
            PgWireError::OAuthValidationError(
                "no expected audience configured, refusing to authenticate; call \
                 SimpleOidcValidator::with_audience with the `aud` value tokens are \
                 issued for (typically this server's OAuth client_id)"
                    .to_string(),
            )
        })?;

        let header = decode_header(token).map_err(|e| {
            PgWireError::OAuthValidationError(format!("Invalid token header: {}", e))
        })?;

        let kid = header.kid.ok_or_else(|| {
            PgWireError::OAuthValidationError("Missing 'kid' in token".to_string())
        })?;

        let key = self.get_pk(&kid).await?;

        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_issuer(&[&self.issuer]);
        validation.set_audience(&[audience]);
        // `validate_aud` only checks tokens that carry an `aud` claim, so the
        // claim has to be required as well.
        validation.set_required_spec_claims(&["exp", "aud"]);

        let token_data = decode::<Claims>(token, &key, &validation).map_err(|e| {
            PgWireError::OAuthValidationError(format!("Token validation failed: {}", e))
        })?;

        let claims = token_data.claims;

        // Only `sub` identifies the user: OIDC Core 5.7 says the issuer keeps
        // it unique and never reassigns it. `preferred_username` and `email`
        // are chosen by the end user, may be unverified and may change, so they
        // are passed along as metadata and never matched against the requested
        // database user.
        let authn_id = claims.sub;

        // the requested user must be the token's subject, and the token must
        // carry the required scopes
        if username != authn_id || !Self::check_scopes(claims.scope.as_deref(), required_scopes) {
            return Ok(ValidatorModuleResult {
                authorized: false,
                authn_id: Some(authn_id),
                metadata: None,
            });
        }

        let mut metadata = HashMap::new();
        if let Some(preferred_username) = claims.preferred_username {
            metadata.insert("preferred_username".to_string(), preferred_username);
        }
        if let Some(email) = claims.email {
            metadata.insert("email".to_string(), email);
        }

        Ok(ValidatorModuleResult {
            authorized: true,
            authn_id: Some(authn_id),
            metadata: (!metadata.is_empty()).then_some(metadata),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{EncodingKey, Header, encode};
    use serde::Serialize;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // A 2048-bit RSA key generated for these tests only.
    const TEST_KEY_PEM: &str = r#"-----BEGIN RSA PRIVATE KEY-----
MIIEowIBAAKCAQEApp3fAmEBOkoo8e7dl0BydgT9sJLDilVZ/Nrpm2hHofmndYyw
/1YbitBGwAUBrZ0eAInQl9lha1cGNCZEFJrg0+4ZdQyxMQQ2pwwFJXS7y/IH7s6k
WMx1F6KGgrycBzHyyfAAljj7LXEL0lOD0Y9TvzbAO5pawnAw6gx/YV1CuCqvSY7n
xa5jumN/KQSC38KxEYtZlAyr/q1vWQYKv1T5dXJViXcEJO4snterAe5dWOSCkWmX
beOXSCRbuuSf4LOnNP7vxoBpo4xtkllKCwL+mBC+DGGwvxBCnF7ct7zG5Ra+Vnw7
03xg7160uT3xxbb8vq32OhM/VvKWJP22QUn43wIDAQABAoIBAEPiotBHUca8HH6m
Qia0HW60jeB5i647JFT/pJqrHDSEkZQ1ZJBENyiRv6HQ6GQiVe0GObUE3sprRJ3O
0YJLsDrpEfo8150PCG17WkVukG2CCXVlQFTlyPd+QqvVyQStdyyL2tFaGgzjuFtT
p6ukaAzKc/xU4ZHDQEq8GNJEu0BpigxGj7+dPjzmBSwGdeozLcUPf8bXHN4RzS6K
vm2/G9I28NCUjAldtVeb+4RE3g3oYusm+yOI2NeMi4U3E5GNsX/6CXFnJUGxtniZ
ISvpY1FN3kdtjL3DahURru36GesFS/Th67ejmW0CpvR4PXe/KvT/8RLq0BFDhiRL
kf2bJUECgYEA65VRD1cfJA6bGN/eTHMLitracnGe05tn765K5Mjn7p6uEHK1DLvU
4Cps0B34gBc7R6X96HsQ3SSoP5LKtZ1GHb1OwX4i5p+bkRS6/MOhnwQlgEV7Qjza
OrEOhNJRQm7SYNa79eAYib9RcFgGkBU/5DaYtfEKPjj63uIez0yraVECgYEAtQ5z
w6AxbcjZWWZk4DCwPyhRLN6F+D6fVr67GcNKr4RPAeL0PH9YAw+alsenr7WbCHTd
dm+hdsZDiOD/AXB+yLVgl7XALYvSaRNqA9SE6Uh5hVL44EJIDnjmus1Owaz6zVe8
IDM/ea/A/awZ0KI2X/SQcnnko9AQr9emLlTOsy8CgYBputDvhpVGVHvNVSPqwbNL
dV+W/2Fd7SBflKSuO3DESlkqrqCM/3vRw5ikat8Ndd+4D0p+XUU7Sulr5tCtY9GF
JWJEOv0k7jseiORG7vIJcQ33nLduCeuTbcVrXQz1ONGYfqdK+XFp2QCO4CLJ5Y+Q
N+Sfu3dyZ5ZIE8nqFanUkQKBgDtLg2Ai220/5OahYRIHAAF/G66dJbTaFWbcSfwy
+AepRhKxGBmj/tfpyU/uDR2/VQmc9FZwUqnKXp26SelXxT3IIN0uecSw0PT2lbax
Z+HaiWm/daBENMMAl1fAGzXUh8KuI/9LqVMZ2xN4xG+OYE5mktPa1aVMY9qivlrY
DWWjAoGBAL9KpNrMqYPdqWvLQhpDraQnoVgy1rGBiP75L1EN9VNQR+BMksRZMBBr
rihgVx8V9JW2+AqQWKDNSEzzZyRTeiYllx/i8RlNj4HrIvcU5LDHD+GFEMIbZRhx
apStLUe0mXDuItQHQj1EDczMHikZPOI/MNLjqqOtrJPKlZnhSR6e
-----END RSA PRIVATE KEY-----"#;

    /// Modulus of `TEST_KEY_PEM`, base64url without padding as a JWK publishes it.
    const TEST_KEY_N: &str = "pp3fAmEBOkoo8e7dl0BydgT9sJLDilVZ_Nrpm2hHofmndYyw_1YbitBGwAUBrZ0eAInQl9lha1cGNCZEFJrg0-4ZdQyxMQQ2pwwFJXS7y_IH7s6kWMx1F6KGgrycBzHyyfAAljj7LXEL0lOD0Y9TvzbAO5pawnAw6gx_YV1CuCqvSY7nxa5jumN_KQSC38KxEYtZlAyr_q1vWQYKv1T5dXJViXcEJO4snterAe5dWOSCkWmXbeOXSCRbuuSf4LOnNP7vxoBpo4xtkllKCwL-mBC-DGGwvxBCnF7ct7zG5Ra-Vnw703xg7160uT3xxbb8vq32OhM_VvKWJP22QUn43w";

    /// Exponent of `TEST_KEY_PEM` (65537), base64url without padding.
    const TEST_KEY_E: &str = "AQAB";
    const KID: &str = "test-key";

    /// The audience of tokens meant for this server: its OAuth client_id.
    const CLIENT_ID: &str = "pgwire-db-client";
    const SCOPES: &str = "openid email";
    /// 2100-01-01
    const EXP: u64 = 4102444800;

    /// `aud` as identity providers emit it: a string, or an array of strings.
    #[derive(Serialize)]
    #[serde(untagged)]
    enum Aud<'a> {
        One(&'a str),
        Many(Vec<&'a str>),
    }

    /// The claims of a token, as an identity provider issues them.
    #[derive(Serialize)]
    struct TestClaims<'a> {
        iss: &'a str,
        sub: &'a str,
        aud: Option<Aud<'a>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        preferred_username: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        email: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        email_verified: Option<bool>,
        scope: &'a str,
        exp: u64,
    }

    /// Signs `claims` with `TEST_KEY_PEM`, as the identity provider would.
    fn mint(claims: &TestClaims<'_>) -> String {
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some(KID.to_string());
        let key = EncodingKey::from_rsa_pem(TEST_KEY_PEM.as_bytes()).unwrap();
        encode(&header, claims, &key).unwrap()
    }

    /// Claims for `sub` and `aud`, with the required scopes and no email or
    /// username.
    fn claims<'a>(iss: &'a str, aud: Option<Aud<'a>>, sub: &'a str) -> TestClaims<'a> {
        TestClaims {
            iss,
            sub,
            aud,
            preferred_username: None,
            email: None,
            email_verified: None,
            scope: SCOPES,
            exp: EXP,
        }
    }

    /// Serves OIDC discovery and the JWKS of `TEST_KEY_PEM` on an ephemeral
    /// port. Returns the issuer URL.
    async fn start_idp() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let issuer = format!("http://127.0.0.1:{port}/realms/test");
        let discovery =
            format!(r#"{{"issuer":"{issuer}","jwks_uri":"http://127.0.0.1:{port}/jwks"}}"#);
        let jwks = format!(
            r#"{{"keys":[{{"kty":"RSA","kid":"{KID}","use":"sig","alg":"RS256","n":"{TEST_KEY_N}","e":"{TEST_KEY_E}"}}]}}"#
        );
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let (discovery, jwks) = (discovery.clone(), jwks.clone());
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let request = String::from_utf8_lossy(&buf[..n]);
                    let body = if request.contains("/jwks") {
                        jwks
                    } else {
                        discovery
                    };
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        issuer
    }

    /// A validator for `CLIENT_ID`, with its own identity provider.
    async fn validator() -> (SimpleOidcValidator, String) {
        let issuer = start_idp().await;
        let validator = SimpleOidcValidator::new(issuer.clone())
            .await
            .unwrap()
            .with_audience(CLIENT_ID);
        (validator, issuer)
    }

    async fn validate(
        validator: &SimpleOidcValidator,
        issuer: &str,
        token: &str,
        user: &str,
    ) -> PgWireResult<ValidatorModuleResult> {
        OauthValidator::validate(validator, token, user, issuer, SCOPES).await
    }

    /// The message of the `OAuthValidationError` that `validate` returns for a
    /// rejected token.
    fn rejection_message(err: PgWireError) -> String {
        match err {
            PgWireError::OAuthValidationError(message) => message,
            other => panic!("expected OAuthValidationError, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_token_for_configured_audience_is_accepted() {
        let (validator, issuer) = validator().await;
        let token = mint(&claims(&issuer, Some(Aud::One(CLIENT_ID)), "alice"));

        let result = validate(&validator, &issuer, &token, "alice")
            .await
            .unwrap();

        assert!(result.authorized);
        assert_eq!(result.authn_id.as_deref(), Some("alice"));
        assert!(result.metadata.is_none());
    }

    #[tokio::test]
    async fn test_token_listing_several_audiences_including_ours_is_accepted() {
        let (validator, issuer) = validator().await;
        let aud = Some(Aud::Many(vec!["some-other-app", CLIENT_ID]));
        let token = mint(&claims(&issuer, aud, "alice"));

        let result = validate(&validator, &issuer, &token, "alice").await;

        assert!(result.unwrap().authorized);
    }

    #[tokio::test]
    async fn test_token_for_another_audience_is_rejected() {
        let (validator, issuer) = validator().await;
        let token = mint(&claims(&issuer, Some(Aud::One("some-other-app")), "alice"));

        let err = validate(&validator, &issuer, &token, "alice")
            .await
            .unwrap_err();

        assert!(
            rejection_message(err).contains("InvalidAudience"),
            "a token minted for another client must be rejected"
        );
    }

    #[tokio::test]
    async fn test_token_without_audience_is_rejected() {
        let (validator, issuer) = validator().await;
        let token = mint(&claims(&issuer, None, "alice"));

        let err = validate(&validator, &issuer, &token, "alice")
            .await
            .unwrap_err();

        assert!(rejection_message(err).contains("Missing required claim: aud"));
    }

    #[tokio::test]
    async fn test_validator_without_configured_audience_rejects_every_token() {
        let issuer = start_idp().await;
        let validator = SimpleOidcValidator::new(issuer.clone()).await.unwrap();
        let token = mint(&claims(&issuer, Some(Aud::One(CLIENT_ID)), "alice"));

        let err = validate(&validator, &issuer, &token, "alice")
            .await
            .unwrap_err();

        let message = rejection_message(err);
        assert!(
            message.contains("no expected audience configured"),
            "{message}"
        );
        assert!(message.contains("with_audience"), "{message}");
    }

    #[tokio::test]
    async fn test_token_from_another_issuer_is_rejected() {
        let (validator, issuer) = validator().await;
        let other_issuer = "http://other-issuer.example/realms/test";
        let token = mint(&claims(other_issuer, Some(Aud::One(CLIENT_ID)), "alice"));

        let err = validate(&validator, &issuer, &token, "alice")
            .await
            .unwrap_err();

        assert!(rejection_message(err).contains("InvalidIssuer"));
    }

    #[tokio::test]
    async fn test_token_for_another_user_is_not_authorized() {
        let (validator, issuer) = validator().await;
        let token = mint(&claims(&issuer, Some(Aud::One(CLIENT_ID)), "alice"));

        let result = validate(&validator, &issuer, &token, "bob").await.unwrap();

        assert!(!result.authorized);
        assert_eq!(result.authn_id.as_deref(), Some("alice"));
    }

    /// A user of the identity provider must not log in as another database
    /// user by choosing that name as their own `preferred_username`. The token
    /// is otherwise a perfectly valid one for this server's audience.
    #[tokio::test]
    async fn test_preferred_username_of_another_account_is_not_authorized() {
        let (validator, issuer) = validator().await;
        let token = mint(&TestClaims {
            preferred_username: Some("dbadmin"),
            email: Some("attacker@evil.example"),
            email_verified: Some(false),
            ..claims(&issuer, Some(Aud::One(CLIENT_ID)), "attacker-sub-9f3")
        });

        let result = validate(&validator, &issuer, &token, "dbadmin")
            .await
            .unwrap();

        assert!(!result.authorized);
        assert_eq!(result.authn_id.as_deref(), Some("attacker-sub-9f3"));
    }

    /// The same with an email: verified or not, it never identifies a user.
    #[tokio::test]
    async fn test_email_of_another_account_is_not_authorized() {
        let (validator, issuer) = validator().await;

        for email_verified in [false, true] {
            let token = mint(&TestClaims {
                email: Some("victim@corp.com"),
                email_verified: Some(email_verified),
                ..claims(&issuer, Some(Aud::One(CLIENT_ID)), "attacker-sub-9f3")
            });

            let result = validate(&validator, &issuer, &token, "victim@corp.com")
                .await
                .unwrap();

            assert!(!result.authorized, "email_verified={email_verified}");
            assert_eq!(result.authn_id.as_deref(), Some("attacker-sub-9f3"));
        }
    }

    #[tokio::test]
    async fn test_preferred_username_and_email_are_reported_as_metadata() {
        let (validator, issuer) = validator().await;
        let token = mint(&TestClaims {
            preferred_username: Some("alice"),
            email: Some("alice@example.com"),
            email_verified: Some(true),
            ..claims(&issuer, Some(Aud::One(CLIENT_ID)), "alice-sub-123")
        });

        // the issuer assigns an opaque subject; the display name differs from it
        let result = validate(&validator, &issuer, &token, "alice-sub-123")
            .await
            .unwrap();

        assert!(result.authorized);
        assert_eq!(result.authn_id.as_deref(), Some("alice-sub-123"));
        let metadata = result.metadata.unwrap();
        assert_eq!(
            metadata.get("preferred_username").map(String::as_str),
            Some("alice")
        );
        assert_eq!(
            metadata.get("email").map(String::as_str),
            Some("alice@example.com")
        );
    }
}
