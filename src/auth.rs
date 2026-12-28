use std::sync::Arc;

use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};
use serde::Deserialize;
use tonic::service::Interceptor;
use tonic::{Request, Status};

/// Claims decoded from a validated JWT.
///
/// The `tenants` field drives RBAC: it lists the tenant names this token may
/// access.  An absent claim (`None`) means no restriction — all tenants and
/// the root keyspace are allowed.  An empty list (`Some([])`) means no access
/// at all.  Include `""` in the list to grant root-keyspace access alongside
/// named tenants.
#[derive(Debug, Deserialize, Clone)]
pub(crate) struct Claims {
    #[allow(dead_code)] // validated by jsonwebtoken, not read in our code
    pub exp: u64,
    #[allow(dead_code)]
    pub sub: Option<String>,
    /// Allowed tenant names.  `None` = unrestricted.  `Some([])` = no access.
    /// `""` in the list represents the root keyspace (empty `tenant_name`).
    pub tenants: Option<Vec<String>>,
}

/// Tonic interceptor that validates `Authorization: Bearer <token>` JWTs.
///
/// When `secret` is `None`, auth is disabled and every request passes through
/// unchanged — this is the no-op path used when `JWT_SECRET` is not set.
///
/// On success the decoded [`Claims`] are inserted into the request extensions
/// as `Arc<Claims>` so downstream handlers can read them without re-parsing.
#[derive(Clone)]
pub struct AuthInterceptor {
    secret: Option<Arc<String>>,
    /// Optional audience claim to require. Reads from `JWT_AUDIENCE` env var.
    audience: Option<String>,
    /// Optional issuer claim to require. Reads from `JWT_ISSUER` env var.
    issuer: Option<String>,
}

impl AuthInterceptor {
    /// Read `JWT_SECRET`, `JWT_AUDIENCE`, and `JWT_ISSUER` from the environment.
    /// Returns an interceptor that is a no-op if `JWT_SECRET` is absent.
    pub fn from_env() -> Self {
        let secret = std::env::var("JWT_SECRET").ok().map(Arc::new);
        let audience = std::env::var("JWT_AUDIENCE").ok();
        let issuer = std::env::var("JWT_ISSUER").ok();
        if secret.is_some() {
            tracing::info!(
                audience = ?audience,
                issuer = ?issuer,
                "JWT authentication enabled"
            );
        } else {
            tracing::info!("JWT authentication disabled (JWT_SECRET not set)");
        }
        Self {
            secret,
            audience,
            issuer,
        }
    }

    /// Construct directly from a secret string (useful in tests and tooling).
    pub fn from_secret(secret: impl Into<String>) -> Self {
        Self {
            secret: Some(Arc::new(secret.into())),
            audience: None,
            issuer: None,
        }
    }
}

/// Validate a JWT token string against the given secret/audience/issuer.
///
/// Returns the decoded [`Claims`] on success, or a [`jsonwebtoken::errors::Error`] on failure.
/// Extracted so that both [`AuthInterceptor`] and the HTTP+JSON middleware can share the logic.
pub(crate) fn validate_token(
    secret: &str,
    audience: Option<&str>,
    issuer: Option<&str>,
    token: &str,
) -> Result<Claims, jsonwebtoken::errors::Error> {
    // jsonwebtoken >= 10 rejects an empty HMAC secret here (InvalidKeyFormat).
    let key = DecodingKey::from_secret(secret.as_bytes())?;
    let mut validation = Validation::new(Algorithm::HS256);
    if let Some(aud) = audience {
        validation.set_audience(&[aud]);
    }
    if let Some(iss) = issuer {
        validation.set_issuer(&[iss]);
    }
    let token_data = decode::<Claims>(token, &key, &validation)?;
    Ok(token_data.claims)
}

impl Interceptor for AuthInterceptor {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        // Fast path: auth disabled.
        let secret = match &self.secret {
            None => return Ok(request),
            Some(s) => s,
        };

        let token = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or_else(|| Status::unauthenticated("missing or invalid authorization header"))?;

        let claims = validate_token(
            secret,
            self.audience.as_deref(),
            self.issuer.as_deref(),
            token,
        )
        .map_err(|_| Status::unauthenticated("invalid or expired token"))?;

        tracing::debug!(sub = ?claims.sub, "JWT validated");

        // Propagate claims to handlers via request extensions.
        request.extensions_mut().insert(Arc::new(claims));

        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{encode, EncodingKey, Header};
    use serde_json::{json, Value};

    const SECRET: &str = "unit-test-secret";

    fn now() -> u64 {
        jsonwebtoken::get_current_timestamp()
    }

    fn token(alg: Algorithm, secret: &str, claims: &Value) -> String {
        let key = EncodingKey::from_secret(secret.as_bytes()).unwrap();
        encode(&Header::new(alg), claims, &key).unwrap()
    }

    fn hs256(claims: Value) -> String {
        token(Algorithm::HS256, SECRET, &claims)
    }

    #[test]
    fn accepts_valid_hs256_token_and_reads_claims() {
        let t = hs256(json!({ "sub": "alice", "exp": now() + 300, "tenants": ["t1"] }));
        let claims = validate_token(SECRET, None, None, &t).unwrap();
        assert_eq!(claims.sub.as_deref(), Some("alice"));
        assert_eq!(claims.tenants, Some(vec!["t1".to_string()]));
    }

    #[test]
    fn rejects_wrong_secret() {
        let t = token(
            Algorithm::HS256,
            "other-secret",
            &json!({ "exp": now() + 300 }),
        );
        assert!(validate_token(SECRET, None, None, &t).is_err());
    }

    #[test]
    fn rejects_other_algorithms() {
        let t = token(Algorithm::HS384, SECRET, &json!({ "exp": now() + 300 }));
        assert!(validate_token(SECRET, None, None, &t).is_err());
    }

    #[test]
    fn rejects_expired_token_beyond_leeway() {
        // Default leeway is 60 s; expire well outside it.
        let t = hs256(json!({ "exp": now() - 120 }));
        assert!(validate_token(SECRET, None, None, &t).is_err());
    }

    #[test]
    fn rejects_token_without_exp() {
        let t = hs256(json!({ "sub": "alice" }));
        assert!(validate_token(SECRET, None, None, &t).is_err());
    }

    #[test]
    fn enforces_audience_when_configured() {
        let good = hs256(json!({ "exp": now() + 300, "aud": "fdb-gateway" }));
        let bad = hs256(json!({ "exp": now() + 300, "aud": "other" }));
        let missing = hs256(json!({ "exp": now() + 300 }));
        assert!(validate_token(SECRET, Some("fdb-gateway"), None, &good).is_ok());
        assert!(validate_token(SECRET, Some("fdb-gateway"), None, &bad).is_err());
        // Current behaviour (jsonwebtoken 9 and 12): `aud` is checked only when
        // present, because it is not in `required_spec_claims`.
        assert!(validate_token(SECRET, Some("fdb-gateway"), None, &missing).is_ok());
    }

    #[test]
    fn enforces_issuer_when_configured() {
        let good = hs256(json!({ "exp": now() + 300, "iss": "https://auth.example" }));
        let bad = hs256(json!({ "exp": now() + 300, "iss": "https://evil.example" }));
        assert!(validate_token(SECRET, None, Some("https://auth.example"), &good).is_ok());
        assert!(validate_token(SECRET, None, Some("https://auth.example"), &bad).is_err());
        // As with `aud`, a missing `iss` is not rejected (not a required claim).
        let missing = hs256(json!({ "exp": now() + 300 }));
        assert!(validate_token(SECRET, None, Some("https://auth.example"), &missing).is_ok());
    }

    #[test]
    fn rejects_everything_with_empty_secret() {
        let t = token(Algorithm::HS256, "x", &json!({ "exp": now() + 300 }));
        assert!(validate_token("", None, None, &t).is_err());
    }
}
