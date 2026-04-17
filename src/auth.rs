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
    let key = DecodingKey::from_secret(secret.as_bytes());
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
