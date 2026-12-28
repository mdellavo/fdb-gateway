use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::OnceLock;

use axum::body::Body;
use axum::extract::State;
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Extension, Json, Router};
use prost::Message as ProstMessage;
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio_stream::StreamExt as _;
use tonic::Request;

use crate::auth::{validate_token, Claims};
use crate::proto::fdb_gateway_server::FdbGateway;
use crate::proto::*;
use crate::server::GatewayServer;

// ---------- descriptor pool -------------------------------------------------

static DESCRIPTOR_POOL: OnceLock<DescriptorPool> = OnceLock::new();

const FILE_DESCRIPTOR_SET: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/fdb_gateway_descriptor.bin"));

fn pool() -> &'static DescriptorPool {
    DESCRIPTOR_POOL
        .get_or_init(|| DescriptorPool::decode(FILE_DESCRIPTOR_SET).expect("valid descriptor set"))
}

fn msg_desc(full_name: &str) -> MessageDescriptor {
    pool()
        .get_message_by_name(full_name)
        .unwrap_or_else(|| panic!("descriptor not found: {full_name}"))
}

// ---------- JSON ↔ prost helpers --------------------------------------------

fn json_to_msg<T: ProstMessage + Default>(
    full_name: &str,
    body: Value,
) -> Result<T, (StatusCode, String)> {
    let desc = msg_desc(full_name);
    let dynamic = DynamicMessage::deserialize(desc, body).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("invalid request body: {e}"),
        )
    })?;
    let bytes = dynamic.encode_to_vec();
    T::decode(bytes.as_slice()).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("protobuf decode error: {e}"),
        )
    })
}

fn msg_to_json<T: ProstMessage>(full_name: &str, msg: T) -> Result<Value, (StatusCode, String)> {
    let desc = msg_desc(full_name);
    let bytes = msg.encode_to_vec();
    let dynamic = DynamicMessage::decode(desc, bytes.as_slice()).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("response encode error: {e}"),
        )
    })?;
    serde_json::to_value(&dynamic).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("json serialize error: {e}"),
        )
    })
}

// ---------- gRPC status → HTTP status ---------------------------------------

fn grpc_to_http(code: tonic::Code) -> StatusCode {
    match code {
        tonic::Code::Ok => StatusCode::OK,
        tonic::Code::InvalidArgument => StatusCode::BAD_REQUEST,
        tonic::Code::NotFound => StatusCode::NOT_FOUND,
        tonic::Code::AlreadyExists => StatusCode::CONFLICT,
        tonic::Code::PermissionDenied => StatusCode::FORBIDDEN,
        tonic::Code::Unauthenticated => StatusCode::UNAUTHORIZED,
        tonic::Code::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
        tonic::Code::Unimplemented => StatusCode::NOT_IMPLEMENTED,
        tonic::Code::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

fn tonic_err(s: tonic::Status) -> Response {
    let code = grpc_to_http(s.code());
    let body = serde_json::json!({ "code": s.code() as i32, "message": s.message() });
    (code, Json(body)).into_response()
}

// ---------- shared request constructor --------------------------------------

fn tonic_req<T>(claims: Arc<Claims>, inner: T) -> Request<T> {
    let mut req = Request::new(inner);
    req.extensions_mut().insert(claims);
    req
}

// ---------- JWT middleware --------------------------------------------------

#[derive(Clone)]
pub(crate) struct AuthState {
    pub secret: Option<Arc<String>>,
    pub audience: Option<String>,
    pub issuer: Option<String>,
}

pub(crate) async fn jwt_middleware(
    State(auth): State<AuthState>,
    mut req: axum::http::Request<Body>,
    next: Next,
) -> Response {
    let secret = match &auth.secret {
        None => {
            req.extensions_mut().insert(Arc::new(Claims {
                exp: u64::MAX,
                sub: None,
                tenants: None,
            }));
            return next.run(req).await;
        }
        Some(s) => Arc::clone(s),
    };

    let token = req
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));

    let token = match token {
        Some(t) => t.to_owned(),
        None => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({"code": 16, "message": "missing or invalid authorization header"})),
            )
                .into_response()
        }
    };

    match validate_token(
        &secret,
        auth.audience.as_deref(),
        auth.issuer.as_deref(),
        &token,
    ) {
        Ok(claims) => {
            tracing::debug!(sub = ?claims.sub, "JWT validated (HTTP)");
            req.extensions_mut().insert(Arc::new(claims));
            next.run(req).await
        }
        Err(_) => (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({"code": 16, "message": "invalid or expired token"})),
        )
            .into_response(),
    }
}

// ---------- shared app state ------------------------------------------------

type Gw = Arc<GatewayServer>;

// ---------- unary handlers --------------------------------------------------

async fn handle_ping(State(gw): State<Gw>, Json(body): Json<Value>) -> Response {
    let req_msg: PingRequest = match json_to_msg("fdb_gateway.v1.PingRequest", body) {
        Ok(m) => m,
        Err((code, msg)) => {
            return (code, Json(serde_json::json!({"message": msg}))).into_response()
        }
    };
    let svc = gw.as_ref().clone();
    match svc.ping(Request::new(req_msg)).await {
        Ok(resp) => match msg_to_json("fdb_gateway.v1.PingResponse", resp.into_inner()) {
            Ok(v) => Json(v).into_response(),
            Err((c, m)) => (c, Json(serde_json::json!({"message": m}))).into_response(),
        },
        Err(s) => tonic_err(s),
    }
}

async fn handle_begin_transaction(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> Response {
    let req_msg: BeginTransactionRequest =
        match json_to_msg("fdb_gateway.v1.BeginTransactionRequest", body) {
            Ok(m) => m,
            Err((c, m)) => return (c, Json(serde_json::json!({"message": m}))).into_response(),
        };
    let svc = gw.as_ref().clone();
    match svc.begin_transaction(tonic_req(claims, req_msg)).await {
        Ok(resp) => {
            match msg_to_json("fdb_gateway.v1.BeginTransactionResponse", resp.into_inner()) {
                Ok(v) => Json(v).into_response(),
                Err((c, m)) => (c, Json(serde_json::json!({"message": m}))).into_response(),
            }
        }
        Err(s) => tonic_err(s),
    }
}

async fn handle_commit(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> Response {
    let req_msg: CommitRequest = match json_to_msg("fdb_gateway.v1.CommitRequest", body) {
        Ok(m) => m,
        Err((c, m)) => return (c, Json(serde_json::json!({"message": m}))).into_response(),
    };
    let svc = gw.as_ref().clone();
    match svc.commit(tonic_req(claims, req_msg)).await {
        Ok(resp) => match msg_to_json("fdb_gateway.v1.CommitResponse", resp.into_inner()) {
            Ok(v) => Json(v).into_response(),
            Err((c, m)) => (c, Json(serde_json::json!({"message": m}))).into_response(),
        },
        Err(s) => tonic_err(s),
    }
}

async fn handle_rollback(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> Response {
    let req_msg: RollbackRequest = match json_to_msg("fdb_gateway.v1.RollbackRequest", body) {
        Ok(m) => m,
        Err((c, m)) => return (c, Json(serde_json::json!({"message": m}))).into_response(),
    };
    let svc = gw.as_ref().clone();
    match svc.rollback(tonic_req(claims, req_msg)).await {
        Ok(_) => StatusCode::OK.into_response(),
        Err(s) => tonic_err(s),
    }
}

async fn handle_get_read_version(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> Response {
    let req_msg: GetReadVersionRequest =
        match json_to_msg("fdb_gateway.v1.GetReadVersionRequest", body) {
            Ok(m) => m,
            Err((c, m)) => return (c, Json(serde_json::json!({"message": m}))).into_response(),
        };
    let svc = gw.as_ref().clone();
    match svc.get_read_version(tonic_req(claims, req_msg)).await {
        Ok(resp) => match msg_to_json("fdb_gateway.v1.GetReadVersionResponse", resp.into_inner()) {
            Ok(v) => Json(v).into_response(),
            Err((c, m)) => (c, Json(serde_json::json!({"message": m}))).into_response(),
        },
        Err(s) => tonic_err(s),
    }
}

async fn handle_set_read_version(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> Response {
    let req_msg: SetReadVersionRequest =
        match json_to_msg("fdb_gateway.v1.SetReadVersionRequest", body) {
            Ok(m) => m,
            Err((c, m)) => return (c, Json(serde_json::json!({"message": m}))).into_response(),
        };
    let svc = gw.as_ref().clone();
    match svc.set_read_version(tonic_req(claims, req_msg)).await {
        Ok(_) => StatusCode::OK.into_response(),
        Err(s) => tonic_err(s),
    }
}

async fn handle_get(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> Response {
    let req_msg: GetRequest = match json_to_msg("fdb_gateway.v1.GetRequest", body) {
        Ok(m) => m,
        Err((c, m)) => return (c, Json(serde_json::json!({"message": m}))).into_response(),
    };
    let svc = gw.as_ref().clone();
    match svc.get(tonic_req(claims, req_msg)).await {
        Ok(resp) => match msg_to_json("fdb_gateway.v1.GetResponse", resp.into_inner()) {
            Ok(v) => Json(v).into_response(),
            Err((c, m)) => (c, Json(serde_json::json!({"message": m}))).into_response(),
        },
        Err(s) => tonic_err(s),
    }
}

async fn handle_set(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> Response {
    let req_msg: SetRequest = match json_to_msg("fdb_gateway.v1.SetRequest", body) {
        Ok(m) => m,
        Err((c, m)) => return (c, Json(serde_json::json!({"message": m}))).into_response(),
    };
    let svc = gw.as_ref().clone();
    match svc.set(tonic_req(claims, req_msg)).await {
        Ok(_) => StatusCode::OK.into_response(),
        Err(s) => tonic_err(s),
    }
}

async fn handle_delete(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> Response {
    let req_msg: DeleteRequest = match json_to_msg("fdb_gateway.v1.DeleteRequest", body) {
        Ok(m) => m,
        Err((c, m)) => return (c, Json(serde_json::json!({"message": m}))).into_response(),
    };
    let svc = gw.as_ref().clone();
    match svc.delete(tonic_req(claims, req_msg)).await {
        Ok(_) => StatusCode::OK.into_response(),
        Err(s) => tonic_err(s),
    }
}

async fn handle_clear_range(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> Response {
    let req_msg: ClearRangeRequest = match json_to_msg("fdb_gateway.v1.ClearRangeRequest", body) {
        Ok(m) => m,
        Err((c, m)) => return (c, Json(serde_json::json!({"message": m}))).into_response(),
    };
    let svc = gw.as_ref().clone();
    match svc.clear_range(tonic_req(claims, req_msg)).await {
        Ok(_) => StatusCode::OK.into_response(),
        Err(s) => tonic_err(s),
    }
}

async fn handle_mutate(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> Response {
    let req_msg: MutateRequest = match json_to_msg("fdb_gateway.v1.MutateRequest", body) {
        Ok(m) => m,
        Err((c, m)) => return (c, Json(serde_json::json!({"message": m}))).into_response(),
    };
    let svc = gw.as_ref().clone();
    match svc.mutate(tonic_req(claims, req_msg)).await {
        Ok(_) => StatusCode::OK.into_response(),
        Err(s) => tonic_err(s),
    }
}

async fn handle_execute_pipeline(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> Response {
    let req_msg: ExecutePipelineRequest =
        match json_to_msg("fdb_gateway.v1.ExecutePipelineRequest", body) {
            Ok(m) => m,
            Err((c, m)) => return (c, Json(serde_json::json!({"message": m}))).into_response(),
        };
    let svc = gw.as_ref().clone();
    match svc.execute_pipeline(tonic_req(claims, req_msg)).await {
        Ok(resp) => {
            match msg_to_json("fdb_gateway.v1.ExecutePipelineResponse", resp.into_inner()) {
                Ok(v) => Json(v).into_response(),
                Err((c, m)) => (c, Json(serde_json::json!({"message": m}))).into_response(),
            }
        }
        Err(s) => tonic_err(s),
    }
}

// ---------- streaming handlers (SSE) ----------------------------------------

async fn handle_get_range(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let req_msg: GetRangeRequest = match json_to_msg("fdb_gateway.v1.GetRangeRequest", body) {
        Ok(m) => m,
        Err((c, m)) => {
            return Err((c, Json(serde_json::json!({"message": m}))).into_response());
        }
    };
    let svc = gw.as_ref().clone();
    let tonic_stream = match svc.get_range(tonic_req(claims, req_msg)).await {
        Ok(resp) => resp.into_inner(),
        Err(s) => return Err(tonic_err(s)),
    };
    let sse_stream = tonic_stream.map(|item| -> Result<Event, std::convert::Infallible> {
        Ok(match item {
            Ok(page) => match msg_to_json("fdb_gateway.v1.GetRangePage", page) {
                Ok(v) => Event::default().json_data(v).unwrap(),
                Err((_, m)) => Event::default().event("error").data(m),
            },
            Err(s) => Event::default().event("error").data(s.message()),
        })
    });
    Ok(Sse::new(sse_stream))
}

async fn handle_get_mapped_range(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let req_msg: GetMappedRangeRequest =
        match json_to_msg("fdb_gateway.v1.GetMappedRangeRequest", body) {
            Ok(m) => m,
            Err((c, m)) => {
                return Err((c, Json(serde_json::json!({"message": m}))).into_response());
            }
        };
    let svc = gw.as_ref().clone();
    let tonic_stream = match svc.get_mapped_range(tonic_req(claims, req_msg)).await {
        Ok(resp) => resp.into_inner(),
        Err(s) => return Err(tonic_err(s)),
    };
    let sse_stream = tonic_stream.map(|item| -> Result<Event, std::convert::Infallible> {
        Ok(match item {
            Ok(page) => match msg_to_json("fdb_gateway.v1.GetMappedRangePage", page) {
                Ok(v) => Event::default().json_data(v).unwrap(),
                Err((_, m)) => Event::default().event("error").data(m),
            },
            Err(s) => Event::default().event("error").data(s.message()),
        })
    });
    Ok(Sse::new(sse_stream))
}

async fn handle_watch(
    State(gw): State<Gw>,
    Extension(claims): Extension<Arc<Claims>>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let req_msg: WatchRequest = match json_to_msg("fdb_gateway.v1.WatchRequest", body) {
        Ok(m) => m,
        Err((c, m)) => {
            return Err((c, Json(serde_json::json!({"message": m}))).into_response());
        }
    };
    let svc = gw.as_ref().clone();
    let tonic_stream = match svc.watch(tonic_req(claims, req_msg)).await {
        Ok(resp) => resp.into_inner(),
        Err(s) => return Err(tonic_err(s)),
    };
    let sse_stream = tonic_stream.map(|item| -> Result<Event, std::convert::Infallible> {
        Ok(match item {
            Ok(_) => Event::default().data("{}"),
            Err(s) => Event::default().event("error").data(s.message()),
        })
    });
    Ok(Sse::new(sse_stream))
}

// ---------- router ----------------------------------------------------------

fn json_router(gateway: Arc<GatewayServer>, auth: AuthState) -> Router {
    use tower_http::cors::{Any, CorsLayer};
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    Router::new()
        .route("/fdb_gateway.v1.FdbGateway/Ping", post(handle_ping))
        .route(
            "/fdb_gateway.v1.FdbGateway/BeginTransaction",
            post(handle_begin_transaction),
        )
        .route("/fdb_gateway.v1.FdbGateway/Commit", post(handle_commit))
        .route("/fdb_gateway.v1.FdbGateway/Rollback", post(handle_rollback))
        .route(
            "/fdb_gateway.v1.FdbGateway/GetReadVersion",
            post(handle_get_read_version),
        )
        .route(
            "/fdb_gateway.v1.FdbGateway/SetReadVersion",
            post(handle_set_read_version),
        )
        .route("/fdb_gateway.v1.FdbGateway/Get", post(handle_get))
        .route("/fdb_gateway.v1.FdbGateway/Set", post(handle_set))
        .route("/fdb_gateway.v1.FdbGateway/Delete", post(handle_delete))
        .route(
            "/fdb_gateway.v1.FdbGateway/ClearRange",
            post(handle_clear_range),
        )
        .route("/fdb_gateway.v1.FdbGateway/Mutate", post(handle_mutate))
        .route(
            "/fdb_gateway.v1.FdbGateway/ExecutePipeline",
            post(handle_execute_pipeline),
        )
        .route(
            "/fdb_gateway.v1.FdbGateway/GetRange",
            post(handle_get_range),
        )
        .route(
            "/fdb_gateway.v1.FdbGateway/GetMappedRange",
            post(handle_get_mapped_range),
        )
        .route("/fdb_gateway.v1.FdbGateway/Watch", post(handle_watch))
        .route_layer(middleware::from_fn_with_state(auth, jwt_middleware))
        .layer(cors)
        .with_state(gateway)
}

// ---------- TLS config ------------------------------------------------------

pub struct TlsConfig {
    pub cert_path: String,
    pub key_path: String,
    pub client_ca_path: Option<String>,
}

async fn build_tls_acceptor(cfg: &TlsConfig) -> anyhow::Result<tokio_rustls::TlsAcceptor> {
    use rustls::ServerConfig;
    use rustls_pemfile::{certs, pkcs8_private_keys};
    use rustls_pki_types::{CertificateDer, PrivateKeyDer};

    let cert_pem = tokio::fs::read(&cfg.cert_path).await?;
    let key_pem = tokio::fs::read(&cfg.key_path).await?;

    let server_certs: Vec<CertificateDer<'static>> =
        certs(&mut cert_pem.as_slice()).collect::<Result<Vec<_>, _>>()?;
    let keys: Vec<_> =
        pkcs8_private_keys(&mut key_pem.as_slice()).collect::<Result<Vec<_>, _>>()?;
    let key = keys
        .into_iter()
        .next()
        .ok_or_else(|| anyhow::anyhow!("no private key in TLS_KEY_FILE"))?;
    let key = PrivateKeyDer::Pkcs8(key);

    // Explicit ring provider: the only rustls crypto backend this crate enables (and
    // the one tonic's TLS uses). rustls deprecates it for lacking post-quantum key
    // exchange; switching to aws-lc-rs is a separate decision.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()?;

    let mut tls_config = if let Some(ca_path) = &cfg.client_ca_path {
        use rustls::server::WebPkiClientVerifier;
        use rustls::RootCertStore;
        let ca_pem = tokio::fs::read(ca_path).await?;
        let ca_certs: Vec<CertificateDer<'static>> =
            certs(&mut ca_pem.as_slice()).collect::<Result<Vec<_>, _>>()?;
        let mut roots = RootCertStore::empty();
        for c in ca_certs {
            roots.add(c)?;
        }
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider).build()?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(server_certs, key)?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(server_certs, key)?
    };

    tls_config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(tls_config)))
}

// ---------- server entry point ----------------------------------------------

pub async fn http_json_server(
    addr: SocketAddr,
    gateway: Arc<GatewayServer>,
    tls: Option<TlsConfig>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let auth = AuthState {
        secret: std::env::var("JWT_SECRET").ok().map(Arc::new),
        audience: std::env::var("JWT_AUDIENCE").ok(),
        issuer: std::env::var("JWT_ISSUER").ok(),
    };
    let app = json_router(gateway, auth);
    let listener = TcpListener::bind(addr).await?;

    match tls {
        None => {
            tracing::info!("HTTP+JSON server listening on http://{addr}");
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown.wait_for(|v| *v).await;
                })
                .await?;
        }
        Some(tls_cfg) => {
            let is_mtls = tls_cfg.client_ca_path.is_some();
            let acceptor = build_tls_acceptor(&tls_cfg).await?;
            if is_mtls {
                tracing::info!("HTTP+JSON server listening on https://{addr} (mTLS)");
            } else {
                tracing::info!("HTTP+JSON server listening on https://{addr} (TLS)");
            }
            // Manual TLS accept loop — axum::serve doesn't support TLS natively.
            loop {
                tokio::select! {
                    res = listener.accept() => {
                        let (stream, _peer) = match res {
                            Ok(s) => s,
                            Err(e) => {
                                tracing::warn!("HTTP+JSON accept error: {e}");
                                continue;
                            }
                        };
                        let acceptor = acceptor.clone();
                        let router = app.clone();
                        tokio::spawn(async move {
                            let tls_stream = match acceptor.accept(stream).await {
                                Ok(s) => s,
                                Err(e) => {
                                    tracing::debug!("TLS handshake failed: {e}");
                                    return;
                                }
                            };
                            let io = hyper_util::rt::TokioIo::new(tls_stream);
                            let hyper_svc = hyper::service::service_fn(
                                move |req: hyper::Request<hyper::body::Incoming>| {
                                    use tower::Service;
                                    let mut inner = router.clone();
                                    let (parts, body) = req.into_parts();
                                    let req = axum::http::Request::from_parts(
                                        parts,
                                        axum::body::Body::new(body),
                                    );
                                    async move { inner.call(req).await }
                                },
                            );
                            if let Err(e) = hyper_util::server::conn::auto::Builder::new(
                                hyper_util::rt::TokioExecutor::new(),
                            )
                            .serve_connection(io, hyper_svc)
                            .await
                            {
                                tracing::debug!("HTTP+JSON connection error: {e}");
                            }
                        });
                    }
                    _ = shutdown.wait_for(|v| *v) => break,
                }
            }
        }
    }
    Ok(())
}
