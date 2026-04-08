use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;

use crate::otel::MetadataInjector;
use crate::proto::fdb_gateway_client::FdbGatewayClient;

/// Injects `Authorization: Bearer <token>` (when a token is set) and the W3C
/// `traceparent` header (when an active OTel span exists) on every request.
#[derive(Clone)]
pub(crate) struct BearerInterceptor(pub(crate) Option<String>);

impl tonic::service::Interceptor for BearerInterceptor {
    fn call(
        &mut self,
        mut req: tonic::Request<()>,
    ) -> std::result::Result<tonic::Request<()>, tonic::Status> {
        // JWT bearer token injection.
        if let Some(token) = &self.0 {
            let val = format!("Bearer {token}")
                .parse()
                .map_err(|_| tonic::Status::internal("bearer token contains invalid characters"))?;
            req.metadata_mut().insert("authorization", val);
        }

        // W3C traceparent injection — propagates the current OTel span context
        // into the outgoing gRPC metadata so the server can continue the trace.
        // If no OTel global propagator is registered (or no span is active) this
        // is a no-op: the propagator produces no headers for an invalid context.
        use tracing_opentelemetry::OpenTelemetrySpanExt;

        let cx = tracing::Span::current().context();
        opentelemetry::global::get_text_map_propagator(|propagator| {
            propagator.inject_context(&cx, &mut MetadataInjector(req.metadata_mut()));
        });

        Ok(req)
    }
}

/// The concrete tonic stub type used by both `AsyncFdbGatewayClient` and
/// `AsyncTransaction`. Cheap to clone (the underlying `Channel` is
/// reference-counted).
pub(crate) type Stub = FdbGatewayClient<InterceptedService<Channel, BearerInterceptor>>;
