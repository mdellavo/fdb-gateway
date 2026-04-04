use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;

use crate::proto::fdb_gateway_client::FdbGatewayClient;

/// Optionally injects `Authorization: Bearer <token>` on every request.
#[derive(Clone)]
pub(crate) struct BearerInterceptor(pub(crate) Option<String>);

impl tonic::service::Interceptor for BearerInterceptor {
    fn call(
        &mut self,
        mut req: tonic::Request<()>,
    ) -> std::result::Result<tonic::Request<()>, tonic::Status> {
        if let Some(token) = &self.0 {
            let val = format!("Bearer {token}")
                .parse()
                .map_err(|_| tonic::Status::internal("bearer token contains invalid characters"))?;
            req.metadata_mut().insert("authorization", val);
        }
        Ok(req)
    }
}

/// The concrete tonic stub type used by both `AsyncFdbGatewayClient` and
/// `AsyncTransaction`. Cheap to clone (the underlying `Channel` is
/// reference-counted).
pub(crate) type Stub = FdbGatewayClient<InterceptedService<Channel, BearerInterceptor>>;
