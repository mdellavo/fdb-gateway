/// Errors returned by fdb-gateway-client operations.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A tonic transport-layer error (connection refused, TLS handshake
    /// failure, etc.).
    #[error("transport: {0}")]
    Transport(#[from] tonic::transport::Error),

    /// A gRPC status error returned by the gateway.
    ///
    /// Notable codes:
    /// - [`tonic::Code::Aborted`] — FDB transaction conflict; retry the
    ///   transaction. [`AsyncFdbGatewayClient::transactional`] handles this
    ///   automatically.
    /// - [`tonic::Code::NotFound`] — referenced transaction ID does not exist
    ///   (e.g. already committed or timed out).
    /// - [`tonic::Code::InvalidArgument`] — malformed request (missing key, etc.).
    ///
    /// [`AsyncFdbGatewayClient::transactional`]: crate::AsyncFdbGatewayClient::transactional
    #[error("status {}: {}", .0.code(), .0.message())]
    Status(#[from] tonic::Status),

    /// The endpoint URI passed to `connect` or `connect_tls` could not be
    /// parsed by tonic.
    #[error("invalid endpoint URI: {0}")]
    InvalidUri(String),
}

/// Alias for `std::result::Result<T, `[`Error`]`>`.
pub type Result<T> = std::result::Result<T, Error>;
