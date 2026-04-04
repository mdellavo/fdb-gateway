#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("transport: {0}")]
    Transport(#[from] tonic::transport::Error),
    #[error("status {}: {}", .0.code(), .0.message())]
    Status(#[from] tonic::Status),
    #[error("invalid endpoint URI: {0}")]
    InvalidUri(String),
}

pub type Result<T> = std::result::Result<T, Error>;
