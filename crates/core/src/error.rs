use auriga_protocol::Failure;
use auriga_protocol::rpc::RpcError;

#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    #[error("not found: {0}")]
    NotFound(String),
    #[error("stale request: {0}")]
    StaleRequest(String),
    #[error("invalid state: {0}")]
    InvalidState(String),
    #[error("invalid params: {0}")]
    InvalidParams(String),
    #[error("not implemented: {0}")]
    NotImplemented(String),
    #[error("{0}")]
    Failure(Failure),
    #[error("store: {0}")]
    Store(#[from] auriga_store::StoreError),
}

impl From<Failure> for CoreError {
    fn from(f: Failure) -> Self {
        Self::Failure(f)
    }
}

impl From<CoreError> for RpcError {
    fn from(e: CoreError) -> Self {
        match e {
            CoreError::NotFound(m) => RpcError::not_found(m),
            CoreError::StaleRequest(m) => RpcError::stale_request(m),
            CoreError::InvalidState(m) => RpcError::invalid_state(m),
            CoreError::InvalidParams(m) => RpcError::invalid_params(m),
            CoreError::NotImplemented(m) => RpcError::not_implemented(m),
            CoreError::Failure(f) => RpcError::failure(f),
            CoreError::Store(auriga_store::StoreError::NativeOwned) => {
                RpcError::invalid_state("Codex thread already owned")
            }
            CoreError::Store(s) => RpcError::internal(s.to_string()),
        }
    }
}

pub type Result<T> = std::result::Result<T, CoreError>;
