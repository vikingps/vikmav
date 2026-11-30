use std::time::Duration;
#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
    #[error("invalid query or configuration: {0}")]
    Invalid(String),
    #[error("no admissible access path covers the outstanding facts")]
    NoPlan,
    #[error("alternative path cannot establish the requested facts: {0}")]
    UnsupportedPath(String),
    #[error("provider cannot guarantee an atomic snapshot")]
    SnapshotUnavailable,
    #[error("provider changed during the read: {0}")]
    Changed(String),
    #[error("invalid or incomplete provider response: {0}")]
    Protocol(String),
    #[error("deadline exceeded")]
    Deadline,
    #[error("rate limited; retry after {0:?}")]
    RateLimited(Duration),
    #[error("HTTP status {0}")]
    Http(u16),
    #[error("transport error: {0}")]
    Transport(String),
    #[error("configured resource limit exceeded: {0}")]
    Limit(&'static str),
}
