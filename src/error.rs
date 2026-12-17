#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("fetch: {0}")]
    Fetch(String),

    #[error("write: {0}")]
    Write(String),
}
