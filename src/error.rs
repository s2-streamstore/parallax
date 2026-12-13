use miette::Diagnostic;
use thiserror::Error;

#[derive(Error, Debug, Diagnostic)]
pub enum Error {
    #[error("config: {0}")]
    Config(String),

    #[error("S2: {0}")]
    S2(#[from] s2_sdk::types::S2Error),

    #[error("{0}")]
    Invalid(String),

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("model: {0}")]
    Model(String),

    #[error("json: {0}")]
    Json(#[from] serde_json::Error),

    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, Error>;
