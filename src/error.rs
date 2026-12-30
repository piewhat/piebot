//! The application error type.
//!
//! [`AppError`] is a structured enum (thiserror) that preserves source chains
//! for database and gateway errors, wrapped in [`exn::Exn`] for propagation
//! with context frames. `Exn::new` walks the source chain of the error it is
//! given, so wrapping the underlying `sqlx::Error` / `reqwest::Error` /
//! `ClientError` in the typed variant (`AppError::Database(err)` and friends)
//! keeps it as a source frame instead of flattening it to a string. The
//! `#[from]` attributes are not relied on for that: the `Result` alias is
//! `exn::Result<T, AppError>`, so `?` never converts into a bare `AppError`.

use exn::Exn;
use fluxer_neptunium::client::ClientError;

/// The core application error type.
#[derive(Debug, thiserror::Error)]
pub enum AppError {
    /// Missing or invalid configuration (environment variables, URLs).
    #[error("configuration error: {0}")]
    Config(String),

    /// The Fluxer API or gateway returned an error.
    #[error("fluxer error: {0}")]
    Fluxer(#[from] ClientError),

    /// A database error.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),

    /// An HTTP error outside the Fluxer API (image search, etc.).
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),

    /// A media stream could not be resolved or fetched (see
    /// [`crate::voice::ytdlp::MediaError`]). Typed so the voice session can
    /// tell a broken media path from an unplayable track without matching on
    /// error text.
    #[error("{0}")]
    Media(#[from] crate::voice::ytdlp::MediaError),

    /// An internal error with context.
    #[error("{0}")]
    Internal(String),
}

impl AppError {
    /// Creates a configuration error.
    #[must_use]
    pub fn config(msg: impl Into<String>) -> Self {
        Self::Config(msg.into())
    }

    /// Creates an internal error.
    #[must_use]
    pub fn internal(msg: impl Into<String>) -> Self {
        Self::Internal(msg.into())
    }
}

/// The application result type: `exn::Result<T, AppError>`.
pub type Result<T> = exn::Result<T, AppError>;

/// Wraps a Fluxer client result, preserving the gateway error as a source
/// frame instead of flattening it to a string.
pub fn fluxer<T>(result: core::result::Result<T, ClientError>) -> Result<T> {
    result.map_err(|err| Exn::new(AppError::Fluxer(err)))
}
