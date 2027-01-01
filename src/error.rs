//! The application error type, plus the helpers that apply the `exn`
//! convention (`Fluxer`, `Http`, `Media`, `Database`, ...).
//!
//! [`AppError`] is a structured enum (thiserror) whose variants carry the
//! underlying database, Fluxer, HTTP and media errors, wrapped in [`exn::Exn`]
//! for propagation with context frames.
//!
//! The `#[from]` attributes do double duty: they convert the foreign error
//! into the typed variant, and they are what makes thiserror generate
//! `Error::source()` for that variant. `Exn::new` walks `Error::source()` when
//! it builds a frame tree, so wrapping an error as `AppError::Database(err)` /
//! `AppError::Fluxer(err)` / `AppError::Http(err)` keeps the cause attached as
//! a child frame instead of as opaque text. (exn degrades those source frames
//! to their `Display` string — the concrete type is erased — but the message
//! chain survives, and it is only visible through `?err`: `Display` for `Exn`
//! prints the top frame alone, `Debug` prints the whole tree.)
//!
//! # Convention
//!
//! * `or_raise(|| AppError::internal("..."))` adds a human context frame to a
//!   result that is already typed. The message says what the code was doing
//!   ("Failed to fetch message 123"); never interpolate the cause into it —
//!   the child frame already carries it.
//! * [`fluxer`] wraps a `ClientError`; [`execute`] wraps the raw
//!   `ExecuteEndpointRequestError` that `http_client().execute(..)` returns
//!   (converted through `ClientError` first). Both land in `AppError::Fluxer`.
//! * `crate::db::database_error` wraps a `sqlx::Error` as
//!   `AppError::Database`.
//! * A leaf error with no cause of its own is built directly as
//!   `Exn::new(AppError::X(err))` rather than flattened into a `String`.
//! * When logging an `Exn`, log it with `?err` (Debug: the frame chain), not
//!   `%err` (Display: the top frame only).

use exn::Exn;
use fluxer_neptunium::{client::ClientError, http::endpoints::ExecuteEndpointRequestError};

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

/// Wraps a raw endpoint execution result, preserving the API error as a source
/// frame instead of flattening it to a string.
///
/// `http_client().execute(..)` fails with `ExecuteEndpointRequestError` rather
/// than `ClientError`, so [`fluxer`] does not fit it directly; this converts
/// through `ClientError::from` first (the same conversion the crate's own
/// endpoint extension methods do) and then wraps as [`AppError::Fluxer`].
pub fn execute<T>(result: core::result::Result<T, ExecuteEndpointRequestError>) -> Result<T> {
    fluxer(result.map_err(ClientError::from))
}

#[cfg(test)]
mod tests {
    use exn::ResultExt;

    use super::*;

    #[test]
    fn debug_keeps_the_frame_chain_that_display_drops() {
        // A context frame raised over a typed cause: the `AppError::Fluxer`
        // frame (and the gateway detail inside it) is a child of the context.
        let err = fluxer::<()>(Err(ClientError::UnexpectedDataReceived(
            "child frame detail".to_string(),
        )))
        .or_raise(|| AppError::internal("Failed to fetch message 123"))
        .expect_err("the raised error must stay an error");

        // Display prints only the top frame...
        let display = format!("{err}");
        assert_eq!(display, "Failed to fetch message 123");
        assert!(!display.contains("child frame detail"));

        // ...while Debug prints the whole tree, child included.
        let debug = format!("{err:?}");
        assert!(debug.contains("Failed to fetch message 123"));
        assert!(debug.contains("child frame detail"));
    }
}
