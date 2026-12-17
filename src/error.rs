use std::fmt;

use exn::Exn;

/// Error kinds for categorization and machine recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// Missing or invalid configuration (env vars).
    Config,
    /// The Fluxer API or gateway returned an error.
    Fluxer,
    /// A database or internal error.
    Internal,
}

/// The core application error type.
#[derive(Debug)]
pub struct AppError {
    pub kind: ErrorKind,
    pub message: String,
}

impl AppError {
    /// Creates a new AppError with the specified kind and message.
    #[must_use]
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

impl fmt::Display for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{:?}] {}", self.kind, self.message)
    }
}

impl std::error::Error for AppError {}

/// The application result type: `exn::Result<T, AppError>`.
pub type Result<T> = exn::Result<T, AppError>;

/// Wraps a Fluxer client error into the application error type.
pub fn fluxer_error<T>(
    result: core::result::Result<T, fluxer_neptunium::client::ClientError>,
) -> Result<T> {
    result.map_err(|err| Exn::new(AppError::new(ErrorKind::Fluxer, err.to_string())))
}
