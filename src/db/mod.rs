//! All SQL access lives here, in small typed functions.
//!
//! Command handlers call these functions instead of embedding `sqlx::query!`
//! macros, so the SQL and the schema decisions it relies on live in one place:
//!
//! * Entries are **guild-scoped**: a wisdom is identified by
//!   `(guild_id, phrase)` and a quote by `(guild_id, name)`, matching the
//!   `!remove` path and the guild-wide `!wisdom [query]` lookup. Within one
//!   guild a phrase/name is therefore unique, so duplicate adds are reported
//!   as "already exists" and an owner lookup or delete matches exactly one
//!   row.
//! * `created_at` is `timestamptz NOT NULL DEFAULT now()`; inserts no longer
//!   bind a timestamp.
//! * Quote names are matched byte-for-byte (case-sensitive), as before; wisdom
//!   search is case-insensitive (`ILIKE`) with `%`, `_` and `\` in the query
//!   escaped ([`wisdom::like_pattern`]).
//!
//! Every operation returns [`crate::error::AppError::Database`] on failure,
//! keeping the underlying `sqlx::Error` in the `exn` source chain; the one
//! expected failure — a duplicate key on insert — is turned into
//! [`InsertOutcome::AlreadyExists`] instead of an error.

pub mod playlist;
pub mod quote;
pub mod starboard;
pub mod wisdom;

use exn::Exn;

use crate::error::AppError;

/// The outcome of inserting a new wisdom or quote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertOutcome {
    /// The row was inserted.
    Inserted,
    /// A row with the same key already exists (unique constraint violation).
    AlreadyExists,
}

/// Wraps a `sqlx::Error` as [`AppError::Database`] in an `exn` exception.
///
/// `Exn::new` walks the error's source chain, so the driver-level error stays
/// attached as a child frame.
pub(crate) fn database_error(err: sqlx::Error) -> Exn<AppError> {
    Exn::new(AppError::Database(err))
}

/// Whether `err` is a unique/primary-key constraint violation.
///
/// Used to turn a duplicate `!add` into a user-facing "already exists" reply
/// while every other database failure surfaces as [`AppError::Database`].
pub(crate) fn is_unique_violation(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Database(db) => db.is_unique_violation(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;
    use std::fmt;

    use sqlx::error::{DatabaseError, ErrorKind};

    use super::is_unique_violation;

    /// A stand-in database error carrying a canned [`ErrorKind`].
    #[derive(Debug)]
    struct FakeDbError {
        unique: bool,
    }

    impl fmt::Display for FakeDbError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("fake database error")
        }
    }

    impl StdError for FakeDbError {}

    impl DatabaseError for FakeDbError {
        fn message(&self) -> &str {
            "fake database error"
        }

        fn as_error(&self) -> &(dyn StdError + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn StdError + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn StdError + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> ErrorKind {
            if self.unique {
                ErrorKind::UniqueViolation
            } else {
                ErrorKind::NotNullViolation
            }
        }
    }

    fn db_error(unique: bool) -> sqlx::Error {
        sqlx::Error::Database(Box::new(FakeDbError { unique }))
    }

    #[test]
    fn detects_unique_violation() {
        assert!(is_unique_violation(&db_error(true)));
    }

    #[test]
    fn ignores_other_database_errors() {
        assert!(!is_unique_violation(&db_error(false)));
    }

    #[test]
    fn ignores_non_database_errors() {
        assert!(!is_unique_violation(&sqlx::Error::RowNotFound));
    }
}
