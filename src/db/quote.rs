//! SQL for the `quote` table.
//!
//! A quote is identified by `(guild_id, name)` — see the module docs of
//! [`super`] for why entries are guild-scoped. Names are compared
//! case-sensitively (byte-for-byte) everywhere, so `Pie` and `pie` are two
//! different quotes, consistently across add, remove and lookup.

use sqlx::PgPool;

use super::{InsertOutcome, database_error, is_unique_violation};
use crate::error::Result;

/// Inserts a new quote for `guild_id`, returning whether it was created or
/// already existed.
///
/// `created_at` is left to the column default (`now()`).
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] for any database failure other
/// than a duplicate key.
pub async fn add_quote(
    db: &PgPool,
    guild_id: i64,
    user_id: i64,
    name: &str,
    url: &str,
) -> Result<InsertOutcome> {
    let result = sqlx::query!(
        r#"INSERT INTO quote (guild_id, user_id, name, url) VALUES ($1, $2, $3, $4)"#,
        guild_id,
        user_id,
        name,
        url
    )
    .execute(db)
    .await;

    match result {
        Ok(_) => Ok(InsertOutcome::Inserted),
        Err(err) if is_unique_violation(&err) => Ok(InsertOutcome::AlreadyExists),
        Err(err) => Err(database_error(err)),
    }
}

/// Lists `user_id`'s own quote names in `guild_id`, oldest first
/// (`created_at ASC`, ties broken on `name` so the order is total and the
/// numbered `!remove` listing is stable as new entries are appended).
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn list_own_quotes(db: &PgPool, guild_id: i64, user_id: i64) -> Result<Vec<String>> {
    let rows = sqlx::query_scalar!(
        r#"SELECT name FROM quote WHERE guild_id = $1 AND user_id = $2 ORDER BY created_at ASC, name ASC"#,
        guild_id,
        user_id
    )
    .fetch_all(db)
    .await
    .map_err(database_error)?;

    Ok(rows)
}

/// Finds the user who added `name` in `guild_id`, or `None` when the guild has
/// no such quote.
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn find_quote_owner(db: &PgPool, guild_id: i64, name: &str) -> Result<Option<i64>> {
    let owner = sqlx::query_scalar!(
        r#"SELECT user_id FROM quote WHERE guild_id = $1 AND name = $2"#,
        guild_id,
        name
    )
    .fetch_optional(db)
    .await
    .map_err(database_error)?;

    Ok(owner)
}

/// Deletes `name` from `guild_id`, returning whether a row was deleted.
///
/// A `false` return means the row disappeared between the ownership check and
/// the delete (a concurrent `!remove`).
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn remove_quote(db: &PgPool, guild_id: i64, name: &str) -> Result<bool> {
    let result = sqlx::query!(
        r#"DELETE FROM quote WHERE guild_id = $1 AND name = $2"#,
        guild_id,
        name
    )
    .execute(db)
    .await
    .map_err(database_error)?;

    Ok(result.rows_affected() > 0)
}
