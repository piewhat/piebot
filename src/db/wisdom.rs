//! SQL for the `wisdom` table.
//!
//! A wisdom is identified by `(guild_id, phrase)` — see the module docs of
//! [`super`] for why entries are guild-scoped.

use sqlx::PgPool;

use super::{InsertOutcome, database_error, is_unique_violation};
use crate::error::Result;

/// A wisdom row as read for display.
#[derive(Debug, Clone)]
pub struct Wisdom {
    /// The user who added the phrase.
    pub user_id: i64,
    /// The phrase itself.
    pub phrase: String,
    /// When the phrase was added.
    pub created_at: sqlx::types::time::OffsetDateTime,
}

/// Inserts a new wisdom for `guild_id`, returning whether it was created or
/// already existed.
///
/// `created_at` is left to the column default (`now()`).
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] for any database failure other
/// than a duplicate key.
pub async fn add_wisdom(
    db: &PgPool,
    guild_id: i64,
    user_id: i64,
    phrase: &str,
) -> Result<InsertOutcome> {
    let result = sqlx::query!(
        r#"INSERT INTO wisdom (guild_id, user_id, phrase) VALUES ($1, $2, $3)"#,
        guild_id,
        user_id,
        phrase
    )
    .execute(db)
    .await;

    match result {
        Ok(_) => Ok(InsertOutcome::Inserted),
        Err(err) if is_unique_violation(&err) => Ok(InsertOutcome::AlreadyExists),
        Err(err) => Err(database_error(err)),
    }
}

/// Returns a random wisdom from the guild, or `None` when the guild has none.
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn random_wisdom(db: &PgPool, guild_id: i64) -> Result<Option<Wisdom>> {
    sqlx::query_as!(
        Wisdom,
        r#"SELECT user_id, phrase, created_at FROM wisdom WHERE guild_id = $1 ORDER BY RANDOM() LIMIT 1"#,
        guild_id
    )
    .fetch_optional(db)
    .await
    .map_err(database_error)
}

/// Whether `guild_id` has any wisdom saved at all.
///
/// Used by `!wisdom` to tell "this server has nothing saved yet" apart from
/// "nothing matches your search". Delegates to [`random_wisdom`]: it returns
/// `Some` exactly when the guild has at least one row, and it reuses an
/// existing query instead of adding one (which would need a new `.sqlx`
/// offline cache entry).
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn guild_has_wisdom(db: &PgPool, guild_id: i64) -> Result<bool> {
    Ok(random_wisdom(db, guild_id).await?.is_some())
}

/// Returns the first wisdom in the guild whose phrase contains `query`,
/// case-insensitively, or `None` when there is no match.
///
/// `%`, `_` and `\` in `query` are matched literally (see [`like_pattern`]).
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn search_wisdom(db: &PgPool, guild_id: i64, query: &str) -> Result<Option<Wisdom>> {
    let pattern = like_pattern(query);
    sqlx::query_as!(
        Wisdom,
        r#"SELECT user_id, phrase, created_at FROM wisdom WHERE guild_id = $1 AND phrase ILIKE $2 ESCAPE E'\\' LIMIT 1"#,
        guild_id,
        pattern
    )
    .fetch_optional(db)
    .await
    .map_err(database_error)
}

/// Lists `user_id`'s own wisdom phrases in `guild_id`, oldest first
/// (`created_at ASC`, ties broken on `phrase` so the order is total and the
/// numbered `!remove` listing is stable as new entries are appended).
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn list_own_wisdom(db: &PgPool, guild_id: i64, user_id: i64) -> Result<Vec<String>> {
    let rows = sqlx::query_scalar!(
        r#"SELECT phrase FROM wisdom WHERE guild_id = $1 AND user_id = $2 ORDER BY created_at ASC, phrase ASC"#,
        guild_id,
        user_id
    )
    .fetch_all(db)
    .await
    .map_err(database_error)?;

    Ok(rows)
}

/// Finds the user who added `phrase` in `guild_id`, or `None` when the guild
/// has no such wisdom.
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn find_wisdom_owner(db: &PgPool, guild_id: i64, phrase: &str) -> Result<Option<i64>> {
    let owner = sqlx::query_scalar!(
        r#"SELECT user_id FROM wisdom WHERE guild_id = $1 AND phrase = $2"#,
        guild_id,
        phrase
    )
    .fetch_optional(db)
    .await
    .map_err(database_error)?;

    Ok(owner)
}

/// Deletes `phrase` from `guild_id`, returning whether a row was deleted.
///
/// A `false` return means the row disappeared between the ownership check and
/// the delete (a concurrent `!remove`).
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn remove_wisdom(db: &PgPool, guild_id: i64, phrase: &str) -> Result<bool> {
    let result = sqlx::query!(
        r#"DELETE FROM wisdom WHERE guild_id = $1 AND phrase = $2"#,
        guild_id,
        phrase
    )
    .execute(db)
    .await
    .map_err(database_error)?;

    Ok(result.rows_affected() > 0)
}

/// Builds an `ILIKE` pattern that matches `query` as a literal,
/// case-insensitive substring: `%query%` with the wildcard characters `%`,
/// `_` and the escape character `\` backslash-escaped.
///
/// The returned pattern is meant for `ILIKE $n ESCAPE E'\\'`, which states the
/// escape character explicitly rather than relying on the
/// `standard_conforming_strings`-dependent default.
#[must_use]
pub fn like_pattern(query: &str) -> String {
    let mut pattern = String::with_capacity(query.len() + 2);
    pattern.push('%');
    for ch in query.chars() {
        if matches!(ch, '%' | '_' | '\\') {
            pattern.push('\\');
        }
        pattern.push(ch);
    }
    pattern.push('%');
    pattern
}

#[cfg(test)]
mod tests {
    use super::like_pattern;

    #[test]
    fn like_pattern_wraps_plain_text() {
        assert_eq!(like_pattern("be excellent"), "%be excellent%");
    }

    #[test]
    fn like_pattern_escapes_wildcards() {
        assert_eq!(like_pattern("100%"), "%100\\%%");
        assert_eq!(like_pattern("a_b"), "%a\\_b%");
        assert_eq!(like_pattern("\\"), "%\\\\%");
    }

    #[test]
    fn like_pattern_escapes_every_occurrence() {
        assert_eq!(like_pattern("%_%"), "%\\%\\_\\%%");
    }

    #[test]
    fn like_pattern_is_case_preserving() {
        assert_eq!(like_pattern("Be Excellent"), "%Be Excellent%");
    }
}
