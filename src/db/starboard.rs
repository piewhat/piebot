//! SQL for the `starboard_entries` table.
//!
//! Starboard entries used to live only in memory, so a restart lost the link
//! between an original message and its starboard message: the bot then posted
//! a duplicate entry, and reaction removals on older messages did nothing.
//! Persisting the mapping keeps both paths working across restarts.
//!
//! The primary key is `original_message_id`: Fluxer message IDs are globally
//! unique snowflakes, and reaction events carry only the message ID (the guild
//! ID is optional on them). `guild_id` and `original_channel_id` are kept for
//! bookkeeping and future per-guild cleanup.

use sqlx::PgPool;

use super::database_error;
use crate::error::Result;

/// A persisted starboard entry.
///
/// The field names match the selected columns so `query_as!` can build the
/// struct directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StarboardEntryRow {
    /// The channel the starboard message lives in.
    pub starboard_channel_id: i64,
    /// The starboard message mirroring the original.
    pub starboard_message_id: i64,
}

/// Returns the starboard entry for `original_message_id`, or `None` when the
/// message has never been starboarded.
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn find_starboard_entry(
    db: &PgPool,
    original_message_id: i64,
) -> Result<Option<StarboardEntryRow>> {
    sqlx::query_as!(
        StarboardEntryRow,
        r#"SELECT starboard_channel_id, starboard_message_id FROM starboard_entries WHERE original_message_id = $1"#,
        original_message_id
    )
    .fetch_optional(db)
    .await
    .map_err(database_error)
}

/// Inserts or updates the starboard entry for `original_message_id`.
///
/// Upsert: a second reaction racing the first one to cross the threshold
/// overwrites the entry instead of failing on the primary key.
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn save_starboard_entry(
    db: &PgPool,
    original_message_id: i64,
    guild_id: i64,
    original_channel_id: i64,
    starboard_channel_id: i64,
    starboard_message_id: i64,
) -> Result<()> {
    sqlx::query!(
        r#"INSERT INTO starboard_entries (original_message_id, guild_id, original_channel_id, starboard_channel_id, starboard_message_id) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (original_message_id) DO UPDATE SET original_channel_id = EXCLUDED.original_channel_id, starboard_channel_id = EXCLUDED.starboard_channel_id, starboard_message_id = EXCLUDED.starboard_message_id"#,
        original_message_id,
        guild_id,
        original_channel_id,
        starboard_channel_id,
        starboard_message_id
    )
    .execute(db)
    .await
    .map_err(database_error)?;

    Ok(())
}

/// Deletes the starboard entry for `original_message_id`.
///
/// Deleting a missing entry is not an error: the entry may already have been
/// removed concurrently.
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn delete_starboard_entry(db: &PgPool, original_message_id: i64) -> Result<()> {
    sqlx::query!(
        r#"DELETE FROM starboard_entries WHERE original_message_id = $1"#,
        original_message_id
    )
    .execute(db)
    .await
    .map_err(database_error)?;

    Ok(())
}
