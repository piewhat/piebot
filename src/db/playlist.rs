//! SQL for the `saved_playlists` / `saved_playlist_tracks` tables.
//!
//! A saved playlist is a per-user, per-guild named link to a playlist on
//! YouTube or Spotify: it is identified by `(guild_id, owner_id, name)`, so
//! two users (or two guilds) can each own a playlist of the same name without
//! colliding. Every query is scoped by `guild_id` **and** `owner_id`: a user
//! can never read, play or delete another user's playlist, even by guessing
//! its name.
//!
//! A playlist stores only its `source_url`; playing it resolves that URL
//! through the normal `!play <url>` lookup path, so edits made on YouTube or
//! Spotify are picked up on the next play.
//!
//! Playlists saved before links were introduced are **snapshots**: their
//! `source_url` is `NULL` and their tracks live in `saved_playlist_tracks`,
//! ordered by `position` (0-based) and tied to the playlist by a composite
//! foreign key with `ON DELETE CASCADE`. They still play from those rows, and
//! `!playlist list` shows how many tracks they hold.
//!
//! Caps:
//!
//! * at most [`MAX_TRACKS_PER_PLAYLIST`] tracks are kept in a legacy snapshot
//!   playlist (a save used to keep the first ones and report how many were
//!   left out);
//! * a user may own at most [`MAX_PLAYLISTS_PER_USER`] playlists per guild.

use sqlx::PgPool;

use super::database_error;
use crate::error::Result;

/// The most tracks kept in one legacy snapshot playlist. Linked playlists
/// hold no track rows; the media cache prefetch is bounded separately (see
/// [`crate::voice::prefetch::MAX_PREFETCH_TRACKS`]).
pub const MAX_TRACKS_PER_PLAYLIST: usize = 1000;

/// The most saved playlists one user may own in a guild.
pub const MAX_PLAYLISTS_PER_USER: usize = 20;

/// A track as stored in a legacy snapshot playlist.
///
/// `identifier` is the YouTube video id the playback path resolves with
/// yt-dlp; `title`, `author` and `duration_ms` are kept for display so listing
/// a playlist never needs to resolve anything.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedTrack {
    /// Source-specific identifier (a YouTube video ID).
    pub identifier: String,
    /// The track title.
    pub title: String,
    /// The track author/uploader.
    pub author: String,
    /// The track duration in milliseconds (0 for live streams).
    pub duration_ms: i64,
}

/// The `saved_playlists` row header: the playlist name and its linked
/// source URL (`None` for a legacy snapshot playlist).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlaylistHeader {
    /// The playlist's name.
    pub name: String,
    /// The linked playlist URL, or `None` for a legacy snapshot playlist.
    pub source_url: Option<String>,
}

/// A playlist as shown by `!playlist list`: its name, its linked URL (if any)
/// and its track count. A linked playlist has no track rows, so its
/// `track_count` is 0 and the list shows the URL instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlaylistSummary {
    /// The playlist's name.
    pub name: String,
    /// The linked playlist URL, or `None` for a legacy snapshot playlist.
    pub source_url: Option<String>,
    /// How many stored tracks it holds (0 for a linked playlist).
    pub track_count: i64,
}

/// The outcome of [`save_playlist`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaveOutcome {
    /// A new playlist was created.
    Created,
    /// An existing playlist of the same name was replaced (its original
    /// creation time, and so its place in `!playlist list`, is kept).
    Overwritten,
    /// The user already owns [`MAX_PLAYLISTS_PER_USER`] playlists in this guild
    /// and no playlist of this name exists to overwrite; nothing was written.
    LimitReached,
}

/// Lists `owner_id`'s playlists in `guild_id` with their track counts and
/// linked URLs, oldest first (ties broken on name so the order is total).
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn list_playlists(
    db: &PgPool,
    guild_id: i64,
    owner_id: i64,
) -> Result<Vec<PlaylistSummary>> {
    sqlx::query_as!(
        PlaylistSummary,
        r#"SELECT p.name, p.source_url, count(t.position) AS track_count FROM saved_playlists p LEFT JOIN saved_playlist_tracks t ON t.guild_id = p.guild_id AND t.owner_id = p.owner_id AND t.playlist_name = p.name WHERE p.guild_id = $1 AND p.owner_id = $2 GROUP BY p.name, p.source_url, p.created_at ORDER BY p.created_at ASC, p.name ASC"#,
        guild_id,
        owner_id
    )
    .fetch_all(db)
    .await
    .map_err(database_error)
}

/// Returns the header (name and linked URL) of `owner_id`'s playlist `name`
/// in `guild_id`, or `None` when no such playlist exists.
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn get_playlist(
    db: &PgPool,
    guild_id: i64,
    owner_id: i64,
    name: &str,
) -> Result<Option<PlaylistHeader>> {
    sqlx::query_as!(
        PlaylistHeader,
        r#"SELECT name, source_url FROM saved_playlists WHERE guild_id = $1 AND owner_id = $2 AND name = $3"#,
        guild_id,
        owner_id,
        name
    )
    .fetch_optional(db)
    .await
    .map_err(database_error)
}

/// Returns the stored tracks of `owner_id`'s legacy snapshot playlist `name`
/// in `guild_id`, in saved order (at most [`MAX_TRACKS_PER_PLAYLIST`]). A
/// linked playlist (or an unknown name) has no track rows and yields an empty
/// list.
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn list_tracks(
    db: &PgPool,
    guild_id: i64,
    owner_id: i64,
    name: &str,
) -> Result<Vec<SavedTrack>> {
    sqlx::query_as!(
        SavedTrack,
        r#"SELECT identifier, title, author, duration_ms FROM saved_playlist_tracks WHERE guild_id = $1 AND owner_id = $2 AND playlist_name = $3 ORDER BY position ASC LIMIT $4"#,
        guild_id,
        owner_id,
        name,
        i64::try_from(MAX_TRACKS_PER_PLAYLIST).unwrap_or(i64::MAX)
    )
    .fetch_all(db)
    .await
    .map_err(database_error)
}

/// Saves `source_url` as `owner_id`'s playlist `name` in `guild_id`.
///
/// A playlist of the same name is **overwritten**: the URL replaces the old
/// one and any legacy snapshot tracks are removed, in one transaction (so a
/// failure never leaves a half-replaced playlist behind). When the name is
/// new, the user's playlist count is checked against
/// [`MAX_PLAYLISTS_PER_USER`] first.
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn save_playlist(
    db: &PgPool,
    guild_id: i64,
    owner_id: i64,
    name: &str,
    source_url: &str,
) -> Result<SaveOutcome> {
    let mut tx = db.begin().await.map_err(database_error)?;

    let exists = sqlx::query_scalar!(
        r#"SELECT created_at FROM saved_playlists WHERE guild_id = $1 AND owner_id = $2 AND name = $3"#,
        guild_id,
        owner_id,
        name
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(database_error)?
    .is_some();

    if exists {
        sqlx::query!(
            r#"DELETE FROM saved_playlist_tracks WHERE guild_id = $1 AND owner_id = $2 AND playlist_name = $3"#,
            guild_id,
            owner_id,
            name
        )
        .execute(&mut *tx)
        .await
        .map_err(database_error)?;
        sqlx::query!(
            r#"UPDATE saved_playlists SET source_url = $4 WHERE guild_id = $1 AND owner_id = $2 AND name = $3"#,
            guild_id,
            owner_id,
            name,
            source_url
        )
        .execute(&mut *tx)
        .await
        .map_err(database_error)?;
    } else {
        let count = sqlx::query_scalar!(
            r#"SELECT count(*) AS count FROM saved_playlists WHERE guild_id = $1 AND owner_id = $2"#,
            guild_id,
            owner_id
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(database_error)?;
        if count >= i64::try_from(MAX_PLAYLISTS_PER_USER).unwrap_or(i64::MAX) {
            // Dropping the transaction rolls it back.
            return Ok(SaveOutcome::LimitReached);
        }
        sqlx::query!(
            r#"INSERT INTO saved_playlists (guild_id, owner_id, name, source_url) VALUES ($1, $2, $3, $4)"#,
            guild_id,
            owner_id,
            name,
            source_url
        )
        .execute(&mut *tx)
        .await
        .map_err(database_error)?;
    }

    tx.commit().await.map_err(database_error)?;

    Ok(if exists {
        SaveOutcome::Overwritten
    } else {
        SaveOutcome::Created
    })
}

/// Deletes `owner_id`'s playlist `name` in `guild_id` and its tracks (the
/// `ON DELETE CASCADE` foreign key removes them). Returns whether a playlist
/// was deleted.
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn delete_playlist(
    db: &PgPool,
    guild_id: i64,
    owner_id: i64,
    name: &str,
) -> Result<bool> {
    let result = sqlx::query!(
        r#"DELETE FROM saved_playlists WHERE guild_id = $1 AND owner_id = $2 AND name = $3"#,
        guild_id,
        owner_id,
        name
    )
    .execute(db)
    .await
    .map_err(database_error)?;

    Ok(result.rows_affected() > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn max_tracks_is_1000() {
        assert_eq!(MAX_TRACKS_PER_PLAYLIST, 1000);
    }
}
