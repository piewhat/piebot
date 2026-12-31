//! SQL for the `saved_playlists` / `saved_playlist_tracks` tables.
//!
//! A saved playlist is a per-user, per-guild snapshot of the music queue: it is
//! identified by `(guild_id, owner_id, name)`, so two users (or two guilds) can
//! each own a playlist of the same name without colliding. Every query is
//! scoped by `guild_id` **and** `owner_id`: a user can never read, play or
//! delete another user's playlist, even by guessing its name.
//!
//! Tracks live in `saved_playlist_tracks`, ordered by `position` (0-based) and
//! tied to their playlist by a composite foreign key with `ON DELETE CASCADE`,
//! so deleting a playlist removes its tracks in the same statement.
//!
//! Caps (enforced here and surfaced by the command handler):
//!
//! * at most [`MAX_TRACKS_PER_PLAYLIST`] tracks are stored per playlist (a save
//!   keeps the first ones and reports how many were left out);
//! * a user may own at most [`MAX_PLAYLISTS_PER_USER`] playlists per guild.

use sqlx::PgPool;

use super::database_error;
use crate::error::Result;

/// The most tracks stored in one saved playlist. The queue itself has no
/// playlist-length cap (see `voice::queue::MAX_PENDING`); this is only the
/// storage cap for a saved playlist, reported to the user on save.
pub const MAX_TRACKS_PER_PLAYLIST: usize = 100;

/// The most saved playlists one user may own in a guild.
pub const MAX_PLAYLISTS_PER_USER: usize = 20;

/// A track as stored in a saved playlist.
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

/// A playlist name with its track count, as shown by `!playlist list`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlaylistSummary {
    /// The playlist's name.
    pub name: String,
    /// How many tracks it holds.
    pub track_count: i64,
}

/// The outcome of [`save_playlist`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaveOutcome {
    /// A new playlist was created.
    Created,
    /// An existing playlist of the same name had its tracks replaced (its
    /// original creation time, and so its place in `!playlist list`, is kept).
    Overwritten,
    /// The user already owns [`MAX_PLAYLISTS_PER_USER`] playlists in this guild
    /// and no playlist of this name exists to overwrite; nothing was written.
    LimitReached,
}

/// Lists `owner_id`'s playlists in `guild_id` with their track counts, oldest
/// first (ties broken on name so the order is total).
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
        r#"SELECT p.name, count(t.position) AS track_count FROM saved_playlists p LEFT JOIN saved_playlist_tracks t ON t.guild_id = p.guild_id AND t.owner_id = p.owner_id AND t.playlist_name = p.name WHERE p.guild_id = $1 AND p.owner_id = $2 GROUP BY p.name, p.created_at ORDER BY p.created_at ASC, p.name ASC"#,
        guild_id,
        owner_id
    )
    .fetch_all(db)
    .await
    .map_err(database_error)
}

/// Whether `owner_id` has a playlist named `name` in `guild_id`.
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn playlist_exists(
    db: &PgPool,
    guild_id: i64,
    owner_id: i64,
    name: &str,
) -> Result<bool> {
    let created_at = sqlx::query_scalar!(
        r#"SELECT created_at FROM saved_playlists WHERE guild_id = $1 AND owner_id = $2 AND name = $3"#,
        guild_id,
        owner_id,
        name
    )
    .fetch_optional(db)
    .await
    .map_err(database_error)?;

    Ok(created_at.is_some())
}

/// Returns the tracks of `owner_id`'s playlist `name` in `guild_id`, in saved
/// order. An unknown playlist yields an empty list (callers check existence
/// first when they need to tell "missing" from "empty").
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
    let rows = sqlx::query_as!(
        SavedTrack,
        r#"SELECT identifier, title, author, duration_ms FROM saved_playlist_tracks WHERE guild_id = $1 AND owner_id = $2 AND playlist_name = $3 ORDER BY position ASC"#,
        guild_id,
        owner_id,
        name
    )
    .fetch_all(db)
    .await
    .map_err(database_error)?;

    Ok(rows)
}

/// Saves `tracks` (capped at [`MAX_TRACKS_PER_PLAYLIST`]) as `owner_id`'s
/// playlist `name` in `guild_id`.
///
/// A playlist of the same name is **overwritten**: its tracks are replaced in
/// place (keeping the playlist row, and so its creation time and listing
/// position). When the name is new, the user's playlist count is checked
/// against [`MAX_PLAYLISTS_PER_USER`] first.
///
/// The playlist row and its tracks are written in one transaction, so a
/// failure never leaves a half-replaced playlist behind.
///
/// # Errors
///
/// Returns [`crate::error::AppError::Database`] on any database failure.
pub async fn save_playlist(
    db: &PgPool,
    guild_id: i64,
    owner_id: i64,
    name: &str,
    tracks: &[SavedTrack],
) -> Result<SaveOutcome> {
    let tracks = &tracks[..tracks.len().min(MAX_TRACKS_PER_PLAYLIST)];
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
            r#"INSERT INTO saved_playlists (guild_id, owner_id, name) VALUES ($1, $2, $3)"#,
            guild_id,
            owner_id,
            name
        )
        .execute(&mut *tx)
        .await
        .map_err(database_error)?;
    }

    for (position, track) in tracks.iter().enumerate() {
        let position = i32::try_from(position).unwrap_or(i32::MAX);
        sqlx::query!(
            r#"INSERT INTO saved_playlist_tracks (guild_id, owner_id, playlist_name, position, identifier, title, author, duration_ms) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)"#,
            guild_id,
            owner_id,
            name,
            position,
            track.identifier,
            track.title,
            track.author,
            track.duration_ms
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
