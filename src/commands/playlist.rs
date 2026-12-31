//! The `!playlist` command (alias `!pl`): save, play, list, show and delete
//! named per-user playlists of the music queue.
//!
//! A saved playlist is a snapshot of the guild's queue at the moment
//! `!playlist save <name>` runs: the track playing now (or being prepared)
//! first, then the pending tracks in queue order. The snapshot is read from
//! the guild's voice actor (`VoiceSessionManager::queue_snapshot`) so it is
//! exactly what the listener hears, and stored under `(guild_id, owner_id,
//! name)` — a user can only list, play or delete their own playlists.
//!
//! Saving over an existing name **overwrites** its tracks (keeps the playlist
//! row and its creation time): re-saving a queue as `lo-fi` is the natural way
//! to refresh it, and the alternative (an error) forces a delete first for no
//! benefit.
//!
//! Caps: a save keeps at most [`MAX_TRACKS_PER_PLAYLIST`] tracks (the reply
//! says how many were left out), and a user may own at most
//! [`MAX_PLAYLISTS_PER_USER`] playlists per guild.
//!
//! Names are trimmed, limited to [`MAX_PLAYLIST_NAME_CHARS`] characters, and
//! must not contain control characters or backticks (the reply quotes names in
//! `code` spans). Names are matched exactly (case-sensitively).

use fluxer_neptunium::{
    cache::CachedMessage,
    model::id::{Id, marker::GuildMarker},
    prelude::*,
};

use crate::{
    commands::{
        listing::{MESSAGE_CHAR_LIMIT, truncate_chars},
        parse::{MAX_PLAYLIST_NAME_CHARS, PlaylistArgs, playlist_usage},
    },
    context::{BotContext, display_name},
    db::playlist as playlist_db,
    db::playlist::{MAX_PLAYLISTS_PER_USER, MAX_TRACKS_PER_PLAYLIST, SavedTrack},
    error::Result,
    ids::DbId,
    voice::{TrackPlayback, queue::QueuedTrack, voice_states::VoiceLocation},
};

/// Validates a playlist name for `!playlist save`.
///
/// Returns the canonical (trimmed) name, or a user-facing reason it cannot be
/// used. The rules are: non-empty, at most [`MAX_PLAYLIST_NAME_CHARS`]
/// characters, no control characters (newlines would break the reply), and no
/// backticks (names are quoted in `code` spans in replies).
///
/// # Errors
///
/// Returns a message describing why `name` is not a valid playlist name; the
/// caller replies with it.
pub fn validate_new_name(name: &str) -> std::result::Result<&str, String> {
    let name = name.trim();
    if name.is_empty() {
        return Err("A playlist needs a name.".to_string());
    }
    if name.chars().count() > MAX_PLAYLIST_NAME_CHARS {
        return Err(format!(
            "That name is too long: playlist names can be at most {MAX_PLAYLIST_NAME_CHARS} characters."
        ));
    }
    if name.chars().any(char::is_control) {
        return Err("That playlist name contains characters that are not allowed.".to_string());
    }
    if name.contains('`') {
        return Err("That playlist name contains characters that are not allowed.".to_string());
    }
    Ok(name)
}

/// Validates a playlist name for lookup/play/show/delete: the same rules as
/// [`validate_new_name`] (a name that cannot be saved cannot exist), with the
/// empty-name case answered by the caller's usage reply.
///
/// Names longer than the cap or with forbidden characters are simply
/// "not found" on lookup: returning the raw name lets the query match nothing
/// instead of telling the caller their query is malformed.
#[must_use]
pub fn lookup_name(name: &str) -> &str {
    name.trim()
}

/// How a queue snapshot is turned into stored tracks.
///
/// Only tracks with a YouTube video id are saved: a queued track is either a
/// ready YouTube entry or a Spotify entry still awaiting its lazy match (see
/// [`crate::voice::queue::TrackSource`]). An unmatched Spotify track has no
/// video id to store (saved rows hold one, and the media cache is keyed by
/// it), so it is skipped rather than stored in a form that could never play.
///
/// The result is capped at [`MAX_TRACKS_PER_PLAYLIST`]; `left_out` is how many
/// valid tracks were dropped by the cap (for the reply).
#[must_use]
pub fn to_saved_tracks(queue: &[QueuedTrack]) -> (Vec<SavedTrack>, usize) {
    let mut saveable: Vec<SavedTrack> = queue
        .iter()
        .filter_map(|track| {
            let video_id = track.video_id()?;
            Some(SavedTrack {
                identifier: video_id.to_string(),
                title: track.title.clone(),
                author: track.author.clone(),
                duration_ms: i64::try_from(track.duration_ms).unwrap_or(i64::MAX),
            })
        })
        .collect();
    let left_out = saveable.len().saturating_sub(MAX_TRACKS_PER_PLAYLIST);
    saveable.truncate(MAX_TRACKS_PER_PLAYLIST);
    (saveable, left_out)
}

/// Turns stored tracks back into queue entries for playback.
///
/// Stored tracks are always YouTube video ids (a save only keeps those), so
/// each becomes a ready [`crate::voice::queue::TrackSource::YouTube`] entry;
/// durations are clamped back into `u64` for the queue.
#[must_use]
pub fn to_queued_tracks(tracks: Vec<SavedTrack>) -> Vec<QueuedTrack> {
    tracks
        .into_iter()
        .map(|track| QueuedTrack {
            source: crate::voice::queue::TrackSource::YouTube {
                video_id: track.identifier,
            },
            title: track.title,
            author: track.author,
            duration_ms: u64::try_from(track.duration_ms.max(0)).unwrap_or(u64::MAX),
            requester: None,
        })
        .collect()
}

/// Renders the `!playlist list` output: the caller's playlists with track
/// counts, oldest first. Returns one message (the list is capped at
/// [`MAX_PLAYLISTS_PER_USER`], so it always fits).
#[must_use]
pub fn render_playlist_list(prefix: &str, playlists: &[playlist_db::PlaylistSummary]) -> String {
    if playlists.is_empty() {
        return format!(
            "You have no saved playlists in this server yet. Save the current queue with \
             `{prefix}playlist save <name>`."
        );
    }
    let header = format!("**Your playlists** ({})", playlists.len());
    let footer = format!("\nPlay one with `{prefix}playlist play <name>`.");
    let mut body = String::new();
    for playlist in playlists {
        let count = playlist.track_count;
        body.push_str(&format!(
            "\n`{}` — {count} track{}",
            playlist.name,
            if count == 1 { "" } else { "s" }
        ));
    }
    // The list is bounded by MAX_PLAYLISTS_PER_USER (20) short lines; still,
    // trim a long name so a single pathological playlist cannot overflow.
    let full = format!("{header}{body}{footer}");
    if full.chars().count() <= MESSAGE_CHAR_LIMIT {
        return full;
    }
    let mut message = header;
    let budget = MESSAGE_CHAR_LIMIT.saturating_sub(footer.chars().count());
    for playlist in playlists {
        let line = format!(
            "\n`{}` — {} track{}\n",
            truncate_chars(&playlist.name, 40),
            playlist.track_count,
            if playlist.track_count == 1 { "" } else { "s" }
        );
        if message.chars().count() + line.chars().count() > budget {
            break;
        }
        message.push_str(&line);
    }
    message.push_str(&footer);
    message
}

/// Renders the `!playlist show <name>` output: the playlist's tracks,
/// numbered, duration and author, capped so the message never exceeds
/// [`MESSAGE_CHAR_LIMIT`].
#[must_use]
pub fn render_playlist_tracks(name: &str, tracks: &[SavedTrack]) -> String {
    if tracks.is_empty() {
        return format!("The playlist `{name}` is empty.");
    }
    let total_ms: u64 = tracks
        .iter()
        .map(|track| u64::try_from(track.duration_ms.max(0)).unwrap_or(0))
        .sum();
    let header = format!(
        "**{name}** — {} track{} (`{}`)\n",
        tracks.len(),
        if tracks.len() == 1 { "" } else { "s" },
        crate::voice::queue::format_duration(total_ms),
    );
    let mut message = header;
    let mut shown = 0usize;
    for (index, track) in tracks.iter().enumerate() {
        let duration = crate::voice::queue::format_duration(
            u64::try_from(track.duration_ms.max(0)).unwrap_or(0),
        );
        let title = truncate_chars(&track.title, 60);
        let author = truncate_chars(&track.author, 30);
        let line = format!("{}. {} — {} (`{duration}`)\n", index + 1, title, author);
        // Leave room for the "…and N more" line.
        if message.chars().count() + line.chars().count() + 32 > MESSAGE_CHAR_LIMIT {
            break;
        }
        message.push_str(&line);
        shown += 1;
    }
    if shown < tracks.len() {
        message.push_str(&format!("…and {} more", tracks.len() - shown));
    } else {
        message = message.trim_end().to_string();
    }
    message
}

/// Handles the `!playlist` command (alias `!pl`).
pub async fn handle(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    args: PlaylistArgs,
) -> Result<()> {
    let reply = match args {
        PlaylistArgs::Save { name } => handle_save(ctx, message, guild_id, &name).await?,
        PlaylistArgs::Play { name } => handle_play(ctx, message, guild_id, &name).await?,
        PlaylistArgs::Show { name } => handle_show(ctx, message, guild_id, &name).await?,
        PlaylistArgs::Delete { name } => handle_delete(ctx, message, guild_id, &name).await?,
        PlaylistArgs::List => handle_list(ctx, message, guild_id).await?,
        PlaylistArgs::Unknown { subcommand } => {
            let prefix = &ctx.config.prefix;
            if subcommand.is_empty() {
                format!("Usage: {}", playlist_usage(prefix))
            } else {
                format!(
                    "Unknown playlist subcommand: `{subcommand}`. Usage: {}",
                    playlist_usage(prefix)
                )
            }
        }
    };
    crate::error::fluxer(message.reply(fluxer, reply).await)?;
    Ok(())
}

fn author_id(message: &CachedMessage) -> i64 {
    DbId::new(message.author.load().id).as_i64()
}

/// Validates a name for a read/delete command and builds the usage reply when
/// it is empty. Returns `None` when a reply has been produced.
fn require_lookup_name(prefix: &str, subcommand: &str, name: &str) -> Option<String> {
    let name = lookup_name(name);
    if name.is_empty() {
        Some(format!(
            "Which playlist? Usage: `{prefix}playlist {subcommand} <name>`."
        ))
    } else {
        None
    }
}

async fn handle_save(
    ctx: &BotContext,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    raw_name: &str,
) -> Result<String> {
    let prefix = &ctx.config.prefix;
    let name = match validate_new_name(raw_name) {
        Ok(name) => name,
        Err(reason) => {
            return Ok(format!("{reason} Usage: `{prefix}playlist save <name>`."));
        }
    };

    let Some(queue) = ctx.services.voice.queue_snapshot(guild_id).await else {
        return Ok(format!(
            "Nothing is playing or queued, so there is nothing to save. Start something with \
             `{prefix}play <query>` first."
        ));
    };
    let (tracks, left_out) = to_saved_tracks(&queue);
    if tracks.is_empty() {
        return Ok(format!(
            "Nothing is playing or queued, so there is nothing to save. Start something with \
             `{prefix}play <query>` first."
        ));
    }
    let count = tracks.len();

    let outcome = playlist_db::save_playlist(
        &ctx.services.db,
        DbId::new(guild_id).as_i64(),
        author_id(message),
        name,
        &tracks,
    )
    .await?;

    let reply = match outcome {
        playlist_db::SaveOutcome::Created => {
            format!("Saved {count} track{} as `{name}`.", plural_s(count))
        }
        playlist_db::SaveOutcome::Overwritten => format!(
            "Replaced `{name}` with the current queue ({count} track{}).",
            plural_s(count)
        ),
        playlist_db::SaveOutcome::LimitReached => format!(
            "You already have {MAX_PLAYLISTS_PER_USER} playlists in this server, the maximum. \
             Delete one with `{prefix}playlist delete <name>` first."
        ),
    };
    if left_out > 0 && !matches!(outcome, playlist_db::SaveOutcome::LimitReached) {
        Ok(format!(
            "{reply} (Only the first {MAX_TRACKS_PER_PLAYLIST} tracks were saved; {left_out} more \
             were left out.)"
        ))
    } else {
        Ok(reply)
    }
}

async fn handle_play(
    ctx: &BotContext,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    raw_name: &str,
) -> Result<String> {
    let prefix = &ctx.config.prefix;
    if let Some(usage) = require_lookup_name(prefix, "play", raw_name) {
        return Ok(usage);
    }
    let name = lookup_name(raw_name);
    let guild = DbId::new(guild_id).as_i64();
    let owner = author_id(message);

    let tracks = playlist_db::list_tracks(&ctx.services.db, guild, owner, name).await?;
    if tracks.is_empty() {
        // Distinguish "no such playlist" from "an empty playlist" (a playlist
        // can only be empty if its tracks were removed underneath it).
        let exists = playlist_db::playlist_exists(&ctx.services.db, guild, owner, name).await?;
        return Ok(if exists {
            format!("The playlist `{name}` is empty.")
        } else {
            format!("You have no playlist called `{name}`. See `{prefix}playlist list`.")
        });
    }

    let author = message.author.load();
    let user_id = author.id;
    let location = ctx.services.voice_states.channel_of(user_id);
    let Some(channel_id) = play_channel_for(location, guild_id) else {
        return Ok(format!(
            "I do not see you in a voice channel here. Join one, then run \
             `{prefix}playlist play {name}` — I will join (or move to) your channel and play there."
        ));
    };

    let queued = to_queued_tracks(tracks);
    let reply = ctx
        .services
        .voice
        .play_tracks(
            guild_id,
            TrackPlayback {
                playlist_name: name.to_string(),
                tracks: queued,
                author_channel: Some(channel_id),
                requester: Some(display_name(&author)),
                notify_channel: Some(message.channel_id),
            },
            prefix,
        )
        .await;
    Ok(reply)
}

async fn handle_show(
    ctx: &BotContext,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    raw_name: &str,
) -> Result<String> {
    let prefix = &ctx.config.prefix;
    if let Some(usage) = require_lookup_name(prefix, "show", raw_name) {
        return Ok(usage);
    }
    let name = lookup_name(raw_name);
    let guild = DbId::new(guild_id).as_i64();
    let owner = author_id(message);

    let exists = playlist_db::playlist_exists(&ctx.services.db, guild, owner, name).await?;
    if !exists {
        return Ok(format!(
            "You have no playlist called `{name}`. See `{prefix}playlist list`."
        ));
    }
    let tracks = playlist_db::list_tracks(&ctx.services.db, guild, owner, name).await?;
    Ok(render_playlist_tracks(name, &tracks))
}

async fn handle_delete(
    ctx: &BotContext,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    raw_name: &str,
) -> Result<String> {
    let prefix = &ctx.config.prefix;
    if let Some(usage) = require_lookup_name(prefix, "delete", raw_name) {
        return Ok(usage);
    }
    let name = lookup_name(raw_name);
    let deleted = playlist_db::delete_playlist(
        &ctx.services.db,
        DbId::new(guild_id).as_i64(),
        author_id(message),
        name,
    )
    .await?;
    Ok(if deleted {
        format!("Deleted the playlist `{name}`.")
    } else {
        format!("You have no playlist called `{name}`. See `{prefix}playlist list`.")
    })
}

async fn handle_list(
    ctx: &BotContext,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
) -> Result<String> {
    let playlists = playlist_db::list_playlists(
        &ctx.services.db,
        DbId::new(guild_id).as_i64(),
        author_id(message),
    )
    .await?;
    Ok(render_playlist_list(&ctx.config.prefix, &playlists))
}

/// The caller's voice channel for `!playlist play`, mirroring the `!play`
/// presence gate: the caller must be in a voice channel in this guild. The
/// session then auto-joins, moves, or plays as-is. `None` means "not in voice
/// here" and the caller produces the refusal message.
fn play_channel_for(
    location: Option<VoiceLocation>,
    guild_id: Id<GuildMarker>,
) -> Option<Id<fluxer_neptunium::model::id::marker::ChannelMarker>> {
    location
        .filter(|location| location.guild_id == guild_id)
        .map(|location| location.channel_id)
}

fn plural_s(count: usize) -> &'static str {
    if count == 1 { "" } else { "s" }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn saved(identifier: &str, duration_ms: i64) -> SavedTrack {
        SavedTrack {
            identifier: identifier.to_string(),
            title: format!("Title {identifier}"),
            author: "Artist".to_string(),
            duration_ms,
        }
    }

    fn queued(identifier: &str, source: &str) -> QueuedTrack {
        let source = match source {
            "youtube" => crate::voice::queue::TrackSource::YouTube {
                video_id: identifier.to_string(),
            },
            _ => crate::voice::queue::TrackSource::Spotify {
                track_id: identifier.to_string(),
                isrc: None,
            },
        };
        QueuedTrack {
            source,
            title: format!("Title {identifier}"),
            author: "Artist".to_string(),
            duration_ms: 60_000,
            requester: Some("Thomas".to_string()),
        }
    }

    #[test]
    fn name_validation_rejects_empty_too_long_control_and_backtick() {
        assert_eq!(validate_new_name("  lo-fi  "), Ok("lo-fi"));
        assert_eq!(validate_new_name("morning mix"), Ok("morning mix"));
        assert!(validate_new_name("").is_err());
        assert!(validate_new_name("   ").is_err());
        assert!(validate_new_name(&"x".repeat(MAX_PLAYLIST_NAME_CHARS)).is_ok());
        assert!(validate_new_name(&"x".repeat(MAX_PLAYLIST_NAME_CHARS + 1)).is_err());
        assert!(validate_new_name("a\nb").is_err());
        assert!(validate_new_name("a\tb").is_err());
        assert!(validate_new_name("a`b").is_err());
    }

    #[test]
    fn name_validation_errors_are_user_facing() {
        let err = validate_new_name("").unwrap_err();
        assert!(err.contains("needs a name"));
        let err = validate_new_name(&"x".repeat(MAX_PLAYLIST_NAME_CHARS + 1)).unwrap_err();
        assert!(err.contains(&MAX_PLAYLIST_NAME_CHARS.to_string()));
        let err = validate_new_name("a`b").unwrap_err();
        assert!(err.contains("not allowed"));
    }

    #[test]
    fn lookup_name_trims() {
        assert_eq!(lookup_name("  lo-fi  "), "lo-fi");
        assert_eq!(lookup_name(""), "");
    }

    #[test]
    fn save_conversion_keeps_only_tracks_with_a_video_id_in_order() {
        let queue = vec![
            queued("a", "youtube"),
            queued("sp1", "spotify"),
            queued("c", "youtube"),
        ];
        let (tracks, left_out) = to_saved_tracks(&queue);
        assert_eq!(left_out, 0);
        let ids: Vec<&str> = tracks.iter().map(|t| t.identifier.as_str()).collect();
        // The unmatched Spotify entry has no video id to store: it is skipped.
        assert_eq!(ids, ["a", "c"]);
        assert_eq!(tracks[0].duration_ms, 60_000);
        assert_eq!(tracks[0].title, "Title a");
    }

    #[test]
    fn save_conversion_caps_at_max_tracks_and_reports_left_out() {
        let queue: Vec<QueuedTrack> = (0..MAX_TRACKS_PER_PLAYLIST + 5)
            .map(|i| queued(&format!("v{i}"), "youtube"))
            .collect();
        let (tracks, left_out) = to_saved_tracks(&queue);
        assert_eq!(tracks.len(), MAX_TRACKS_PER_PLAYLIST);
        assert_eq!(left_out, 5);
    }

    #[test]
    fn save_conversion_of_empty_queue_is_empty() {
        let (tracks, left_out) = to_saved_tracks(&[]);
        assert!(tracks.is_empty());
        assert_eq!(left_out, 0);
    }

    #[test]
    fn queued_conversion_produces_a_ready_youtube_track_and_clears_requester() {
        let queued_tracks = to_queued_tracks(vec![saved("v1", 123_000)]);
        assert_eq!(queued_tracks.len(), 1);
        assert_eq!(
            queued_tracks[0].source,
            crate::voice::queue::TrackSource::YouTube {
                video_id: "v1".to_string()
            }
        );
        assert_eq!(queued_tracks[0].duration_ms, 123_000);
        assert!(queued_tracks[0].requester.is_none());
    }

    #[test]
    fn queued_conversion_clamps_a_negative_duration_to_zero() {
        let queued_tracks = to_queued_tracks(vec![saved("v1", -5)]);
        assert_eq!(queued_tracks[0].duration_ms, 0);
    }

    #[test]
    fn list_rendering_shows_counts_and_points_at_play() {
        let playlists = vec![
            playlist_db::PlaylistSummary {
                name: "lo-fi".to_string(),
                track_count: 3,
            },
            playlist_db::PlaylistSummary {
                name: "one".to_string(),
                track_count: 1,
            },
        ];
        let out = render_playlist_list("!", &playlists);
        assert!(out.contains("`lo-fi` — 3 tracks"));
        assert!(
            out.contains("`one` — 1 track\n")
                || out.ends_with("`one` — 1 track\nPlay one with `!playlist play <name>`.")
        );
        assert!(!out.contains("1 tracks"));
        assert!(out.contains("`!playlist play <name>`"));
    }

    #[test]
    fn list_rendering_is_prefix_aware_and_handles_empty() {
        let out = render_playlist_list("?", &[]);
        assert!(out.contains("no saved playlists"));
        assert!(out.contains("`?playlist save <name>`"));
        assert!(!out.contains('!'));
    }

    #[test]
    fn list_rendering_stays_within_the_message_limit() {
        let playlists: Vec<_> = (0..MAX_PLAYLISTS_PER_USER)
            .map(|i| playlist_db::PlaylistSummary {
                name: "x".repeat(MAX_PLAYLIST_NAME_CHARS) + &i.to_string(),
                track_count: i as i64,
            })
            .collect();
        let out = render_playlist_list("!", &playlists);
        assert!(out.chars().count() <= MESSAGE_CHAR_LIMIT);
    }

    #[test]
    fn track_rendering_lists_numbered_tracks_with_totals() {
        let tracks = vec![saved("a", 61_000), saved("b", 120_000)];
        let out = render_playlist_tracks("lo-fi", &tracks);
        assert!(out.contains("**lo-fi** — 2 tracks (`3:01`)"));
        assert!(out.contains("1. Title a — Artist (`1:01`)"));
        assert!(out.contains("2. Title b — Artist (`2:00`)"));
    }

    #[test]
    fn track_rendering_handles_a_single_track_and_empty_playlist() {
        let out = render_playlist_tracks("solo", &[saved("a", 60_000)]);
        assert!(out.contains("1 track (`1:00`)"));
        assert!(!out.contains("1 tracks"));
        let out = render_playlist_tracks("empty", &[]);
        assert!(out.contains("`empty` is empty"));
    }

    #[test]
    fn track_rendering_caps_long_playlists_within_the_message_limit() {
        let tracks: Vec<SavedTrack> = (0..MAX_TRACKS_PER_PLAYLIST)
            .map(|i| SavedTrack {
                identifier: format!("v{i}"),
                title: "t".repeat(200),
                author: "a".repeat(100),
                duration_ms: 1_000,
            })
            .collect();
        let out = render_playlist_tracks("big", &tracks);
        assert!(
            out.chars().count() <= MESSAGE_CHAR_LIMIT,
            "output is {} chars",
            out.chars().count()
        );
        assert!(out.contains("…and "));
        assert!(out.contains("more"));
    }
}
