//! The `!playlist` command (alias `!pl`): save, play, list and delete named
//! per-user playlists.
//!
//! A saved playlist is a **link** to a playlist on YouTube or Spotify:
//! `!playlist save <playlist-url> <name>` stores only the URL, under
//! `(guild_id, owner_id, name)` — a user can only list, play or delete their
//! own playlists.
//!
//! Playing a playlist (`!playlist play <name>`) sends the stored URL through
//! the same lookup-and-queue path as `!play <url>` (presence gate →
//! "Loading playlist…" reply → track lookup → queue, with Spotify entries
//! matched lazily by the prepare task), so edits made on YouTube or Spotify
//! are picked up on the next play. Saving stores only the URL: nothing is
//! downloaded up front. The local media cache fills on first play — the first
//! time a track is played it downloads and is cached, and later plays are
//! cache hits.
//!
//! Saving over an existing name **overwrites** it (keeps the playlist row and
//! its creation time): re-saving a URL under the same name is the natural way
//! to refresh it.
//!
//! Only a YouTube or Spotify **playlist** link is accepted
//! ([`crate::voice::youtube::is_playlist_url`]): a typo or a single-track link
//! is refused before the database is touched, so it can never overwrite an
//! existing playlist.
//!
//! Caps: a user may own at most [`MAX_PLAYLISTS_PER_USER`] playlists per
//! guild. Playlists saved before links (queue snapshots) still list, play and
//! delete.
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
        voice::{LOADING_PLAYLIST, send_playback_reply, send_playback_reply_message},
    },
    context::{BotContext, display_name},
    db::playlist as playlist_db,
    db::playlist::{MAX_PLAYLISTS_PER_USER, SavedTrack},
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

/// Validates a playlist name for lookup/play/delete: the same rules as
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

/// Turns the stored tracks of a legacy snapshot playlist back into queue
/// entries for playback.
///
/// Stored snapshot rows are always YouTube video ids (the old save only kept
/// those), so each becomes a ready [`crate::voice::queue::TrackSource::YouTube`]
/// entry; durations are clamped back into `u64` for the queue.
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

/// Renders the `!playlist list` output: the caller's playlists, oldest first,
/// with the linked URL for a link and the track count for a legacy snapshot.
/// Returns one message (the list is capped at [`MAX_PLAYLISTS_PER_USER`], so
/// it always fits).
#[must_use]
pub fn render_playlist_list(prefix: &str, playlists: &[playlist_db::PlaylistSummary]) -> String {
    if playlists.is_empty() {
        return format!(
            "You have no saved playlists in this server yet. Save a playlist link with \
             `{prefix}playlist save <playlist-url> <name>`."
        );
    }
    let header = format!("**Your playlists** ({})", playlists.len());
    let footer = format!("\nPlay one with `{prefix}playlist play <name>`.");
    let mut body = String::new();
    for playlist in playlists {
        body.push_str(&format!("\n{}", playlist_line(playlist, None)));
    }
    // The list is bounded by MAX_PLAYLISTS_PER_USER (20) short lines; still,
    // trim a long name/URL so a single pathological playlist cannot overflow.
    let full = format!("{header}{body}{footer}");
    if full.chars().count() <= MESSAGE_CHAR_LIMIT {
        return full;
    }
    let mut message = header;
    let budget = MESSAGE_CHAR_LIMIT.saturating_sub(footer.chars().count());
    for playlist in playlists {
        let line = format!("\n{}", playlist_line(playlist, Some(60)));
        if message.chars().count() + line.chars().count() > budget {
            break;
        }
        message.push_str(&line);
    }
    message.push_str(&footer);
    message
}

/// One `!playlist list` line: the name plus the linked URL, or the track count
/// for a legacy snapshot. `url_limit` trims the URL in the over-long fallback.
fn playlist_line(playlist: &playlist_db::PlaylistSummary, url_limit: Option<usize>) -> String {
    let name = truncate_chars(&playlist.name, MAX_PLAYLIST_NAME_CHARS + 10);
    if let Some(url) = &playlist.source_url {
        let shown = match url_limit {
            Some(limit) if url.chars().count() > limit => {
                format!("{}…", truncate_chars(url, limit))
            }
            _ => url.clone(),
        };
        return format!("`{name}` — <{shown}>");
    }
    let count = playlist.track_count;
    format!(
        "`{name}` — {count} track{}",
        if count == 1 { "" } else { "s" }
    )
}

/// Handles the `!playlist` command (alias `!pl`).
pub async fn handle(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    args: PlaylistArgs,
) -> Result<()> {
    match args {
        PlaylistArgs::Save { url, name } => {
            let reply = handle_save(ctx, message, guild_id, &url, &name).await?;
            send_playback_reply(ctx, fluxer, message, guild_id, reply).await?;
        }
        PlaylistArgs::InvalidSave { args } => {
            let prefix = &ctx.config.prefix;
            let reply = if args.trim().is_empty() {
                format!(
                    "Usage: `{prefix}playlist save <playlist-url> <name>` — the playlist URL \
                     first, then a name for it."
                )
            } else {
                format!(
                    "I need a YouTube or Spotify playlist URL and a name: \
                     `{prefix}playlist save <playlist-url> <name>`. Usage: {}",
                    playlist_usage(prefix)
                )
            };
            send_playback_reply(ctx, fluxer, message, guild_id, reply).await?;
        }
        PlaylistArgs::Play { name } => {
            return handle_play(ctx, fluxer, message, guild_id, &name).await;
        }
        PlaylistArgs::Delete { name } => {
            let reply = handle_delete(ctx, message, guild_id, &name).await?;
            send_playback_reply(ctx, fluxer, message, guild_id, reply).await?;
        }
        PlaylistArgs::List => {
            let reply = handle_list(ctx, message, guild_id).await?;
            send_playback_reply(ctx, fluxer, message, guild_id, reply).await?;
        }
        PlaylistArgs::Unknown { subcommand } => {
            let prefix = &ctx.config.prefix;
            let reply = if subcommand.is_empty() {
                format!("Usage: {}", playlist_usage(prefix))
            } else {
                format!(
                    "Unknown playlist subcommand: `{subcommand}`. Usage: {}",
                    playlist_usage(prefix)
                )
            };
            send_playback_reply(ctx, fluxer, message, guild_id, reply).await?;
        }
    }
    Ok(())
}

fn author_id(message: &CachedMessage) -> i64 {
    DbId::new(message.author.load().id).as_i64()
}

/// Validates a name for a read/delete command and builds the usage reply when
/// it is empty. Returns `None` when no reply has been produced.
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
    raw_url: &str,
    raw_name: &str,
) -> Result<String> {
    let prefix = &ctx.config.prefix;
    let name = match validate_new_name(raw_name) {
        Ok(name) => name,
        Err(reason) => {
            return Ok(format!(
                "{reason} Usage: `{prefix}playlist save <playlist-url> <name>`."
            ));
        }
    };
    // Only a YouTube or Spotify **playlist** link may be saved: anything else
    // (a typo, a single track, an arbitrary URL) would be stored under `name`
    // and, if `name` already exists, would overwrite (wipe) it with a link
    // that may not even play.
    if !crate::voice::youtube::is_playlist_url(raw_url) {
        return Ok(format!(
            "That is not a YouTube or Spotify playlist link. Usage: `{prefix}playlist save \
             <playlist-url> <name>`."
        ));
    }

    let outcome = playlist_db::save_playlist(
        &ctx.services.db,
        DbId::new(guild_id).as_i64(),
        author_id(message),
        name,
        raw_url,
    )
    .await?;

    Ok(match outcome {
        playlist_db::SaveOutcome::Created => {
            format!(
                "Saved playlist `{name}` (linked to <{raw_url}>). Play it with `{prefix}playlist play {name}`."
            )
        }
        playlist_db::SaveOutcome::Overwritten => {
            format!(
                "Replaced playlist `{name}` with <{raw_url}>. Play it with `{prefix}playlist play {name}`."
            )
        }
        playlist_db::SaveOutcome::LimitReached => {
            format!(
                "You already have {MAX_PLAYLISTS_PER_USER} playlists in this server, the maximum. \
                 Delete one with `{prefix}playlist delete <name>` first."
            )
        }
    })
}

async fn handle_play(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    raw_name: &str,
) -> Result<()> {
    let prefix = &ctx.config.prefix;
    if let Some(usage) = require_lookup_name(prefix, "play", raw_name) {
        send_playback_reply(ctx, fluxer, message, guild_id, usage).await?;
        return Ok(());
    }
    let name = lookup_name(raw_name);
    let guild = DbId::new(guild_id).as_i64();
    let owner = author_id(message);

    let Some(header) = playlist_db::get_playlist(&ctx.services.db, guild, owner, name).await?
    else {
        let reply = format!("You have no playlist called `{name}`. See `{prefix}playlist list`.");
        send_playback_reply(ctx, fluxer, message, guild_id, reply).await?;
        return Ok(());
    };

    // A linked playlist runs its URL through the same path as `!play <url>`
    // (presence gate → lookup → queue), so the lazy Spotify match and the
    // "Loading playlist…" reply behave identically.
    if let Some(url) = header.source_url {
        return play_linked(ctx, fluxer, message, guild_id, &url).await;
    }

    // A playlist saved before links is a snapshot of the old queue: queue its
    // stored YouTube tracks directly.
    let tracks = playlist_db::list_tracks(&ctx.services.db, guild, owner, name).await?;
    if tracks.is_empty() {
        let reply = format!("The playlist `{name}` is empty.");
        send_playback_reply(ctx, fluxer, message, guild_id, reply).await?;
        return Ok(());
    }

    let author = message.author.load();
    let user_id = author.id;
    let location = ctx.services.voice_states.channel_of(user_id);
    let Some(channel_id) = play_channel_for(location, guild_id) else {
        let reply = format!(
            "I do not see you in a voice channel here. Join one, then run \
             `{prefix}playlist play {name}` — I will join (or move to) your channel and play there."
        );
        send_playback_reply(ctx, fluxer, message, guild_id, reply).await?;
        return Ok(());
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
    send_playback_reply(ctx, fluxer, message, guild_id, reply).await?;
    Ok(())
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

/// Plays a linked playlist's URL exactly as `!play <url>` would: the caller
/// must be in a voice channel, a "Loading playlist…" placeholder is posted
/// and edited in place, and the URL goes through `VoiceSessionManager::play`
/// (track lookup → queue, with Spotify entries matched lazily by the
/// prepare task).
async fn play_linked(
    ctx: &BotContext,
    fluxer: &Context,
    message: &CachedMessage,
    guild_id: Id<GuildMarker>,
    url: &str,
) -> Result<()> {
    let prefix = &ctx.config.prefix;
    let author = message.author.load();
    let user_id = author.id;
    let location = ctx.services.voice_states.channel_of(user_id);
    let Some(channel_id) = play_channel_for(location, guild_id) else {
        let reply = format!(
            "I do not see you in a voice channel here. Join one, then run \
             `{prefix}playlist play <name>` — I will join (or move to) your channel and play there."
        );
        send_playback_reply(ctx, fluxer, message, guild_id, reply).await?;
        return Ok(());
    };

    // The URL may be a playlist, which
    // can take a while: post the loading placeholder up front (same as
    // `!play <url>`) and edit it with the final answer. Posting it as a
    // playback reply threads it onto the player card; the final text is still
    // edited into that same message.
    let placeholder =
        send_playback_reply_message(ctx, fluxer, message, guild_id, LOADING_PLAYLIST.to_string())
            .await?;
    let reply = ctx
        .services
        .voice
        .play(
            guild_id,
            Some(channel_id),
            url.to_string(),
            Some(display_name(&author)),
            Some(message.channel_id),
            prefix,
        )
        .await;
    placeholder.edit(fluxer, reply).await?;
    Ok(())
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
    fn queued_conversion_produces_ready_youtube_tracks_and_clears_requester() {
        let queued_tracks = to_queued_tracks(vec![saved("v1", 123_000), saved("v2", 1_000)]);
        assert_eq!(queued_tracks.len(), 2);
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
    fn list_rendering_shows_the_linked_url_and_points_at_play() {
        let playlists = vec![
            playlist_db::PlaylistSummary {
                name: "lo-fi".to_string(),
                source_url: Some("https://example.com/playlist?list=abc".to_string()),
                track_count: 0,
            },
            playlist_db::PlaylistSummary {
                name: "one".to_string(),
                source_url: Some("https://example.com/playlist?list=def".to_string()),
                track_count: 0,
            },
        ];
        let out = render_playlist_list("!", &playlists);
        assert!(out.contains("`lo-fi` — <https://example.com/playlist?list=abc>"));
        assert!(out.contains("`one` — <https://example.com/playlist?list=def>"));
        assert!(!out.contains("0 track"));
        assert!(out.contains("`!playlist play <name>`"));
    }

    #[test]
    fn list_rendering_still_shows_a_legacy_snapshot_count() {
        let playlists = vec![playlist_db::PlaylistSummary {
            name: "old".to_string(),
            source_url: None,
            track_count: 3,
        }];
        let out = render_playlist_list("!", &playlists);
        assert!(out.contains("`old` — 3 tracks"));
    }

    #[test]
    fn list_rendering_is_prefix_aware_and_handles_empty() {
        let out = render_playlist_list("?", &[]);
        assert!(out.contains("no saved playlists"));
        assert!(out.contains("`?playlist save <playlist-url> <name>`"));
        assert!(!out.contains('!'));
    }

    #[test]
    fn list_rendering_stays_within_the_message_limit() {
        let playlists: Vec<_> = (0..MAX_PLAYLISTS_PER_USER)
            .map(|i| playlist_db::PlaylistSummary {
                name: "x".repeat(MAX_PLAYLIST_NAME_CHARS) + &i.to_string(),
                source_url: Some(format!("https://example.com/{}", "u".repeat(400))),
                track_count: 0,
            })
            .collect();
        let out = render_playlist_list("!", &playlists);
        assert!(out.chars().count() <= MESSAGE_CHAR_LIMIT);
        assert!(out.contains("…"));
    }

    #[test]
    fn max_tracks_cap_is_1000() {
        assert_eq!(playlist_db::MAX_TRACKS_PER_PLAYLIST, 1000);
    }
}
