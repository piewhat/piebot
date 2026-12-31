//! The now-playing message: an embed summarising the current track, plus the
//! reaction control surface that replaces buttons (Fluxer has no components).
//!
//! This module is pure logic plus a few small async operations: it has no
//! access to the guild actor's state, and every type it returns is plain data.
//! The guild actor (in `session.rs`) owns the message lifecycle (which message
//! is current, when to post/edit/delete it) and asks this module what to send.
//!
//! The controls are reactions on the now-playing message because reactions are
//! the only interactive affordance Fluxer exposes to bots:
//!
//! | reaction | action                    |
//! |----------|---------------------------|
//! | ⏮       | previous                  |
//! | ⏯       | pause/resume toggle       |
//! | ⏭       | skip                      |
//! | 🔁       | restart                   |
//! | 🔀       | shuffle the queue         |
//! | ⏹       | stop                      |
//!
//! 💥 is a hidden easter egg rather than a control: reacting with it cranks
//! the guild's volume far past the `!volume` cap so the audio distorts
//! ([`ControlAction::Blast`]), and removing the last 💥 from the message
//! restores the pre-burst volume. It is deliberately **not** in
//! [`CONTROL_EMOJIS`], so the bot never adds it to the message; it is only
//! recognised when a user adds it themselves.
//!
//! A reaction tap is handled by [`reaction_action`] (the canonical controls,
//! via [`reaction_control`], plus the easter eggs, via
//! [`easter_egg_control`]), which maps the emoji to a [`ControlAction`]; the
//! handler in `commands/mod.rs` forwards that to the guild's actor (a reaction
//! handler runs on its own task and must not touch guild state directly).

use fluxer_neptunium::{
    http::endpoints::channel::{
        AddReaction, CreateMessage, CreateMessageBody, EditMessage, EditMessageBody, Reaction,
    },
    model::{
        channel::message::embed::{EmbedAuthorInput, EmbedFieldInput, RichEmbed},
        guild::Emoji,
        id::{
            Id,
            marker::{ChannelMarker, MessageMarker},
        },
    },
};

use crate::error::Result;
use crate::voice::queue::{QueuedTrack, display_author, format_duration};

/// The reaction for pause/resume toggle.
pub const PAUSE_EMOJI: &str = "⏯";
/// The reaction for skip.
pub const SKIP_EMOJI: &str = "⏭";
/// The reaction for previous.
pub const PREV_EMOJI: &str = "⏮";
/// The reaction for restart.
pub const RESTART_EMOJI: &str = "🔁";
/// The reaction for shuffling the queue.
pub const SHUFFLE_EMOJI: &str = "🔀";
/// The reaction for stop.
pub const STOP_EMOJI: &str = "⏹";
/// The easter-egg reaction that cranks the volume to the maximum. Deliberately
/// not in [`CONTROL_EMOJIS`]: the bot never adds it, it only reacts to a user
/// who adds it.
pub const BLAST_EMOJI: &str = "💥";

/// The reaction controls in the order they are added to the message.
///
/// Play/pause sits between back and forward so the bar reads left to right the
/// way the glyphs are drawn: previous, pause/resume, skip, restart, shuffle,
/// stop. Stop stays last as the destructive end of the bar.
pub const CONTROL_EMOJIS: [&str; 6] = [
    PREV_EMOJI,
    PAUSE_EMOJI,
    SKIP_EMOJI,
    RESTART_EMOJI,
    SHUFFLE_EMOJI,
    STOP_EMOJI,
];

/// A control action a reaction on the now-playing message stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlAction {
    /// Toggle pause/resume (pauses a playing track, resumes a paused one).
    PauseResume,
    /// Skip to the next track.
    Skip,
    /// Replay the previous track.
    Prev,
    /// Restart the current track from 0:00.
    Restart,
    /// Shuffle the pending queue (the tracks behind the current one).
    Shuffle,
    /// Stop playback and clear the queue.
    Stop,
    /// Easter egg (💥): crank the guild's volume past the `!volume` cap so the
    /// audio distorts; it is restored when the last 💥 is removed.
    Blast,
}

impl ControlAction {
    /// The emoji that stands for this action (for tests and logs).
    #[cfg(test)]
    #[must_use]
    pub const fn emoji(self) -> &'static str {
        match self {
            Self::PauseResume => PAUSE_EMOJI,
            Self::Skip => SKIP_EMOJI,
            Self::Prev => PREV_EMOJI,
            Self::Restart => RESTART_EMOJI,
            Self::Shuffle => SHUFFLE_EMOJI,
            Self::Stop => STOP_EMOJI,
            Self::Blast => BLAST_EMOJI,
        }
    }
}

/// Maps a reaction emoji to its control action, if it is one of the now-playing
/// controls. A custom emoji is never a control; only the unicode emoji in
/// [`CONTROL_EMOJIS`] matches. Variant selectors (U+FE0F) are tolerated so an
/// emoji keyboard that adds one still matches the plain emoji this module adds.
///
/// The easter eggs are not controls: they are mapped by [`easter_egg_control`]
/// and [`reaction_action`], never by this function.
#[must_use]
pub fn reaction_control(emoji: &Emoji) -> Option<ControlAction> {
    let Emoji::Default(name) = emoji else {
        return None;
    };
    let normalized = name.trim_end_matches('\u{fe0f}');
    match normalized {
        PAUSE_EMOJI => Some(ControlAction::PauseResume),
        SKIP_EMOJI => Some(ControlAction::Skip),
        PREV_EMOJI => Some(ControlAction::Prev),
        RESTART_EMOJI => Some(ControlAction::Restart),
        SHUFFLE_EMOJI => Some(ControlAction::Shuffle),
        STOP_EMOJI => Some(ControlAction::Stop),
        _ => None,
    }
}

/// Maps a hidden easter-egg reaction to its action. These emojis are not in
/// [`CONTROL_EMOJIS`] (the bot never adds them); they are only recognised when
/// a user adds them to the now-playing message.
#[must_use]
pub fn easter_egg_control(emoji: &Emoji) -> Option<ControlAction> {
    let Emoji::Default(name) = emoji else {
        return None;
    };
    match name.trim_end_matches('\u{fe0f}') {
        BLAST_EMOJI => Some(ControlAction::Blast),
        _ => None,
    }
}

/// Maps any reaction emoji the now-playing message reacts to — the canonical
/// controls and the hidden easter eggs — to its action. This is what the
/// reaction handler and the actor's message check use; [`reaction_control`]
/// alone only covers the controls the bot itself adds.
#[must_use]
pub fn reaction_action(emoji: &Emoji) -> Option<ControlAction> {
    reaction_control(emoji).or_else(|| easter_egg_control(emoji))
}

/// What the now-playing embed should say, assembled from the guild state by
/// the actor. Plain data so the embed builder is a pure, testable function.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NowPlayingView {
    /// The track whose state is being shown. It carries the requester name.
    pub track: QueuedTrack,
    /// Whether playback is paused.
    pub paused: bool,
    /// Whether the track is still being fetched (a prepare/download is in
    /// flight): the embed says the audio is downloading instead of claiming
    /// it is playing.
    pub loading: bool,
    /// The remembered pause position, in milliseconds, while paused. `None`
    /// while playing: the live position changes continuously and must not make
    /// the view (and therefore the message edit) change on every tick.
    pub paused_position_ms: Option<u64>,
    /// This guild's playback volume, in percent.
    pub volume_percent: u8,
    /// Whether the 💥 blast easter egg is active. The embed then shows the
    /// funny [`BLAST_VOLUME_DISPLAY`] instead of `volume_percent`: the burst is
    /// deliberately above the `!volume` cap, and the card should say so.
    pub blasting: bool,
    /// How many tracks are queued behind the current one.
    pub queue_depth: usize,
}

/// A short phrase for the playback state, used in the description.
///
/// A loading track is still being downloaded, so the line says so (the
/// duration is known up front from the queue metadata, even though the audio
/// is not on disk yet).
fn state_line(view: &NowPlayingView) -> String {
    let duration = view.track.duration_ms;
    if let Some(position_ms) = view.paused_position_ms {
        if duration > 0 {
            format!(
                "Paused at `{}` of `{}`",
                format_duration(position_ms),
                format_duration(duration)
            )
        } else {
            format!("Paused at `{}`", format_duration(position_ms))
        }
    } else if view.loading {
        if duration > 0 {
            format!("Downloading… — duration `{}`", format_duration(duration))
        } else {
            "Downloading…".to_string()
        }
    } else if duration > 0 {
        format!("Duration `{}`", format_duration(duration))
    } else {
        // Live streams are dropped at decode, so a queued track has a duration
        // of 0 only when the source could not report one.
        "Duration unknown".to_string()
    }
}

/// The volume display shown in place of the normal percent while the 💥 blast
/// easter egg is active. A fixed string: no user input is ever interpolated.
pub const BLAST_VOLUME_DISPLAY: &str = "💥 1000% — MAXIMUM OVERDRIVE";

/// The queue-depth phrase used in the embed's queue field. Only called for a
/// non-empty queue: the field is omitted when nothing is queued.
fn queue_line(depth: usize) -> String {
    format!("{depth} track{} queued", if depth == 1 { "" } else { "s" })
}

/// Builds the `RichEmbed` shown by the now-playing message. The reaction
/// controls need no explanation in the embed: they are self-explanatory, so
/// the card only carries the track, the playback state and (when there is one)
/// the queue.
#[must_use]
pub fn build_embed(view: &NowPlayingView) -> RichEmbed {
    let track = &view.track;
    let mut description = String::new();
    // Omit `by …` when the source reported no artist (empty or a placeholder
    // like `unknown`): showing `by unknown` is noise.
    match display_author(&track.author) {
        Some(author) => description.push_str(&format!("**{}** by {author}\n", track.title)),
        None => description.push_str(&format!("**{}**\n", track.title)),
    }
    let volume_display = if view.blasting {
        BLAST_VOLUME_DISPLAY.to_string()
    } else {
        format!("{}% volume", view.volume_percent)
    };
    let mut facts = vec![format!("{} at {volume_display}", state_line(view))];
    if let Some(requester) = view.track.requester.as_deref() {
        facts.push(format!("Requested by {requester}"));
    }
    description.push_str(&facts.join(" · "));

    // The queue section only exists when there is something queued.
    let mut fields = Vec::new();
    if view.queue_depth > 0 {
        fields.push(
            EmbedFieldInput::builder()
                .name("Queue")
                .value(queue_line(view.queue_depth))
                .build(),
        );
    }

    RichEmbed::builder()
        .title(if view.paused {
            "⏸ Paused".to_string()
        } else if view.loading {
            "⏳ Downloading".to_string()
        } else {
            "▶ Now playing".to_string()
        })
        .description(description)
        .color(if view.paused {
            0x9E_A9_B4u32
        } else if view.loading {
            0x58_65_F2u32
        } else {
            0x1D_B9_54u32
        })
        .author(EmbedAuthorInput::builder().name("PieBot music").build())
        .fields(fields)
        .build()
}

/// The create-message body for a now-playing post: the embed alone, with no
/// message content. The card is self-contained (the reaction controls carry no
/// explanation text), so nothing is sent alongside the embed.
#[must_use]
fn now_playing_post_body(embed: RichEmbed) -> CreateMessageBody {
    CreateMessageBody::builder()
        .embeds(vec![embed])
        .allowed_mentions(crate::mentions::suppressed())
        .build()
}

/// Posts a new now-playing message in `channel_id` with the embed, returning
/// the new message's id. The caller adds the control reactions (via
/// [`add_control_reaction`]) after the id is stored, so a slow reaction add
/// can never orphan an already-posted message.
///
/// `ctx.get_http_client()` is used directly so the call shapes mirror the other
/// endpoints this crate uses in `starboard.rs`.
pub async fn post_now_playing(
    fluxer: &fluxer_neptunium::events::context::Context,
    channel_id: Id<ChannelMarker>,
    embed: RichEmbed,
) -> Result<Id<MessageMarker>> {
    let body = now_playing_post_body(embed);
    let request = CreateMessage::builder()
        .channel_id(channel_id)
        .message(body)
        .build();
    let sent = fluxer
        .get_http_client()
        .execute(request)
        .await
        .map_err(|err| {
            crate::error::AppError::internal(format!(
                "Failed to post the now-playing message: {err}"
            ))
        })?;
    Ok(sent.id)
}

/// Adds one control reaction to a message. Best effort: logs and ignores a
/// failure so one missing reaction never fails the now-playing post.
pub async fn add_control_reaction(
    fluxer: &fluxer_neptunium::events::context::Context,
    channel_id: Id<ChannelMarker>,
    message_id: Id<MessageMarker>,
    emoji: &str,
) {
    let request = AddReaction::builder()
        .channel_id(channel_id)
        .message_id(message_id)
        .reaction(Reaction::Unicode(emoji.to_string()))
        .build();
    if let Err(err) = fluxer.get_http_client().execute(request).await {
        tracing::debug!(%err, %message_id, emoji, "Failed to add a now-playing control reaction");
    }
}

/// Edits the now-playing message in place with a fresh embed.
pub async fn edit_now_playing(
    fluxer: &fluxer_neptunium::events::context::Context,
    channel_id: Id<ChannelMarker>,
    message_id: Id<MessageMarker>,
    embed: RichEmbed,
) -> Result<()> {
    let body = EditMessageBody::builder()
        .embeds(vec![embed])
        .allowed_mentions(crate::mentions::suppressed())
        .build();
    let request = EditMessage {
        channel_id,
        message_id,
        body,
    };
    fluxer
        .get_http_client()
        .execute(request)
        .await
        .map_err(|err| {
            crate::error::AppError::internal(format!(
                "Failed to edit the now-playing message: {err}"
            ))
        })?;
    Ok(())
}

/// Removes one user's own reaction after it was handled, so the control can be
/// tapped again. Best effort: a failure (for example the bot lacks the
/// permission to remove another user's reaction) just leaves the reaction in
/// place and is logged at debug level.
pub async fn clear_user_reaction(
    fluxer: &fluxer_neptunium::events::context::Context,
    channel_id: Id<ChannelMarker>,
    message_id: Id<MessageMarker>,
    emoji: &Emoji,
    user_id: fluxer_neptunium::model::id::Id<fluxer_neptunium::model::id::marker::UserMarker>,
) {
    // The gateway gives us the emoji as `Emoji`; `Reaction::from(Emoji)` carries
    // it back into the endpoint shape.
    let reaction = Reaction::from(emoji.clone());
    let request = fluxer_neptunium::http::endpoints::channel::DeleteReaction::builder()
        .channel_id(channel_id)
        .message_id(message_id)
        .reaction(reaction)
        .target(user_id)
        .build();
    if let Err(err) = fluxer.get_http_client().execute(request).await {
        tracing::debug!(%err, %message_id, "Failed to remove a now-playing control reaction");
    }
}

/// Builds the embed shown while the bot is connected but nothing is playing
/// (after `!stop` or when the queue drained): the message stays and is edited
/// to say the bot is idle rather than leaving a stale "playing" card behind.
#[must_use]
pub fn build_idle_embed(prefix: &str) -> RichEmbed {
    RichEmbed::builder()
        .title("⏹ Stopped".to_string())
        .description(format!(
            "Nothing is playing. Use `{prefix}play <query>` to start music, or `{prefix}leave` to disconnect."
        ))
        .color(0x9E_A9_B4u32)
        .author(EmbedAuthorInput::builder().name("PieBot music").build())
        .build()
}

/// Deletes the now-playing message (the session ended or was replaced), best
/// effort: the message may already have been deleted by hand.
pub async fn delete_now_playing(
    fluxer: &fluxer_neptunium::events::context::Context,
    message: NowPlayingMessage,
) {
    let request = fluxer_neptunium::http::endpoints::channel::DeleteMessage {
        channel_id: message.channel_id,
        message_id: message.message_id,
    };
    if let Err(err) = fluxer.get_http_client().execute(request).await {
        tracing::debug!(
            %err,
            message_id = %message.message_id,
            "Failed to delete the now-playing message"
        );
    }
}

/// The channel a guild's now-playing message lives in, stored in the guild
/// state alongside the message id. A plain pair so the state stays simple.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NowPlayingMessage {
    /// The channel the message was posted in.
    pub channel_id: Id<ChannelMarker>,
    /// The message id.
    pub message_id: Id<MessageMarker>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluxer_neptunium::model::id::{Id, marker::EmojiMarker};

    fn track(title: &str, author: &str, duration_ms: u64) -> QueuedTrack {
        QueuedTrack {
            source: crate::voice::queue::TrackSource::YouTube {
                video_id: title.to_string(),
            },
            title: title.to_string(),
            author: author.to_string(),
            duration_ms,
            requester: None,
        }
    }

    #[test]
    fn reaction_control_maps_every_control_emoji() {
        for action in [
            ControlAction::PauseResume,
            ControlAction::Skip,
            ControlAction::Prev,
            ControlAction::Restart,
            ControlAction::Shuffle,
            ControlAction::Stop,
        ] {
            let emoji = Emoji::Default(action.emoji().to_string());
            assert_eq!(
                reaction_control(&emoji),
                Some(action),
                "{} should map to {action:?}",
                action.emoji()
            );
        }
    }

    #[test]
    fn reaction_control_rejects_other_emojis_and_custom_emojis() {
        assert_eq!(reaction_control(&Emoji::Default("🎉".to_string())), None);
        assert_eq!(
            reaction_control(&Emoji::Custom {
                name: "skip".to_string(),
                id: Id::<EmojiMarker>::new(1),
                animated: false,
            }),
            None
        );
    }

    #[test]
    fn reaction_control_tolerates_variant_selectors() {
        assert_eq!(
            reaction_control(&Emoji::Default("\u{23ed}\u{fe0f}".to_string())),
            Some(ControlAction::Skip)
        );
        assert_eq!(
            reaction_control(&Emoji::Default("\u{23f8}\u{fe0f}\u{200d}".to_string())),
            None
        );
    }

    #[test]
    fn control_order_is_the_canonical_sequence() {
        // The reactions are added sequentially in this exact order so the
        // controls always land the same way (prev, pause/resume, skip,
        // restart, shuffle, stop): play/pause sits between backwards and
        // forwards so the bar reads back-then-forward, and stop stays last.
        assert_eq!(
            CONTROL_EMOJIS,
            [
                PREV_EMOJI,
                PAUSE_EMOJI,
                SKIP_EMOJI,
                RESTART_EMOJI,
                SHUFFLE_EMOJI,
                STOP_EMOJI
            ]
        );
        let mapped: Vec<ControlAction> = CONTROL_EMOJIS
            .iter()
            .map(|e| {
                reaction_control(&Emoji::Default(e.to_string()))
                    .unwrap_or_else(|| panic!("{e} must be a control"))
            })
            .collect();
        assert_eq!(
            mapped,
            [
                ControlAction::Prev,
                ControlAction::PauseResume,
                ControlAction::Skip,
                ControlAction::Restart,
                ControlAction::Shuffle,
                ControlAction::Stop,
            ]
        );
    }

    #[test]
    fn blast_is_an_easter_egg_and_not_a_control_emoji() {
        let blast = Emoji::Default(BLAST_EMOJI.to_string());
        // The bot never adds 💥 to the now-playing message: it is not one of
        // the canonical controls, and the control mapping does not include it.
        assert!(!CONTROL_EMOJIS.contains(&BLAST_EMOJI));
        assert_eq!(reaction_control(&blast), None);
        // But a user who adds it gets the easter-egg action, through the
        // combined mapping the reaction handler uses.
        assert_eq!(easter_egg_control(&blast), Some(ControlAction::Blast));
        assert_eq!(reaction_action(&blast), Some(ControlAction::Blast));
        assert_eq!(ControlAction::Blast.emoji(), BLAST_EMOJI);
        // A variant selector on the blast emoji is tolerated too.
        assert_eq!(
            reaction_action(&Emoji::Default("\u{1f4a5}\u{fe0f}".to_string())),
            Some(ControlAction::Blast)
        );
        // Every canonical control still maps through the combined helper, and
        // no easter egg leaks into the canonical control list.
        for emoji in CONTROL_EMOJIS {
            let emoji = Emoji::Default(emoji.to_string());
            assert_eq!(reaction_action(&emoji), reaction_control(&emoji));
            assert_eq!(easter_egg_control(&emoji), None);
        }
    }

    #[test]
    fn post_body_carries_the_embed_and_no_content() {
        let body = now_playing_post_body(build_idle_embed("!"));
        assert_eq!(body.embeds.len(), 1);
        assert_eq!(body.content, None, "the message must be embed-only");
    }

    #[test]
    fn embed_names_track_author_requester_without_control_instructions() {
        let view = NowPlayingView {
            track: QueuedTrack {
                requester: Some("Thomas".to_string()),
                ..track("Never Gonna Give You Up", "Rick Astley", 213_000)
            },
            paused: false,
            loading: false,
            paused_position_ms: None,
            volume_percent: 100,
            blasting: false,
            queue_depth: 3,
        };
        let embed = build_embed(&view);
        assert_eq!(embed.title.as_deref(), Some("▶ Now playing"));
        let description = embed.description.as_deref().unwrap_or_default();
        assert!(description.contains("Never Gonna Give You Up"));
        assert!(description.contains("by Rick Astley"));
        assert!(description.contains("Requested by Thomas"));
        assert!(description.contains("Duration `3:33`"));
        assert!(description.contains("100% volume"));
        let fields = embed.fields.as_deref().unwrap_or_default();
        let queue = fields
            .iter()
            .find(|f| f.name == "Queue")
            .expect("queue field");
        assert_eq!(queue.value, "3 tracks queued");
        // No instructions field: the reactions are self-explanatory.
        assert!(fields.iter().all(|f| f.name != "Controls"));
        assert!(
            fields.iter().all(|f| !f.value.contains(PAUSE_EMOJI)),
            "the embed must not explain the control emojis"
        );
    }

    #[test]
    fn unknown_artist_is_not_rendered_as_a_byline() {
        // A placeholder/empty artist (as some sources report) omits the
        // `by …` part entirely instead of showing `by unknown`.
        for author in ["", "unknown", "Unknown artist", "Unknown artist(s)"] {
            let view = NowPlayingView {
                track: track("Never Gonna Give You Up", author, 213_000),
                paused: false,
                loading: false,
                paused_position_ms: None,
                volume_percent: 100,
                blasting: false,
                queue_depth: 0,
            };
            let embed = build_embed(&view);
            let description = embed.description.as_deref().unwrap_or_default();
            assert!(
                description.contains("**Never Gonna Give You Up**"),
                "author {author:?}: {description}"
            );
            assert!(
                !description.contains("by "),
                "author {author:?}: {description}"
            );
        }
        // A real artist is still shown.
        let view = NowPlayingView {
            track: track("Song", "Rick Astley", 60_000),
            paused: false,
            loading: false,
            paused_position_ms: None,
            volume_percent: 100,
            blasting: false,
            queue_depth: 0,
        };
        let embed = build_embed(&view);
        let description = embed.description.as_deref().unwrap_or_default();
        assert!(
            description.contains("**Song** by Rick Astley"),
            "{description}"
        );
    }

    #[test]
    fn queue_field_is_omitted_when_nothing_is_queued() {
        let view = NowPlayingView {
            track: track("Song", "Artist", 60_000),
            paused: false,
            loading: false,
            paused_position_ms: None,
            volume_percent: 100,
            blasting: false,
            queue_depth: 0,
        };
        let embed = build_embed(&view);
        let fields = embed.fields.as_deref().unwrap_or_default();
        assert!(
            fields.iter().all(|f| f.name != "Queue"),
            "an empty queue must not render a queue section"
        );
    }

    #[test]
    fn preparing_embed_reports_the_download_in_progress() {
        let view = NowPlayingView {
            track: track("Song", "Artist", 60_000),
            paused: false,
            loading: true,
            paused_position_ms: None,
            volume_percent: 100,
            blasting: false,
            queue_depth: 0,
        };
        let embed = build_embed(&view);
        assert_eq!(embed.title.as_deref(), Some("⏳ Downloading"));
        assert_eq!(embed.color.map(|c| c.into_inner()), Some(0x58_65_F2u32));
        let description = embed.description.as_deref().unwrap_or_default();
        assert!(description.contains("Downloading…"), "{description}");
        assert!(description.contains("duration `1:00`"), "{description}");

        // An unknown duration (a queued track with 0) still says it is downloading.
        let unknown = NowPlayingView {
            track: track("Stream", "Host", 0),
            loading: true,
            ..view
        };
        let embed = build_embed(&unknown);
        let description = embed.description.as_deref().unwrap_or_default();
        assert!(description.contains("Downloading…"), "{description}");
        assert!(!description.contains("Duration"), "{description}");
    }

    #[test]
    fn paused_embed_says_paused_and_uses_the_pause_colour() {
        let view = NowPlayingView {
            track: track("Song", "Artist", 60_000),
            paused: true,
            loading: false,
            paused_position_ms: Some(12_000),
            volume_percent: 80,
            blasting: false,
            queue_depth: 0,
        };
        let embed = build_embed(&view);
        assert_eq!(embed.title.as_deref(), Some("⏸ Paused"));
        assert_eq!(embed.color.map(|c| c.into_inner()), Some(0x9E_A9_B4u32));
        let description = embed.description.as_deref().unwrap_or_default();
        assert!(description.contains("Paused at `0:12` of `1:00`"));
        assert!(description.contains("80% volume"));
        let fields = embed.fields.as_deref().unwrap_or_default();
        assert!(fields.iter().all(|f| f.name != "Queue"));
    }

    #[test]
    fn unknown_duration_track_says_duration_unknown() {
        // Live streams never reach the queue, so a 0 duration means the source
        // could not report one: the embed says so instead of claiming LIVE.
        let view = NowPlayingView {
            track: track("Stream", "Host", 0),
            paused: false,
            loading: false,
            paused_position_ms: None,
            volume_percent: 100,
            blasting: false,
            queue_depth: 1,
        };
        let embed = build_embed(&view);
        let description = embed.description.as_deref().unwrap_or_default();
        assert!(description.contains("Duration unknown"), "{description}");
        assert!(!description.contains("LIVE"), "{description}");
        // Singular queue wording.
        let fields = embed.fields.as_deref().unwrap_or_default();
        let queue = fields.iter().find(|f| f.name == "Queue").unwrap();
        assert_eq!(queue.value, "1 track queued");
    }

    #[test]
    fn blast_embed_shows_the_funny_volume_display_instead_of_the_percent() {
        let view = NowPlayingView {
            track: track("Song", "Artist", 60_000),
            paused: false,
            loading: false,
            paused_position_ms: None,
            volume_percent: 80,
            blasting: true,
            queue_depth: 0,
        };
        let embed = build_embed(&view);
        let description = embed.description.as_deref().unwrap_or_default();
        assert!(
            description.contains(BLAST_VOLUME_DISPLAY),
            "the blast card must show the funny volume display: {description}"
        );
        // The normal percent is not what the card claims while blasting (the
        // guild's `!volume` setting stays untouched underneath).
        assert!(!description.contains("80% volume"), "{description}");
        // Ending the blast returns to the ordinary percent display.
        let after = NowPlayingView {
            blasting: false,
            ..view
        };
        let after_embed = build_embed(&after);
        let description = after_embed.description.as_deref().unwrap_or_default();
        assert!(description.contains("80% volume"), "{description}");
        assert!(!description.contains(BLAST_VOLUME_DISPLAY), "{description}");
        // The funny string is a fixed constant, never interpolated from input.
        assert!(BLAST_VOLUME_DISPLAY.contains("MAXIMUM OVERDRIVE"));
    }
}
