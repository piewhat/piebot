//! The messages and request types that cross the boundary between the command
//! handlers and a guild's actor task.

use std::sync::Arc;

use fluxer_neptunium::model::{
    gateway::payload::incoming::VoiceServerUpdate,
    guild::Emoji,
    id::{
        Id,
        marker::{ChannelMarker, MessageMarker, UserMarker},
    },
};
use tokio::sync::oneshot;

use super::queries::PreparedOutcome;
use super::state::{LookupTracks, PumpReport, QuoteReport};
use crate::voice::{now_playing::NowPlayingMessage, queue::QueuedTrack};

/// A join request from a command handler: join `channel_id` (already
/// resolved) in the guild whose actor receives it, on behalf of `user_id`,
/// and answer through `reply` once the outcome is known.
#[derive(Debug)]
pub struct JoinRequest {
    /// The voice channel to join.
    pub channel_id: Id<ChannelMarker>,
    /// The user who asked (kept for future permission checks).
    #[expect(dead_code, reason = "kept for upcoming permission checks")]
    pub user_id: Id<UserMarker>,
    /// The configured command prefix, interpolated into user-facing hints.
    pub prefix: String,
    /// Where to send the one-line command reply.
    pub reply: oneshot::Sender<String>,
}

/// A leave request from a command handler, for the guild whose actor
/// receives it.
#[derive(Debug)]
pub struct LeaveRequest {
    /// Where to send the one-line command reply.
    pub reply: oneshot::Sender<String>,
}

/// The what/who for one `!play`: the raw query and the human who asked,
/// resolved in the command handler before the actor is entered.
#[derive(Debug)]
pub(super) struct MusicRequest {
    /// The raw query or URL the user typed.
    pub(super) query: String,
    /// The voice channel the requesting user is in, if any: used to
    /// auto-join when the bot is not connected, and to move the bot to the
    /// caller's channel when it is connected elsewhere.
    pub(super) author_channel: Option<Id<ChannelMarker>>,
    /// The display name of the requesting user, shown on the now-playing
    /// message.
    pub(super) requester: Option<String>,
    /// The channel the `!play` command message arrived in: the now-playing
    /// message is posted (and later edited) there. `None` when the command
    /// arrived from a DM or a context without a channel, in which case no
    /// now-playing message is posted.
    pub(super) notify_channel: Option<Id<ChannelMarker>>,
    /// The configured command prefix, interpolated into user-facing hints.
    pub(super) prefix: String,
    /// Where to send the reply.
    pub(super) reply: oneshot::Sender<String>,
}

/// The what/who for one `!playlist play`: the already-resolved tracks of a
/// saved playlist, queued like a `!play` result without a track lookup.
#[derive(Debug)]
pub(super) struct PlayTracksRequest {
    /// The saved playlist's name (for the reply).
    pub(super) playlist_name: String,
    /// The playlist's tracks, in saved order.
    pub(super) tracks: Vec<QueuedTrack>,
    /// The voice channel the requesting user is in, if any: used to
    /// auto-join when the bot is not connected, and to move the bot to the
    /// caller's channel when it is connected elsewhere.
    pub(super) author_channel: Option<Id<ChannelMarker>>,
    /// The display name of the requesting user, shown on the now-playing
    /// message.
    pub(super) requester: Option<String>,
    /// The channel the command message arrived in: the now-playing message is
    /// posted (and later edited) there.
    pub(super) notify_channel: Option<Id<ChannelMarker>>,
    /// The configured command prefix, interpolated into user-facing hints.
    pub(super) prefix: String,
    /// Where to send the reply.
    pub(super) reply: oneshot::Sender<String>,
}

/// The what/who for one `!quote` playback: the quote's name and the clip file
/// the command handler resolved from the row's `url` (the actor has no
/// database handle and must not block on an HTTP fetch), plus the caller's
/// voice channel (auto-join) and where to reply.
///
/// Because it is carried by [`PendingPlay`], it shares `!play`'s
/// join/move/supersede plumbing: a `!quote` while the bot is not connected
/// joins the caller's channel first and plays the clip when the grant arrives.
/// It carries no `notify_channel`: a clip is not a queued track, so it never
/// moves or posts the now-playing card.
#[derive(Debug)]
pub(super) struct QuoteRequest {
    /// The quote's name (its `(guild_id, name)` key).
    pub(super) name: String,
    /// The clip file to decode, already resolved (and fetched, for a
    /// URL-sourced quote) by the command handler.
    pub(super) clip: std::path::PathBuf,
    /// The voice channel the requesting user is in, if any: used to auto-join
    /// and to move the bot to the caller's channel.
    pub(super) author_channel: Option<Id<ChannelMarker>>,
    /// The configured command prefix, interpolated into user-facing hints.
    pub(super) prefix: String,
    /// Where to send the reply.
    pub(super) reply: oneshot::Sender<String>,
}

/// The arguments of [`VoiceSessionManager::play_tracks`]: a saved playlist's
/// tracks plus who asked for them and where to report. The manager owns the
/// reply channel.
///
/// [`VoiceSessionManager::play_tracks`]: super::manager::VoiceSessionManager::play_tracks
#[derive(Debug)]
pub struct TrackPlayback {
    /// The saved playlist's name (for the reply).
    pub playlist_name: String,
    /// The playlist's tracks, in saved order.
    pub tracks: Vec<QueuedTrack>,
    /// The voice channel the requesting user is in, if any.
    pub author_channel: Option<Id<ChannelMarker>>,
    /// The display name of the requesting user, shown on the now-playing
    /// message.
    pub requester: Option<String>,
    /// The channel the command message arrived in.
    pub notify_channel: Option<Id<ChannelMarker>>,
}

/// Something to play once the caller's voice channel is available: either a
/// `!play` query to resolve through the catalog, a saved playlist's tracks, or
/// a quote clip.
///
/// All three share the join/move plumbing (`handle_play`): they are held while
/// a join or channel move completes and run as soon as the grant arrives.
pub(super) enum PendingPlay {
    /// `!play <query>` waiting for its voice session.
    Query(MusicRequest),
    /// `!playlist play <name>` waiting for its voice session.
    Tracks(PlayTracksRequest),
    /// `!quote [name]` waiting for its voice session.
    Quote(QuoteRequest),
}

impl PendingPlay {
    /// The configured prefix, for supersede/delay replies.
    pub(super) fn prefix(&self) -> &str {
        match self {
            Self::Query(req) => &req.prefix,
            Self::Tracks(req) => &req.prefix,
            Self::Quote(req) => &req.prefix,
        }
    }

    /// The channel the command arrived in, where the now-playing message
    /// belongs. A `!quote` never moves the card (a clip is not a queued track
    /// and the card keeps showing the pre-clip view), so it reports `None`.
    pub(super) fn notify_channel(&self) -> Option<Id<ChannelMarker>> {
        match self {
            Self::Query(req) => req.notify_channel,
            Self::Tracks(req) => req.notify_channel,
            Self::Quote(_) => None,
        }
    }

    /// The voice channel the caller is in, when known.
    pub(super) fn author_channel(&self) -> Option<Id<ChannelMarker>> {
        match self {
            Self::Query(req) => req.author_channel,
            Self::Tracks(req) => req.author_channel,
            Self::Quote(req) => req.author_channel,
        }
    }

    /// Answers the waiting command handler.
    pub(super) fn send_reply(self, message: String) {
        let reply = match self {
            Self::Query(req) => req.reply,
            Self::Tracks(req) => req.reply,
            Self::Quote(req) => req.reply,
        };
        let _ = reply.send(message);
    }

    /// The command to run again after this request was cancelled or superseded:
    /// a `!play`-style request points at `!play <query>`, a quote at `!quote`,
    /// so the retry hint always names the command the user actually ran.
    #[must_use]
    pub(super) fn retry_command(&self) -> String {
        let prefix = self.prefix();
        match self {
            Self::Query(_) | Self::Tracks(_) => format!("`{prefix}play <query>`"),
            Self::Quote(req) => match req.name.as_str() {
                "" => format!("`{prefix}quote`"),
                name => format!("`{prefix}quote {name}`"),
            },
        }
    }
}

/// A `!volume` request as forwarded to a guild actor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VolumeRequest {
    /// Show the current volume.
    Show,
    /// Set the volume to `percent` (already clamped to the supported range);
    /// `clamped` says the requested value was above the maximum, for the reply.
    Set { percent: u8, clamped: bool },
}

/// What the actor did with a reaction on a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReactionOutcome {
    /// The reaction was on the current now-playing message and a control
    /// action was performed; the reaction handler should clear the user's
    /// reaction so the control can be tapped again.
    Handled,
    /// The reaction was on the current now-playing message and an easter-egg
    /// action was performed whose reaction must stay in place (💥: the burst
    /// lasts while the reaction is on the message, so the handler must not
    /// clear it).
    HandledKept,
    /// The reaction was not a now-playing control (another message, another
    /// emoji, or no now-playing message): leave the reaction alone.
    Ignored,
}

/// A command from a text handler or a voice event to one guild's actor.
/// Every command is implicitly scoped to the guild whose actor receives it,
/// so no command can affect another guild's session.
//
// No `Debug` derive: `Prepared` carries a `MediaFile`, which is not `Debug`
// (it owns a temp file).
pub(super) enum GuildCommand {
    /// A `!join` request.
    Join(Box<JoinRequest>),
    /// A `!leave` request.
    Leave(LeaveRequest),
    /// A `VOICE_SERVER_UPDATE` grant arrived for this guild.
    VoiceServerUpdate(Arc<VoiceServerUpdate>),
    /// The bot's own voice state changed (a moderator moved it between
    /// channels, or removed it from voice) with no command involved. The
    /// manager forwards this only for guilds that have a voice actor.
    BotVoiceState {
        /// The channel the gateway says the bot is in now; `None` when it was
        /// removed from voice.
        channel_id: Option<Id<ChannelMarker>>,
        /// The connection the event is about.
        connection_id: String,
    },
    /// `!play <query>`: resolve and queue, start if idle.
    Play(MusicRequest),
    /// `!playlist play <name>`: queue the saved tracks, start if idle.
    PlayTracks(PlayTracksRequest),
    /// `!quote [name]`: play a quote clip over the (stashed) track.
    PlayQuote(QuoteRequest),
    /// Which voice channel this guild's live session is in, if any. Used by
    /// the voice-presence gate to compare a caller's (or reactor's) channel
    /// against the bot's without keeping a second source of truth.
    CurrentChannel {
        /// Answers with the live session's channel, or `None` when the guild
        /// has no live session (never connected, or left).
        reply: oneshot::Sender<Option<Id<ChannelMarker>>>,
    },
    /// The guild's current now-playing message, if one is posted. Used by the
    /// playback commands to reply to the player message (a message reference)
    /// so a user can click through to the player from anywhere in the channel.
    CurrentNowPlaying {
        /// Answers with the posted now-playing message, or `None` when there
        /// is none (never posted, not connected, or deleted).
        reply: oneshot::Sender<Option<NowPlayingMessage>>,
    },
    /// `!skip`: finish the current track, advance the queue.
    Skip {
        /// The configured command prefix, interpolated into user-facing hints.
        prefix: String,
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// `!stop`: clear the queue and stop playback.
    Stop {
        /// The configured command prefix, interpolated into user-facing hints.
        prefix: String,
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// `!queue`: list the current track and the queue.
    Queue {
        /// The configured command prefix, interpolated into user-facing hints.
        prefix: String,
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// `!pause`: pause the current track, remembering the position.
    Pause {
        /// The configured command prefix, interpolated into user-facing hints.
        prefix: String,
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// `!resume`: continue a paused track from its remembered position.
    Resume {
        /// The configured command prefix, interpolated into user-facing hints.
        prefix: String,
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// `!restart`: replay the current track from the beginning.
    Restart {
        /// The configured command prefix, interpolated into user-facing hints.
        prefix: String,
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// `!prev`: replay the most recently finished track.
    Prev {
        /// The configured command prefix, interpolated into user-facing hints.
        prefix: String,
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// `!player`: repost the now-playing message (and its controls) in
    /// `channel_id`, deleting the previous card. Playback is untouched.
    Player {
        /// The channel the command was run in: where the fresh card is posted.
        channel_id: Id<ChannelMarker>,
        /// The configured command prefix, interpolated into user-facing hints.
        prefix: String,
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// `!volume [n]`: show or change the guild's playback volume.
    Volume {
        /// The requested change (or a show).
        request: VolumeRequest,
        /// The configured command prefix, interpolated into user-facing hints.
        prefix: String,
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// A music pump task ended and reports why. `generation` discards reports
    /// from pumps that were already replaced (skip/stop/restart/new track).
    PumpReport {
        /// The generation of the pump that ended.
        generation: u64,
        /// How the pump ended.
        report: PumpReport,
    },
    /// A quote-clip pump task ended and reports why. Separate from
    /// [`GuildCommand::PumpReport`] because a clip is not a queued track: its
    /// end resumes the stashed track instead of advancing the queue.
    QuoteReport {
        /// The generation of the clip pump that ended.
        generation: u64,
        /// How the clip pump ended.
        report: QuoteReport,
    },
    /// A prepare task finished matching and opening a track's media.
    /// `generation` discards a result whose prepare was cancelled (`!skip`,
    /// `!stop`, `!leave`) or replaced before it arrived.
    Prepared {
        /// The generation the prepare was spawned for.
        generation: u64,
        /// What the prepare produced.
        outcome: PreparedOutcome,
    },
    /// A prefetch task finished matching and opening the queued next track's
    /// media while the current one played. `track_identity` says which queued
    /// track it was for: a result for a track that is no longer next (a skip,
    /// a shuffle, a new front) is discarded.
    Prefetched {
        /// The identity of the queued track the prefetch was started for.
        track_identity: String,
        /// What the prefetch produced.
        outcome: PreparedOutcome,
    },
    /// A lookup task finished resolving a `!play` query through the catalog.
    /// `generation` discards a result whose lookup was cancelled (`!skip`,
    /// `!stop`, `!leave`) or superseded by a newer `!play` before it arrived.
    LookupDone {
        /// The generation the lookup was spawned for.
        generation: u64,
        /// The tracks to queue and the notes for the reply, or the
        /// user-facing message to answer with.
        result: std::result::Result<LookupTracks, String>,
    },
    /// The `VOICE_SERVER_UPDATE` grant for the pending join `join_id` never
    /// arrived: expire it so the guild is not wedged.
    JoinTimeout {
        /// The pending join this deadline was armed for.
        join_id: u64,
    },
    /// The LiveKit room of session `session_id` disconnected without the
    /// actor asking for it: tear the session down.
    RoomDisconnected {
        /// The session the room belonged to.
        session_id: u64,
        /// A rendering of the SDK's disconnect reason, for the note/log.
        reason: String,
    },
    /// A reaction was added to a now-playing message somewhere. The manager
    /// forwards it here only when the guild has a voice actor; the actor
    /// checks that the message is the current now-playing message, maps the
    /// emoji to a control action, and performs it. `user_id` is needed to
    /// clear the user's reaction afterwards; the handler on the reaction side
    /// clears it once the actor has acted (or ignores it meanwhile).
    ///
    /// `reactor_channel` is the reactor's current voice channel in this guild
    /// (looked up by the reaction handler from the voice-state registry): the
    /// reactor must be in the bot's live voice channel for the control to act
    /// ([`same_voice_channel`]). A reactor elsewhere (or not in voice) is
    /// ignored silently.
    ///
    /// [`same_voice_channel`]: super::state::same_voice_channel
    ReactionControl {
        /// The message the reaction was added to.
        message_id: Id<MessageMarker>,
        /// The channel the message is in.
        channel_id: Id<ChannelMarker>,
        /// The user who reacted (guaranteed not the bot).
        user_id: Id<UserMarker>,
        /// The reactor's current voice channel in this guild, if any.
        reactor_channel: Option<Id<ChannelMarker>>,
        /// The reaction emoji as the gateway reported it.
        emoji: Emoji,
        /// Whether the actor accepted the reaction as its control surface, or
        /// why it declined (for the debug log).
        reply: oneshot::Sender<ReactionOutcome>,
    },
    /// A 💥 easter-egg reaction was **removed** from a message. When it was the
    /// last 💥 on the current now-playing message, the burst ends and the
    /// guild's volume goes back to its `!volume` setting. `remaining` is how
    /// many 💥 reactions are still on the message (counted by the reaction
    /// handler from a fresh fetch).
    BlastRemoved {
        /// The message the reaction was removed from.
        message_id: Id<MessageMarker>,
        /// The channel the message is in.
        channel_id: Id<ChannelMarker>,
        /// The user who removed the reaction (guaranteed not the bot).
        user_id: Id<UserMarker>,
        /// The reactor's current voice channel in this guild, if any.
        reactor_channel: Option<Id<ChannelMarker>>,
        /// How many 💥 reactions are still on the message.
        remaining: u32,
    },
}
