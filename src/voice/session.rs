//! Per-guild voice session state machine with music playback.
//!
//! Every guild the bot is asked to voice in gets its own actor task
//! ([`GuildActor`]), so the bot can play in several guilds at once and a slow
//! request in one guild (a Lavalink lookup, a LiveKit connect, a gateway
//! op 4) never blocks another guild. [`VoiceSessionManager`] routes each
//! command and each voice event to its guild's actor by guild id; the actor
//! is spawned lazily on the first `!join`/`!play` for that guild.
//!
//! The supervisor connects to a Fluxer voice channel, receives a LiveKit
//! grant, publishes a microphone-source audio track, and owns the music queue.
//! Lavalink v4 resolves searches and playlists through `lavalink-rs`; the
//! direct audio stream URL is resolved with yt-dlp and fetched with Reqwest,
//! and FFmpeg decodes the compressed media to 48 kHz stereo s16le PCM for
//! LiveKit.
//!
//! Piebot owns queueing and playback lifecycle. It does not create Lavalink
//! players or use Lavalink's Discord voice integration. The LiveKit source
//! remains published while idle, but idle frames are silence rather than an
//! audible test tone.
//!
//! # E2EE spike note
//!
//! The design research mentions an optional `e2ee_key` on `VOICE_SERVER_UPDATE`.
//! neptunium's modeled `VoiceServerUpdate` does not include it, and it is
//! unverified whether Fluxer E2EE-wraps bot media. This assumes plain media
//! and does not wire the LiveKit `encryption` option.

use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use fluxer_neptunium::{
    events::context::Context,
    model::{
        channel::message::embed::RichEmbed,
        gateway::payload::{
            incoming::VoiceServerUpdate,
            outgoing::{OutgoingGatewayMessage, VoiceStateUpdateOutgoing},
        },
        guild::Emoji,
        id::{
            Id,
            marker::{ChannelMarker, GuildMarker, MessageMarker, UserMarker},
        },
        misc::MissingOrNull,
    },
};
use livekit::{
    prelude::{
        LocalAudioTrack, LocalTrack, Room, RoomEvent, RoomOptions, TrackPublishOptions, TrackSource,
    },
    webrtc::{
        audio_frame::AudioFrame,
        audio_source::{AudioSourceOptions, RtcAudioSource, native::NativeAudioSource},
    },
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;
use tracing::{debug, info, warn};

use crate::{
    error::{AppError, Result},
    voice::{
        ffmpeg::{
            self, BLAST_VOLUME_PERCENT, DEFAULT_VOLUME_PERCENT, MAX_VOLUME_PERCENT, NUM_CHANNELS,
            PlaybackControl, PlaybackSpec, PumpOutcome, SAMPLE_RATE,
        },
        lavalink::{LavalinkClient, is_url, normalize_identifier, playlist_name},
        livekit_connect::{self, LiveKitConnectConfig},
        now_playing::{self, ControlAction, NowPlayingMessage, NowPlayingView},
        queue::{
            GuildQueue, QueuedTrack, TrackHistory, TrackSource as QueuedSource, decode_load_result,
            display_author, format_duration,
        },
        resolve::{ResolveCache, SpotifyMatch, match_spotify_track, memoized_video_id},
        ytdlp::{ChunkedStream, MediaCache, MediaError, MediaSource, YtdlpResolver},
    },
};

/// How long a command handler waits for its guild actor to answer before
/// replying "timed out" (the actor may be waiting on a grant, a Lavalink
/// lookup, or a LiveKit connect).
const REPLY_TIMEOUT: Duration = Duration::from_secs(15);

/// How long `!play` waits for its guild actor's reply. A Spotify single and a
/// Spotify playlist both need only the one lookup (bounded by
/// [`lookup_timeout`], well under the generic reply timeout): Spotify tracks
/// are matched to YouTube lazily, when each reaches the front of the queue, so
/// queueing a playlist never searches. A pending join (10 s) + the URL lookup
/// (60 s) = 70 s < 90 s, so this budget covers the slower playlist lookup. The
/// lookup runs in its own task (not on the actor), so this only bounds the
/// waiting command handler, never the guild's actor loop.
const PLAY_REPLY_TIMEOUT: Duration = Duration::from_secs(90);

/// How long one network step (a media-stream open, a LiveKit connect, a
/// gateway op 4) may take before it is abandoned. Each guild has its own
/// actor, so this bounds the actor's own latency without affecting any other
/// guild. Media fetches run in a prepare task off the actor, so a slow
/// download no longer stalls the actor at all.
const NETWORK_TIMEOUT: Duration = Duration::from_secs(20);
/// How long a media prepare may take: `open_audio_stream` resolves the stream
/// URL with yt-dlp, and an extractor-failure retry may run a 60 s self-update
/// first. Kept above that so an update+retry is not reported as a timeout.
///
/// A Spotify track's prepare first matches the track to a YouTube video id
/// (each search query bounded by its own timeout); this budget then covers the
/// download from that video id, exactly as for a YouTube track.
const MEDIA_OPEN_TIMEOUT: Duration = Duration::from_secs(120);
/// How long a Lavalink lookup for `!play` may take when the query is plain
/// text (a single search). The lookup runs in its own task (see
/// [`GuildActor::do_play`]), so this bounds that task rather than the guild's
/// actor.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a Lavalink lookup for `!play` may take when the query is a URL.
/// A URL may be a playlist, which Lavalink resolves entry by entry and can
/// take far longer than a search (a thousand-track Spotify playlist easily
/// takes over ten seconds), so URLs get a longer budget. See
/// [`lookup_timeout`].
const URL_LOOKUP_TIMEOUT: Duration = Duration::from_secs(60);

/// The lookup timeout for `query`: an `http(s)` URL may be a playlist, so it
/// gets [`URL_LOOKUP_TIMEOUT`]; a plain-text query is a single search and
/// keeps [`LOOKUP_TIMEOUT`]. Whether a URL is actually a playlist is only
/// known once the load result arrives, so the rule keys on the query alone
/// (see [`is_url`]).
#[must_use]
fn lookup_timeout(query: &str) -> Duration {
    if is_url(query) {
        URL_LOOKUP_TIMEOUT
    } else {
        LOOKUP_TIMEOUT
    }
}

/// How long a pending join waits for its `VOICE_SERVER_UPDATE` grant before it
/// is expired. Without this a lost grant leaves the guild wedged: every later
/// `!play` only replaces the pending play and never sends op 4 again.
///
/// Kept well below [`REPLY_TIMEOUT`] so the join-failure reply (sent when this
/// expires) reaches the command handler before it gives up with the generic
/// "timed out" message.
const JOIN_TIMEOUT: Duration = Duration::from_secs(10);
/// How long posting a system note may take. The post runs in its own task, so
/// this only bounds that task.
const NOTE_TIMEOUT: Duration = Duration::from_secs(5);
/// How many queued tracks may fail to start in a row before the actor stops
/// trying and leaves the rest pending. One bad track must not stall the queue,
/// but a broken media path must not hammer yt-dlp for every queued track
/// either.
const MAX_CONSECUTIVE_START_FAILURES: usize = 3;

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
struct MusicRequest {
    /// The raw query or URL the user typed.
    query: String,
    /// The voice channel the requesting user is in, if any: used to
    /// auto-join when the bot is not connected, and to move the bot to the
    /// caller's channel when it is connected elsewhere.
    author_channel: Option<Id<ChannelMarker>>,
    /// The display name of the requesting user, shown on the now-playing
    /// message.
    requester: Option<String>,
    /// The channel the `!play` command message arrived in: the now-playing
    /// message is posted (and later edited) there. `None` when the command
    /// arrived from a DM or a context without a channel, in which case no
    /// now-playing message is posted.
    notify_channel: Option<Id<ChannelMarker>>,
    /// The configured command prefix, interpolated into user-facing hints.
    prefix: String,
    /// Where to send the reply.
    reply: oneshot::Sender<String>,
}

/// The what/who for one `!playlist play`: the already-resolved tracks of a
/// saved playlist, queued like a `!play` result without a Lavalink lookup.
struct PlayTracksRequest {
    /// The saved playlist's name (for the reply).
    playlist_name: String,
    /// The playlist's tracks, in saved order.
    tracks: Vec<QueuedTrack>,
    /// The voice channel the requesting user is in, if any: used to
    /// auto-join when the bot is not connected, and to move the bot to the
    /// caller's channel when it is connected elsewhere.
    author_channel: Option<Id<ChannelMarker>>,
    /// The display name of the requesting user, shown on the now-playing
    /// message.
    requester: Option<String>,
    /// The channel the command message arrived in: the now-playing message is
    /// posted (and later edited) there.
    notify_channel: Option<Id<ChannelMarker>>,
    /// The configured command prefix, interpolated into user-facing hints.
    prefix: String,
    /// Where to send the reply.
    reply: oneshot::Sender<String>,
}

/// The arguments of [`VoiceSessionManager::play_tracks`]: a saved playlist's
/// tracks plus who asked for them and where to report. The manager owns the
/// reply channel.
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
/// `!play` query to resolve through Lavalink or a saved playlist's tracks.
///
/// Both share the join/move plumbing (`handle_play`): they are held while a
/// join or channel move completes and run as soon as the grant arrives.
enum PendingPlay {
    /// `!play <query>` waiting for its voice session.
    Query(MusicRequest),
    /// `!playlist play <name>` waiting for its voice session.
    Tracks(PlayTracksRequest),
}

impl PendingPlay {
    /// The configured prefix, for supersede/delay replies.
    fn prefix(&self) -> &str {
        match self {
            Self::Query(req) => &req.prefix,
            Self::Tracks(req) => &req.prefix,
        }
    }

    /// The channel the command arrived in, where the now-playing message
    /// belongs.
    fn notify_channel(&self) -> Option<Id<ChannelMarker>> {
        match self {
            Self::Query(req) => req.notify_channel,
            Self::Tracks(req) => req.notify_channel,
        }
    }

    /// The voice channel the caller is in, when known.
    fn author_channel(&self) -> Option<Id<ChannelMarker>> {
        match self {
            Self::Query(req) => req.author_channel,
            Self::Tracks(req) => req.author_channel,
        }
    }

    /// Answers the waiting command handler.
    fn send_reply(self, message: String) {
        let reply = match self {
            Self::Query(req) => req.reply,
            Self::Tracks(req) => req.reply,
        };
        let _ = reply.send(message);
    }
}

/// A command from a text handler or a voice event to one guild's actor.
/// Every command is implicitly scoped to the guild whose actor receives it,
/// so no command can affect another guild's session.
//
// No `Debug` derive: `Prepared` carries a `MediaFile`, which is not `Debug`
// (it owns a temp file).
enum GuildCommand {
    /// A `!join` request.
    Join(Box<JoinRequest>),
    /// A `!leave` request.
    Leave(LeaveRequest),
    /// A `VOICE_SERVER_UPDATE` grant arrived for this guild.
    VoiceServerUpdate(Arc<VoiceServerUpdate>),
    /// `!play <query>`: resolve and queue, start if idle.
    Play(MusicRequest),
    /// `!playlist play <name>`: queue the saved tracks, start if idle.
    PlayTracks(PlayTracksRequest),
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
    /// A prepare task finished matching and opening a track's media.
    /// `generation` discards a result whose prepare was cancelled (`!skip`,
    /// `!stop`, `!leave`) or replaced before it arrived.
    Prepared {
        /// The generation the prepare was spawned for.
        generation: u64,
        /// What the prepare produced.
        outcome: PreparedOutcome,
    },
    /// A lookup task finished resolving a `!play` query through Lavalink.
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

/// Shared handle used by command handlers and the event handler to drive the
/// per-guild supervisors. Cloning is cheap (one `Arc`, plus cloned config).
#[derive(Clone)]
pub struct VoiceSessionManager {
    /// One actor per guild the bot has been asked to voice in, created
    /// lazily. Each actor owns that guild's whole session state.
    guilds: Arc<dashmap::DashMap<Id<GuildMarker>, mpsc::UnboundedSender<GuildCommand>>>,
    /// The gateway context, captured from the first event that reaches the
    /// bot. The first capture wins; every guild actor reads it to send
    /// gateway messages.
    ctx: Arc<OnceLock<Context>>,
    /// The Lavalink client, if music is configured.
    lavalink: Option<LavalinkClient>,
    /// The memo of Spotify id to YouTube video id matches, shared by every
    /// guild actor so replaying the same Spotify track skips its search.
    resolve_cache: ResolveCache,
    /// Resolves direct media stream URLs with yt-dlp.
    ytdlp: YtdlpResolver,
    /// How to pick the LiveKit endpoint/credential.
    livekit: LiveKitConnectConfig,
}

impl VoiceSessionManager {
    /// Creates the manager. No task is spawned until a guild is asked to
    /// voice: `!join`/`!play` lazily spawns that guild's actor, which then
    /// lives for the process (a panic in it only kills music for that guild,
    /// not the bot).
    ///
    /// `Lavalink` is `None` when music is not configured; the music
    /// commands then reply "Music is not configured on this bot."
    #[must_use]
    pub fn spawn(
        lavalink: Option<LavalinkClient>,
        ytdlp: YtdlpResolver,
        livekit: LiveKitConnectConfig,
    ) -> Self {
        Self {
            guilds: Arc::new(dashmap::DashMap::new()),
            ctx: Arc::new(OnceLock::new()),
            lavalink,
            resolve_cache: ResolveCache::new(),
            ytdlp,
            livekit,
        }
    }

    /// Captures the gateway context from any event handler. The supervisor
    /// needs it to send gateway messages; the first capture wins.
    pub fn capture_context(&self, ctx: Context) {
        let _ = self.ctx.set(ctx);
    }

    /// The actor sender for `guild_id`, spawning that guild's actor on first
    /// use.
    fn sender_for(&self, guild_id: Id<GuildMarker>) -> mpsc::UnboundedSender<GuildCommand> {
        if let Some(existing) = self.guilds.get(&guild_id) {
            return existing.value().clone();
        }
        match self.guilds.entry(guild_id) {
            dashmap::mapref::entry::Entry::Occupied(entry) => entry.get().clone(),
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                let (tx, rx) = mpsc::unbounded_channel();
                // Insert before spawning so no shard guard is held across the
                // spawn, and so a concurrent `sender_for` sees the entry.
                entry.insert(tx.clone());
                let actor = GuildActor {
                    guild_id,
                    ctx: Arc::clone(&self.ctx),
                    lavalink: self.lavalink.clone(),
                    resolve_cache: self.resolve_cache.clone(),
                    ytdlp: self.ytdlp.clone(),
                    livekit: self.livekit.clone(),
                    tx: tx.clone(),
                    state: GuildState {
                        media_cache: self.ytdlp.cache().clone(),
                        ..GuildState::default()
                    },
                };
                tokio::spawn(actor.run(rx));
                tx
            }
        }
    }

    /// The actor sender for `guild_id`, if that guild has ever been voiced
    /// in. Commands that cannot start a session (`!leave`, `!skip`, `!stop`,
    /// `!queue`) use this so a stray command does not spawn an actor.
    fn existing_sender(
        &self,
        guild_id: Id<GuildMarker>,
    ) -> Option<mpsc::UnboundedSender<GuildCommand>> {
        self.guilds
            .get(&guild_id)
            .map(|entry| entry.value().clone())
    }

    /// Sends `make(reply)` to the guild's actor and waits for its answer,
    /// bounded by [`REPLY_TIMEOUT`].
    async fn request(
        &self,
        guild_id: Id<GuildMarker>,
        make: impl FnOnce(oneshot::Sender<String>) -> GuildCommand,
    ) -> String {
        let Some(tx) = self.existing_sender(guild_id) else {
            return "Not connected to voice in this server.".to_string();
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        if tx.send(make(reply_tx)).is_err() {
            return "The voice supervisor is not running.".to_string();
        }
        await_reply(reply_rx).await
    }

    /// Asks the guild's actor to join `channel_id` in `guild_id` on behalf
    /// of `user_id`, and waits for the command reply (bounded by
    /// [`REPLY_TIMEOUT`] — the actor answers as soon as the outcome is known).
    pub async fn join(
        &self,
        guild_id: Id<GuildMarker>,
        channel_id: Id<ChannelMarker>,
        user_id: Id<UserMarker>,
        prefix: &str,
    ) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        let tx = self.sender_for(guild_id);
        if tx
            .send(GuildCommand::Join(Box::new(JoinRequest {
                channel_id,
                user_id,
                prefix: prefix.to_string(),
                reply: reply_tx,
            })))
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        await_reply(reply_rx).await
    }

    /// Asks the supervisor to leave the current channel in `guild_id`, and
    /// waits for the command reply.
    pub async fn leave(&self, guild_id: Id<GuildMarker>) -> String {
        self.request(guild_id, |reply| {
            GuildCommand::Leave(LeaveRequest { reply })
        })
        .await
    }

    /// Forwards a `VOICE_SERVER_UPDATE` event to the actor of the guild it
    /// belongs to. A grant for a guild with no actor is ignored.
    pub fn voice_server_update(&self, event: Arc<VoiceServerUpdate>) {
        let Some(guild_id) = event.guild_id else {
            debug!("VOICE_SERVER_UPDATE without a guild id; ignoring (DM call?).");
            return;
        };
        let Some(tx) = self.existing_sender(guild_id) else {
            debug!("VOICE_SERVER_UPDATE for guild {guild_id} with no voice session; ignoring.");
            return;
        };
        if tx.send(GuildCommand::VoiceServerUpdate(event)).is_err() {
            warn!("Voice supervisor is gone; dropping a VOICE_SERVER_UPDATE event.");
        }
    }

    /// Asks the supervisor to play `query` (a search query or media URL)
    /// in `guild_id`, and waits for the reply.
    ///
    /// `author_channel` is the voice channel the requesting user is in: the
    /// supervisor auto-joins it when the bot is not connected, and moves the
    /// bot there when it is connected elsewhere. If the caller is not in a
    /// voice channel the command handler refuses before reaching here.
    ///
    /// `requester` is the caller's display name, credited on the now-playing
    /// message; `notify_channel` is the text channel the command arrived in,
    /// where that message is posted and edited.
    pub async fn play(
        &self,
        guild_id: Id<GuildMarker>,
        author_channel: Option<Id<ChannelMarker>>,
        query: String,
        requester: Option<String>,
        notify_channel: Option<Id<ChannelMarker>>,
        prefix: &str,
    ) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        let tx = self.sender_for(guild_id);
        if tx
            .send(GuildCommand::Play(MusicRequest {
                query,
                author_channel,
                requester,
                notify_channel,
                prefix: prefix.to_string(),
                reply: reply_tx,
            }))
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        // A `!play` can be waiting on a join and then on resolving a Spotify
        // playlist track by track, so it gets its own longer reply budget.
        await_reply_with(reply_rx, PLAY_REPLY_TIMEOUT).await
    }

    /// Asks the guild's actor which voice channel its live session is in.
    ///
    /// `None` when the guild has no live session (no actor, never joined, or
    /// left — including a join that is still pending, which has no channel
    /// yet). Used by the voice-presence gate (see `commands/voice.rs`): the
    /// actor is the single source of truth for the bot's channel, so no
    /// parallel map can drift. Bounded by [`REPLY_TIMEOUT`]; an actor that
    /// does not answer in time is treated as "no live session".
    pub async fn current_channel(&self, guild_id: Id<GuildMarker>) -> Option<Id<ChannelMarker>> {
        let tx = self.existing_sender(guild_id)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        if tx
            .send(GuildCommand::CurrentChannel { reply: reply_tx })
            .is_err()
        {
            return None;
        }
        match tokio::time::timeout(REPLY_TIMEOUT, reply_rx).await {
            Ok(Ok(channel)) => channel,
            _ => None,
        }
    }

    /// Asks the guild's actor for its current now-playing message, if one is
    /// posted.
    ///
    /// `None` when the guild has no actor, no now-playing message (nothing has
    /// played, or the session ended and the message was deleted), or the actor
    /// does not answer in time. The playback commands use this to reply to the
    /// player message (referencing it) instead of the command message, falling
    /// back to a normal reply when there is no player message.
    pub async fn now_playing_message(
        &self,
        guild_id: Id<GuildMarker>,
    ) -> Option<NowPlayingMessage> {
        let tx = self.existing_sender(guild_id)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        if tx
            .send(GuildCommand::CurrentNowPlaying { reply: reply_tx })
            .is_err()
        {
            return None;
        }
        match tokio::time::timeout(REPLY_TIMEOUT, reply_rx).await {
            Ok(Ok(message)) => message,
            _ => None,
        }
    }

    /// Asks the supervisor to enqueue the tracks of a saved playlist in
    /// `guild_id` and waits for the reply (`!playlist play <name>`).
    ///
    /// `tracks` are built by the command handler from the stored playlist
    /// rows (their YouTube video id plus the saved display metadata); the
    /// supervisor queues them exactly like a `!play` result and starts
    /// playback when nothing is playing. The caller's voice channel is
    /// resolved and required by the command handler before reaching here, as
    /// for [`Self::play`].
    pub async fn play_tracks(
        &self,
        guild_id: Id<GuildMarker>,
        request: TrackPlayback,
        prefix: &str,
    ) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        let tx = self.sender_for(guild_id);
        if tx
            .send(GuildCommand::PlayTracks(PlayTracksRequest {
                playlist_name: request.playlist_name,
                tracks: request.tracks,
                author_channel: request.author_channel,
                requester: request.requester,
                notify_channel: request.notify_channel,
                prefix: prefix.to_string(),
                reply: reply_tx,
            }))
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        await_reply(reply_rx).await
    }

    /// Forwards a reaction on a message to the guild's actor and reports
    /// whether the actor accepted it as a now-playing control.
    ///
    /// Reaction events are dispatched on their own tasks, so this is how the
    /// reaction handler reaches the guild actor that owns the voice state. A
    /// guild with no voice actor, or a reaction that is not on the current
    /// now-playing message, yields `Ignored` and no action. The reply is bounded
    /// by [`REPLY_TIMEOUT`] so a busy actor cannot hold a reaction handler.
    pub async fn reaction_control(
        &self,
        guild_id: Id<GuildMarker>,
        message_id: Id<MessageMarker>,
        channel_id: Id<ChannelMarker>,
        user_id: Id<UserMarker>,
        reactor_channel: Option<Id<ChannelMarker>>,
        emoji: Emoji,
    ) -> ReactionOutcome {
        let Some(tx) = self.existing_sender(guild_id) else {
            return ReactionOutcome::Ignored;
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        if tx
            .send(GuildCommand::ReactionControl {
                message_id,
                channel_id,
                user_id,
                reactor_channel,
                emoji,
                reply: reply_tx,
            })
            .is_err()
        {
            return ReactionOutcome::Ignored;
        }
        match tokio::time::timeout(REPLY_TIMEOUT, reply_rx).await {
            Ok(Ok(outcome)) => outcome,
            _ => ReactionOutcome::Ignored,
        }
    }

    /// Asks the supervisor to skip the current track in `guild_id`.
    pub async fn skip(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Skip { prefix, reply })
            .await
    }

    /// Asks the supervisor to stop playback and clear the queue in `guild_id`.
    pub async fn stop(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Stop { prefix, reply })
            .await
    }

    /// Asks the supervisor for the current queue listing in `guild_id`.
    pub async fn queue(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Queue { prefix, reply })
            .await
    }

    /// Asks the supervisor to pause the current track in `guild_id`.
    pub async fn pause(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Pause { prefix, reply })
            .await
    }

    /// Asks the supervisor to resume a paused track in `guild_id`.
    pub async fn resume(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Resume {
            prefix,
            reply,
        })
        .await
    }

    /// Asks the supervisor to restart the current track in `guild_id`.
    pub async fn restart(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Restart {
            prefix,
            reply,
        })
        .await
    }

    /// Asks the supervisor to replay the previous track in `guild_id`.
    pub async fn prev(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Prev { prefix, reply })
            .await
    }

    /// Asks the supervisor to show or set the playback volume in `guild_id`.
    pub async fn volume(
        &self,
        guild_id: Id<GuildMarker>,
        request: VolumeRequest,
        prefix: &str,
    ) -> String {
        let prefix = prefix.to_string();
        self.request(guild_id, move |reply| GuildCommand::Volume {
            request,
            prefix,
            reply,
        })
        .await
    }

    /// Tells the guild's actor that a 💥 reaction was removed from a message,
    /// with `remaining` how many 💥 reactions are still on it. The actor ends
    /// the burst (restoring the guild's `!volume` setting) only when the
    /// message is the current now-playing message, the remover is in the bot's
    /// voice channel, and none remain. A guild with no voice actor is ignored.
    pub fn blast_removed(
        &self,
        guild_id: Id<GuildMarker>,
        message_id: Id<MessageMarker>,
        channel_id: Id<ChannelMarker>,
        user_id: Id<UserMarker>,
        reactor_channel: Option<Id<ChannelMarker>>,
        remaining: u32,
    ) {
        let Some(tx) = self.existing_sender(guild_id) else {
            return;
        };
        let _ = tx.send(GuildCommand::BlastRemoved {
            message_id,
            channel_id,
            user_id,
            reactor_channel,
            remaining,
        });
    }
}

/// Waits for a command reply, bounded by [`REPLY_TIMEOUT`].
async fn await_reply(reply_rx: oneshot::Receiver<String>) -> String {
    await_reply_with(reply_rx, REPLY_TIMEOUT).await
}

/// Waits for a command reply, bounded by `timeout`.
async fn await_reply_with(reply_rx: oneshot::Receiver<String>, timeout: Duration) -> String {
    match tokio::time::timeout(timeout, reply_rx).await {
        Ok(Ok(reply)) => reply,
        Ok(Err(_)) => "The voice supervisor went away.".to_string(),
        Err(_) => "The voice supervisor timed out; please try again in a moment.".to_string(),
    }
}

/// A live connection to a guild's voice channel: the gateway connection ID,
/// the LiveKit room, and the published audio source every pump feeds.
struct ActiveSession {
    /// Identifies this session to the room-event watcher, so a disconnect from
    /// a room that has already been replaced cannot tear down its successor.
    id: u64,
    /// The gateway voice state's connection ID, needed to leave. Refreshed
    /// whenever a new grant arrives (a channel move mints a new connection).
    connection_id: String,
    /// The voice channel the session is in (for user-facing hints); `None`
    /// only if a grant arrived without a recorded join channel.
    channel_id: Option<Id<ChannelMarker>>,
    /// The LiveKit room; closing it disconnects the media path.
    room: Room,
    /// The published native audio source; pumps capture frames into it.
    source: NativeAudioSource,
    /// Handle to the running pump (silence or music); aborted when replaced
    /// or when the session ends.
    pump: tokio::task::JoinHandle<()>,
}

/// A join whose op 4 was sent and whose grant has not arrived (or whose
/// LiveKit connect is still running).
struct PendingJoin {
    /// Identifies this join to its expiry timer, so a timer for an older join
    /// cannot expire a newer one.
    id: u64,
    /// The channel being joined.
    channel_id: Id<ChannelMarker>,
    /// The configured command prefix, interpolated into the join reply.
    prefix: String,
    /// Whether the grant has arrived and the connect has started (so a
    /// duplicate grant does not reconnect).
    connecting: bool,
    /// Whether this join is a move out of an existing session (changes the
    /// reply text and means the replaced room must be closed on arrival).
    moving: bool,
}

/// A track preparation running off the actor: the track is waiting for its
/// media stream to be resolved and downloaded, and the actor is free to
/// answer commands meanwhile.
struct Preparing {
    /// The generation this prepare was spawned for.
    generation: u64,
    /// The track being prepared.
    track: QueuedTrack,
    /// Where in the track the decode starts (0 for a fresh start, the current
    /// position for a retry whose media file disappeared or whose stream was
    /// interrupted).
    spec: PlaybackSpec,
    /// Whether this prepare is the retry of an interrupted track (carried into
    /// the new [`ActiveTrack`] so a second interruption advances the queue).
    retried: bool,
    /// Whether the started track should come up paused (a `SourceClosed`
    /// recovery of a track the user had paused).
    paused: bool,
    /// Aborted by `!skip`, `!stop`, `!leave`, or a newer start.
    abort: AbortHandle,
}

/// What a finished `!play` lookup resolved to: the tracks to queue plus the
/// notes the reply should carry (skipped live/long tracks). The requester is
/// already stamped on every track.
struct LookupTracks {
    /// The tracks to queue, in load order.
    tracks: Vec<QueuedTrack>,
    /// The notes appended to the queue reply.
    notes: String,
    /// The playlist's name when the result was a playlist (used by the
    /// queue reply: "Queued N tracks from <name>."). `None` for a single
    /// track or a search.
    playlist: Option<String>,
}

/// What one prepare task produced: the opened media (with the video id it was
/// opened from), or why it failed.
///
/// Kept separate from `Result<MediaSource>` so the actor can tell a Spotify
/// track with no YouTube match (a track-level failure: skip it) from a search
/// that could not run at all (systemic: keep the track queued).
enum PreparedOutcome {
    /// The media is open and ready to decode; `video_id` is the YouTube video
    /// id it came from (the track's own, or the match for a Spotify track).
    Ready {
        /// The YouTube video id the media stream was opened from.
        video_id: String,
        /// The opened media.
        media: MediaSource,
    },
    /// The prepare failed: the track is skipped or kept per [`StartFailure`].
    Failed(StartFailure),
}

/// Why a track's prepare failed, and whether it says anything about the track.
///
/// Mirrors the systemic-vs-track split [`is_systemic_start_error`] makes for
/// media errors, extended to the lazy Spotify match: a track with no YouTube
/// match is about the track, a search that could not run is about the server.
#[derive(Debug)]
enum StartFailure {
    /// The media could not be opened (yt-dlp, download, network): classified by
    /// [`is_systemic_start_error`] on the typed error.
    Media(exn::Exn<AppError>),
    /// A Spotify track that no YouTube search matched (or that has nothing
    /// searchable at all): about the track itself, so it is skipped.
    NoMatch,
    /// The YouTube search itself could not run (Lavalink unreachable, every
    /// query timed out): systemic, so the track stays queued.
    SearchUnavailable(String),
}

impl StartFailure {
    /// Whether this failure is about the bot or the network rather than the
    /// track: such a failure keeps the track queued instead of burning through
    /// the queue.
    #[must_use]
    fn is_systemic(&self) -> bool {
        match self {
            Self::Media(err) => is_systemic_start_error(err),
            Self::NoMatch => false,
            Self::SearchUnavailable(_) => true,
        }
    }

    /// The user-facing reason this track did not start.
    #[must_use]
    fn message(&self) -> String {
        match self {
            Self::Media(err) => err.to_string(),
            Self::NoMatch => "no YouTube match could be found for this Spotify track".to_string(),
            Self::SearchUnavailable(reason) => {
                format!("the YouTube search could not run ({reason})")
            }
        }
    }
}

/// What a failed prepare does to the queue, decided from the failure and
/// whether another attempt is allowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureDisposition {
    /// A systemic failure: keep the track queued at the front and stop.
    Requeue,
    /// A track-level failure within the cap: drop the track, try the next.
    TryNext,
    /// A track-level failure at the cap: drop the track and stop, leaving the
    /// rest pending.
    Stop,
}

/// Decides what a failed prepare does to the queue. `may_try_next` is the
/// result of counting the failure against
/// [`MAX_CONSECUTIVE_START_FAILURES`] (only consulted for a track-level
/// failure: a systemic one must not consume the cap).
#[must_use]
fn failure_disposition(failure: &StartFailure, may_try_next: bool) -> FailureDisposition {
    if failure.is_systemic() {
        FailureDisposition::Requeue
    } else if may_try_next {
        FailureDisposition::TryNext
    } else {
        FailureDisposition::Stop
    }
}

/// The prepare decision for a finished Spotify match: the YouTube video id to
/// download, or the failure the actor must apply. Pure so the routing of a
/// no-match track (skipped) versus an unavailable search (systemic) is
/// unit-testable without a live Lavalink.
fn match_decision(matched: SpotifyMatch) -> std::result::Result<String, StartFailure> {
    match matched {
        SpotifyMatch::Matched(video_id) => Ok(video_id),
        SpotifyMatch::NoMatch => Err(StartFailure::NoMatch),
        SpotifyMatch::SearchUnavailable(reason) => Err(StartFailure::SearchUnavailable(reason)),
    }
}

/// A `!play` lookup running off the actor: the Lavalink query is in flight and
/// the actor is free to answer `!skip`/`!stop`/`!leave` meanwhile. The result
/// comes back as [`GuildCommand::LookupDone`] and is applied by
/// [`GuildActor::handle_lookup_done`].
struct Lookup {
    /// The generation this lookup was spawned for.
    generation: u64,
    /// The configured command prefix of the `!play` that asked, interpolated
    /// into the cancel/supersede reply.
    prefix: String,
    /// Where to send the reply once the resolved tracks have been queued (or
    /// the lookup is cancelled or fails).
    reply: oneshot::Sender<String>,
    /// Tracks held aside while this lookup runs: a channel move with a pending
    /// `!play` drains the queue so the requested track starts immediately, and
    /// puts the held tracks back behind it once the lookup resolves (or when
    /// it is cancelled).
    held: Vec<QueuedTrack>,
    /// Aborted by `!skip`, `!stop`, `!leave`, a room loss, or a newer
    /// `!play`.
    abort: AbortHandle,
}

/// A track that has its media file and a live decoder: the shared core of the
/// `Playing` and `Paused` playback states.
///
/// The [`MediaFile`] is owned here, so the temp file lives exactly as long as
/// the track is current: pause/resume/volume/restart keep it, and dropping
/// this struct (track end, skip, stop, leave, room loss) deletes it.
struct ActiveTrack {
    /// The generation the pump reports under.
    generation: u64,
    /// The track being played.
    track: QueuedTrack,
    /// The downloaded temp file (or the chunked stream's temp file), kept
    /// across pause/resume/volume; a File is also kept across restart.
    media: MediaSource,
    /// Pause flag, volume, and position shared with the pump task.
    control: Arc<PlaybackControl>,
    /// The running decode task; aborted when the track is replaced or stopped.
    pump: AbortHandle,
    /// Whether an interruption has already been retried for this track.
    retried: bool,
}

/// What this guild is playing: the single source of truth for the current
/// track. The variants are mutually exclusive, so a track can never be both
/// "preparing" and "playing", or both "paused" and "playing".
#[derive(Default)]
enum Playback {
    /// Nothing is playing (the silence pump, if a session is live, covers the
    /// gap).
    #[default]
    Idle,
    /// The current track's media is being resolved and downloaded.
    Preparing(Preparing),
    /// The current track is decoding and publishing to LiveKit.
    Playing(ActiveTrack),
    /// The current track is paused: the decoder and its temp file are kept,
    /// and the pump publishes silence until resumed.
    Paused(ActiveTrack),
}

impl Playback {
    /// The current track, in any non-idle state.
    fn track(&self) -> Option<&QueuedTrack> {
        match self {
            Self::Idle => None,
            Self::Preparing(preparing) => Some(&preparing.track),
            Self::Playing(active) | Self::Paused(active) => Some(&active.track),
        }
    }

    /// The current track if it has actually started (playing or paused), as
    /// opposed to still being prepared. A skip records only a started track
    /// in the history.
    fn started_track(&self) -> Option<&QueuedTrack> {
        match self {
            Self::Playing(active) | Self::Paused(active) => Some(&active.track),
            Self::Idle | Self::Preparing(_) => None,
        }
    }

    /// The generation of the in-flight prepare or pump, if any.
    fn generation(&self) -> Option<u64> {
        match self {
            Self::Idle => None,
            Self::Preparing(preparing) => Some(preparing.generation),
            Self::Playing(active) | Self::Paused(active) => Some(active.generation),
        }
    }

    /// Whether the current track is paused.
    fn is_paused(&self) -> bool {
        matches!(self, Self::Paused(_))
    }

    /// Whether nothing is playing.
    fn is_idle(&self) -> bool {
        matches!(self, Self::Idle)
    }
}

/// How a pump task ended, reported back to the guild actor.
enum PumpReport {
    /// The track decoded to its end.
    Finished,
    /// The LiveKit source rejected a frame; the session is unusable.
    SourceClosed,
    /// The decode stopped before the track ended (a decoder stall or a read
    /// error); the actor retries once from the current position.
    Interrupted(String),
    /// A genuine decode failure (FFmpeg missing, a dead pipe, a non-zero
    /// exit); retrying would repeat it, so the queue advances.
    Failed(String),
}

/// A guild's playback volume in percent, clamped to `0..=MAX_VOLUME_PERCENT`.
/// A newtype so the guild state's `Default` is 100% rather than 0%.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GuildVolume(u8);

impl Default for GuildVolume {
    fn default() -> Self {
        Self(DEFAULT_VOLUME_PERCENT)
    }
}

impl GuildVolume {
    /// The volume in percent.
    const fn percent(self) -> u8 {
        self.0
    }

    /// A volume clamped to the decoder's supported range.
    fn clamped(percent: u8) -> Self {
        Self(percent.min(MAX_VOLUME_PERCENT))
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

/// How a `!join` attempt ended.
enum JoinStart {
    /// A new join is pending; the caller owns the reply.
    Pending,
    /// The bot is already in the requested channel.
    AlreadyThere,
    /// op 4 was sent to move an existing session; the new grant will replace
    /// it and the caller owns the reply until then.
    Moving,
    /// The op 4 could not be sent; the payload is the user-facing message.
    Failed(String),
}

/// A bounded auto-recovery from a closed audio source: the track that was
/// interrupted and where it stopped, so a rejoin can resume it from there.
///
/// One is recorded per interrupted track and only ever one at a time. The
/// record outlives the rejoin's grant (with `pending` cleared) so a second
/// `SourceClosed` for the same track is recognised as a failure instead of
/// looping: a recovery never resets its own bound.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SourceRecovery {
    /// The identifier of the track the source closed under.
    identifier: String,
    /// Where the track stopped, to resume from on the new session.
    offset_ms: u64,
    /// Whether the track was paused when its source closed: the recovered
    /// start restores the pause instead of playing a track the user paused.
    was_paused: bool,
    /// Whether the rejoin's grant has not arrived yet (the offset is still
    /// owed to the next start). Cleared once the recovered start launches.
    pending: bool,
}

/// Where a recovered start resumes from: the offset the track stopped at and
/// whether it was paused there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct RecoveryResume {
    /// Milliseconds into the track to start the decode at.
    offset_ms: u64,
    /// Whether the track was paused when its source closed.
    paused: bool,
}

/// What a `SourceClosed` report should do, decided from the guild state:
/// try to rejoin and resume, or give up and tell the user.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SourceClosedAction {
    /// Rejoin this channel and resume the track from the captured offset.
    Recover(Id<ChannelMarker>),
    /// Give up (the track already spent its recovery, or there is no channel
    /// to rejoin) and post the note.
    GiveUp,
}

/// Decides whether a `SourceClosed` for `track_identifier` may attempt a
/// recovery. Pure so the bound is unit-testable without a live session: at
/// most one recovery per track, and none when there is no channel to rejoin.
#[must_use]
fn source_closed_action(
    recovery: Option<&SourceRecovery>,
    track_identifier: &str,
    channel_id: Option<Id<ChannelMarker>>,
) -> SourceClosedAction {
    let Some(channel_id) = channel_id else {
        return SourceClosedAction::GiveUp;
    };
    match recovery {
        // A recovery was already spent on this track: no second attempt.
        Some(record) if record.identifier == track_identifier => SourceClosedAction::GiveUp,
        _ => SourceClosedAction::Recover(channel_id),
    }
}

/// The chat note posted when playback stopped because a `SourceClosed`
/// recovery did not bring it back: what happened and how to resume.
///
/// After a failed rejoin there is no session, so `!skip` would only answer
/// "Not connected": the command that works is a no-arg `!join`, whose fresh
/// grant starts the queued track again. Pure so the wording and the prefix
/// interpolation are unit-testable.
#[must_use]
fn source_recovery_failed_note(prefix: &str) -> String {
    format!(
        "Playback stopped: the audio connection dropped. Run `{prefix}join` to reconnect and \
         resume."
    )
}

/// One guild's session state, owned by that guild's actor task (so no lock
/// is ever held across an `.await`).
#[derive(Default)]
struct GuildState {
    /// The live session, if any.
    session: Option<ActiveSession>,
    /// A pending join waiting for its `VOICE_SERVER_UPDATE` grant.
    pending: Option<PendingJoin>,
    /// The reply for the pending join, kept separate so the actor can take it
    /// while `pending` is still borrowed.
    pending_reply: Option<oneshot::Sender<String>>,
    /// A `!play` or `!playlist play` request waiting on a pending join
    /// (auto-join): run as soon as the join completes, or answered with an
    /// error if it fails.
    pending_play: Option<PendingPlay>,
    /// What this guild is playing: the single source of truth for the current
    /// track (idle, preparing, playing, or paused). The pending queue holds
    /// only the tracks waiting behind it.
    playback: Playback,
    /// The music queue for this guild.
    queue: GuildQueue,
    /// The bounded record of tracks that finished playing, for `!prev`.
    history: TrackHistory,
    /// This guild's playback volume.
    volume: GuildVolume,
    /// Whether the 💥 easter-egg burst is active: the effective gain is
    /// [`BLAST_VOLUME_PERCENT`] (above the `!volume` cap) instead of `volume`.
    /// Set by a 💥 reaction on the now-playing message and cleared when the
    /// last 💥 is removed (or a manual `!volume` overrides it). The `volume`
    /// setting is never touched by the burst, so ending it restores the
    /// pre-burst level with no snapshot.
    blast: bool,
    /// Incremented every time a track start (or prepare) is launched; pump
    /// tasks and prepare results carry their generation so stale notifications
    /// are discarded.
    track_generation: u64,
    /// A `!play` lookup (a Lavalink query) running off the actor, if any. The
    /// actor stays free to answer commands meanwhile; the resolved tracks come
    /// back as [`GuildCommand::LookupDone`].
    lookup: Option<Lookup>,
    /// Incremented for every lookup, so a result from a cancelled
    /// (`!skip`/`!stop`/`!leave`) or superseded lookup is discarded.
    lookup_generation: u64,
    /// How many tracks in a row have failed to start at the track level
    /// (a prepare error that says the track itself cannot play). Reset when a
    /// track starts successfully. Bounds how far a queue of broken tracks can
    /// burn before the actor stops trying.
    consecutive_start_failures: usize,
    /// Incremented for every pending join, so an old join timer cannot expire
    /// a newer join.
    join_generation: u64,
    /// Incremented for every live session, so a room-event watcher from a
    /// replaced room cannot tear down its successor.
    session_generation: u64,
    /// The text channel the last `!play` command arrived in: the guild's
    /// now-playing message is posted there. `None` until a `!play` names one,
    /// or after a leave.
    notify_channel: Option<Id<ChannelMarker>>,
    /// The now-playing message currently posted for this guild, if any.
    now_playing_message: Option<NowPlayingMessage>,
    /// What the now-playing message currently shows (compared against the
    /// wanted state so an unchanged view does not cause an edit).
    now_playing_rendered: NowPlayingShown,
    /// The prefix of the last command seen in this guild, used in
    /// reaction-control replies and the idle card. Set on the first `!play`.
    prefix: String,
    /// The media cache, shared with the actor's resolver: used to pin the
    /// playing track's file against eviction and to invalidate a cached file
    /// that FFmpeg could not decode.
    media_cache: MediaCache,
    /// The cached-media path currently pinned against eviction, if the
    /// playing track's file lives in the cache. Unpinned by `clear_playback`.
    pinned_media: Option<std::path::PathBuf>,
    /// Whether the current track has already been re-prepared once after a
    /// decode failure of its cached file (so a persistently bad file advances
    /// the queue instead of looping).
    cache_retry_used: bool,
    /// The bounded `SourceClosed` recovery for the current track, if any (see
    /// [`SourceRecovery`]). `None` until a source closes, and dropped once a
    /// different track starts or the track finishes normally.
    source_recovery: Option<SourceRecovery>,
}

/// What a guild's now-playing message currently shows.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
enum NowPlayingShown {
    /// No message exists yet (never posted, or deleted on leave).
    #[default]
    Nothing,
    /// The message shows the idle/stopped card (nothing is playing).
    Idle,
    /// The message shows a track.
    Track(NowPlayingView),
}

impl NowPlayingShown {
    /// The embed for this state, if the bot is connected and the message exists.
    fn embed(&self, prefix: &str) -> Option<RichEmbed> {
        match self {
            Self::Nothing => None,
            Self::Idle => Some(now_playing::build_idle_embed(prefix)),
            Self::Track(view) => Some(now_playing::build_embed(view)),
        }
    }
}

impl GuildState {
    /// Whether a live voice session exists in this guild.
    fn is_live(&self) -> bool {
        self.session.is_some()
    }

    /// The voice channel the live session is in, if any. `None` when there is
    /// no live session, or when its grant arrived without a recorded channel.
    fn session_channel(&self) -> Option<Id<ChannelMarker>> {
        self.session.as_ref().and_then(|session| session.channel_id)
    }

    /// Whether a join is waiting for its grant.
    fn is_joining(&self) -> bool {
        self.pending.is_some()
    }

    /// Whether a fresh grant should resume the queue: nothing is playing or
    /// being prepared, but tracks are waiting (the queue kept across a
    /// room-side disconnect, or a track suspended by a channel move).
    fn can_resume_queue(&self) -> bool {
        self.playback.is_idle() && !self.queue.pending().is_empty()
    }

    /// The track-finish transition: records the finished (current) track in
    /// the history for `!prev` and returns it to idle. Returns the finished
    /// track, if there was one.
    fn record_finished_track(&mut self) -> Option<QueuedTrack> {
        let finished = self.playback.track().cloned()?;
        self.history.record(finished.clone());
        self.clear_playback();
        Some(finished)
    }

    /// Records one track-level start failure and reports whether the actor may
    /// try another track: false once
    /// [`MAX_CONSECUTIVE_START_FAILURES`] tracks in a row have failed, so a
    /// queue of broken tracks cannot burn through the whole queue.
    fn record_start_failure(&mut self) -> bool {
        self.consecutive_start_failures += 1;
        self.consecutive_start_failures < MAX_CONSECUTIVE_START_FAILURES
    }

    /// Resets the consecutive start-failure count (a track started
    /// successfully).
    fn reset_start_failures(&mut self) {
        self.consecutive_start_failures = 0;
    }

    /// Whether a track is being prepared off the actor.
    #[cfg(test)]
    fn is_preparing(&self) -> bool {
        matches!(self.playback, Playback::Preparing(_))
    }

    /// The current track, in any non-idle state.
    fn current_track(&self) -> Option<&QueuedTrack> {
        self.playback.track()
    }

    /// The playback position of the current track, if it has a live decoder
    /// (playing or paused); `0` when nothing has been started.
    fn live_position_ms(&self) -> u64 {
        match &self.playback {
            Playback::Playing(active) | Playback::Paused(active) => active.control.position_ms(),
            Playback::Idle | Playback::Preparing(_) => 0,
        }
    }

    /// The playback position of the current track, if it has a live decoder
    /// (playing or paused).
    #[cfg(test)]
    fn position_ms(&self) -> Option<u64> {
        match &self.playback {
            Playback::Playing(active) | Playback::Paused(active) => {
                Some(active.control.position_ms())
            }
            Playback::Idle | Playback::Preparing(_) => None,
        }
    }

    /// Whether a `SourceClosed` recovery is waiting for its rejoin grant.
    fn is_recovering(&self) -> bool {
        self.source_recovery
            .as_ref()
            .is_some_and(|recovery| recovery.pending)
    }

    /// Where a start for `track_identifier` should resume from: the in-flight
    /// `SourceClosed` recovery's offset and paused flag when it is for this
    /// track, and `0` / not paused otherwise. The pending flag is cleared
    /// either way, so a stale offset can never leak onto a later start.
    fn take_recovery_resume_for(&mut self, track_identifier: &str) -> RecoveryResume {
        let Some(recovery) = self.source_recovery.as_mut() else {
            return RecoveryResume::default();
        };
        if !recovery.pending {
            return RecoveryResume::default();
        }
        recovery.pending = false;
        if recovery.identifier == track_identifier {
            RecoveryResume {
                offset_ms: recovery.offset_ms,
                paused: recovery.was_paused,
            }
        } else {
            RecoveryResume::default()
        }
    }

    /// Records that the in-flight prepare is a recovered track that was paused
    /// when its source closed, so the started track is restored paused (and
    /// does not play until the user resumes it).
    fn mark_preparing_paused(&mut self, paused: bool) {
        if let Playback::Preparing(preparing) = &mut self.playback {
            preparing.paused = paused;
        }
    }

    /// Drops any `SourceClosed` recovery record (its rejoin failed, or the
    /// user left).
    fn clear_source_recovery(&mut self) {
        self.source_recovery = None;
    }

    /// Records that `track_identifier` just started playing: a recovery spent
    /// on a different track is stale and is dropped. The same track keeps its
    /// record, so an automatic recovery never resets its own bound.
    fn note_track_started(&mut self, track_identifier: &str) {
        if self
            .source_recovery
            .as_ref()
            .is_some_and(|recovery| recovery.identifier != track_identifier)
        {
            self.source_recovery = None;
        }
    }

    /// The playback spec for a decode starting at `offset_ms`.
    fn current_spec(&self, offset_ms: u64) -> PlaybackSpec {
        PlaybackSpec { offset_ms }
    }

    /// Resets the `SourceClosed` recovery bound for a user-initiated restart of
    /// the current track: a fresh user command is allowed its own attempt.
    fn reset_source_recovery(&mut self) {
        self.clear_source_recovery();
    }

    /// Starts a new track generation, invalidating any completion
    /// notification from the previous pump and any in-flight prepare result.
    fn next_generation(&mut self) -> u64 {
        self.track_generation += 1;
        self.track_generation
    }

    /// Whether `generation` is the current track generation (a notification
    /// from an older pump or prepare is stale and must not advance the queue).
    fn is_current_generation(&self, generation: u64) -> bool {
        generation == self.track_generation
    }

    /// Starts a new lookup generation, invalidating any result notification
    /// from the previous lookup.
    fn next_lookup_generation(&mut self) -> u64 {
        self.lookup_generation += 1;
        self.lookup_generation
    }

    /// Whether `generation` is the in-flight lookup's generation (a result
    /// from an older lookup was cancelled or superseded and is stale).
    fn is_current_lookup(&self, generation: u64) -> bool {
        self.lookup
            .as_ref()
            .is_some_and(|lookup| lookup.generation == generation)
    }

    /// Cancels the in-flight lookup, if any: aborts its task, bumps the lookup
    /// generation so a result already queued behind this is discarded, answers
    /// its waiting command handler with `message`, and puts any tracks a
    /// channel move held aside for it back at the front of the queue. Returns
    /// whether there was a lookup to cancel.
    fn cancel_lookup(&mut self, message: impl FnOnce(&str) -> String) -> bool {
        let Some(lookup) = self.lookup.take() else {
            return false;
        };
        lookup.abort.abort();
        self.next_lookup_generation();
        let _ = lookup.reply.send(message(&lookup.prefix));
        // The held tracks were drained from the front of the queue: put them
        // back there in order.
        for track in lookup.held.into_iter().rev() {
            self.queue.requeue_front(track);
        }
        true
    }

    /// Cancels the in-flight lookup, if any, answering its handler as
    /// superseded by a newer play request (the same text a superseded
    /// `pending_play` gets).
    fn supersede_lookup(&mut self) {
        self.cancel_lookup(|previous_prefix| {
            format!(
                "Superseded by a newer play request; please run `{previous_prefix}play <query>` again in a moment."
            )
        });
    }

    /// Aborts whatever the current playback is (a prepare or a decoder) and
    /// returns to idle, dropping the temp file. Bumps the generation so a
    /// notification already queued for delivery is discarded. Returns the
    /// track that was displaced, if any.
    fn clear_playback(&mut self) -> Option<QueuedTrack> {
        let track = self.playback.track().cloned();
        match std::mem::replace(&mut self.playback, Playback::Idle) {
            Playback::Idle => {}
            Playback::Preparing(preparing) => preparing.abort.abort(),
            Playback::Playing(active) | Playback::Paused(active) => active.pump.abort(),
        }
        // The file is no longer the active track: eviction may reclaim it.
        self.unpin_media();
        self.next_generation();
        track
    }

    /// The media path of the current started track (playing or paused) when
    /// it has a live decoder, for cache pinning/invalidation. `None` while
    /// idle or still preparing, and for a chunked stream (a per-play temp file,
    /// never a cache entry).
    fn track_media_path(&self) -> Option<std::path::PathBuf> {
        match &self.playback {
            Playback::Playing(active) | Playback::Paused(active) => match &active.media {
                MediaSource::File(file) => Some(file.path().to_path_buf()),
                MediaSource::Stream(_) => None,
            },
            Playback::Idle | Playback::Preparing(_) => None,
        }
    }

    /// Whether `path` is the media-cache entry for the current track (as
    /// opposed to a per-play temp file): only a cache entry is a reusable,
    /// possibly corrupt, download. A temp file is dropped on failure and the
    /// queue advances.
    fn is_cache_entry(&self, path: &std::path::Path) -> bool {
        self.current_track()
            .and_then(|track| {
                track
                    .video_id()
                    .and_then(|video_id| self.media_cache.path_for(video_id))
            })
            .is_some_and(|cached| cached == path)
    }

    /// Unpins the media file pinned for the current track, if any.
    fn unpin_media(&mut self) {
        if let Some(path) = self.pinned_media.take() {
            self.media_cache.unpin(&path);
        }
    }

    /// Pins the current track's media file against cache eviction, replacing
    /// any previous pin. A file that is not a cache entry is simply tracked
    /// and unpinned later (a no-op for the cache).
    fn pin_media(&mut self, path: &std::path::Path) {
        self.unpin_media();
        self.media_cache.pin(path);
        self.pinned_media = Some(path.to_path_buf());
    }

    /// Puts the current track back at the front of the queue and returns to
    /// idle, dropping the temp file. Returns whether anything was put back.
    /// This is the shared core of `!prev` and of a room-side disconnect/move.
    fn displace_playback(&mut self) -> bool {
        match self.clear_playback() {
            Some(track) => {
                self.queue.requeue_front(track);
                true
            }
            None => false,
        }
    }

    /// Puts any playing or preparing track back at the front of the queue (a
    /// room-side disconnect or a channel move interrupted it) so it can be
    /// restarted on the next/current room. Returns whether anything was put
    /// back.
    fn suspend_playback(&mut self) -> bool {
        self.displace_playback()
    }

    /// Whether `join_id` is the current pending join.
    fn is_current_join(&self, join_id: u64) -> bool {
        self.pending.as_ref().is_some_and(|j| j.id == join_id)
    }

    /// Allocates the next pending join id and the next session id.
    fn next_join_id(&mut self) -> u64 {
        self.join_generation += 1;
        self.join_generation
    }

    /// Allocates the next live-session id.
    fn next_session_id(&mut self) -> u64 {
        self.session_generation += 1;
        self.session_generation
    }

    /// Whether `session_id` is the live session's id (a disconnect event from
    /// a replaced room carries an older id and must be ignored).
    fn is_current_session(&self, session_id: u64) -> bool {
        self.session
            .as_ref()
            .is_some_and(|session| session.id == session_id)
    }

    /// Applies the effective gain (the `!volume` setting, or the 💥 blast gain
    /// while a burst is active) to the current track's pump, if one is playing
    /// or paused. No-op when nothing is playing: the next track reads the
    /// effective gain when its control is created.
    fn apply_effective_volume(&mut self) {
        let percent = self.effective_volume_percent();
        match &self.playback {
            Playback::Playing(active) | Playback::Paused(active) => {
                active.control.set_volume_percent(percent);
            }
            Playback::Preparing(_) | Playback::Idle => {}
        }
    }

    /// The gain the pump should apply right now: the 💥 blast gain while a
    /// burst is active, otherwise the guild's `!volume` setting.
    fn effective_volume_percent(&self) -> u16 {
        effective_volume_percent(self.volume, self.blast)
    }

    /// Starts a 💥 burst if none is active. Returns whether it actually
    /// started: a second 💥 while already blasting changes nothing (the
    /// pre-burst level is the `!volume` setting, never re-snapshotted).
    fn start_blast(&mut self) -> bool {
        if self.blast {
            return false;
        }
        self.blast = true;
        self.apply_effective_volume();
        true
    }

    /// Ends a 💥 burst if one is active, restoring the guild's `!volume`
    /// setting as the effective gain. Returns whether a burst was ended.
    fn end_blast(&mut self) -> bool {
        if !self.blast {
            return false;
        }
        self.blast = false;
        self.apply_effective_volume();
        true
    }

    /// The `!leave` transition: drops the pending join and clears the queue,
    /// returning the pending join/play replies so the caller can signal that
    /// the join was cancelled. The live session (if any) is ended by the
    /// caller, because closing the LiveKit room is async.
    fn clear_for_leave(&mut self) -> (Option<oneshot::Sender<String>>, Option<PendingPlay>) {
        // Invalidate any in-flight track before the queue is dropped, so a
        // `TrackFinished` already queued behind this `!leave` is discarded
        // rather than advancing a session that no longer exists.
        self.clear_playback();
        // A lookup in flight belongs to the session that is ending: cancel it
        // (its held tracks die with the queue below).
        let _ = self.cancel_lookup(|_| "Join cancelled: left the voice channel.".to_string());
        self.pending = None;
        self.queue = GuildQueue::new();
        self.history.clear();
        // A recovery belongs to the session that is ending.
        self.source_recovery = None;
        // The now-playing message belongs to the session that is ending: the
        // caller deletes it and these slots start fresh. Its 💥 reactions go
        // with it, so any burst ends too (the volume setting itself is kept).
        self.notify_channel = None;
        self.now_playing_message = None;
        self.now_playing_rendered = NowPlayingShown::Nothing;
        self.blast = false;
        (self.pending_reply.take(), self.pending_play.take())
    }

    /// Builds the now-playing view from the current playback state. `None`
    /// when nothing is playing, paused, or loading (the idle view).
    fn now_playing_view(&self) -> Option<NowPlayingView> {
        let (track, paused_position_ms, loading) = match &self.playback {
            Playback::Idle => return None,
            Playback::Preparing(preparing) => (preparing.track.clone(), None, true),
            Playback::Playing(active) => (active.track.clone(), None, false),
            Playback::Paused(active) => (
                active.track.clone(),
                Some(active.control.position_ms()),
                false,
            ),
        };
        Some(NowPlayingView {
            track,
            paused: paused_position_ms.is_some(),
            loading,
            paused_position_ms,
            volume_percent: self.volume.percent(),
            blasting: self.blast,
            queue_depth: self.queue.pending().len(),
        })
    }

    /// The content the now-playing message should show right now: the track
    /// view while something is playing or loading, the idle card while the
    /// bot is connected with nothing to play, and `Nothing` (no message) when
    /// the bot is not connected or no channel is known.
    fn wanted_now_playing(&self) -> NowPlayingShown {
        if !self.is_live() || self.notify_channel.is_none() {
            return NowPlayingShown::Nothing;
        }
        match self.now_playing_view() {
            Some(view) => NowPlayingShown::Track(view),
            None => NowPlayingShown::Idle,
        }
    }
}

/// One guild's actor: owns that guild's [`GuildState`], its gateway/Lavalink/
/// LiveKit dependencies, and its own command loop. Slow network work in one
/// guild's actor never blocks another guild's actor.
struct GuildActor {
    /// The guild this actor serves.
    guild_id: Id<GuildMarker>,
    /// The shared gateway context (captured once, first wins).
    ctx: Arc<OnceLock<Context>>,
    /// The Lavalink client, if music is configured.
    lavalink: Option<LavalinkClient>,
    /// The shared Spotify id to YouTube id memo (see [`crate::voice::resolve`]).
    resolve_cache: ResolveCache,
    /// Resolves direct media stream URLs with yt-dlp.
    ytdlp: YtdlpResolver,
    /// How to pick the LiveKit endpoint/credential.
    livekit: LiveKitConnectConfig,
    /// The sender this guild's pump tasks report track-end through.
    tx: mpsc::UnboundedSender<GuildCommand>,
    /// This guild's session state.
    state: GuildState,
}

impl GuildActor {
    /// The gateway context, cloned out of the shared slot, if captured yet.
    fn ctx(&self) -> Option<Context> {
        self.ctx.get().cloned()
    }

    /// The actor loop: reacts to commands and voice events for its guild
    /// until the manager (and every sender) is gone.
    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<GuildCommand>) {
        while let Some(cmd) = rx.recv().await {
            match cmd {
                GuildCommand::Join(req) => self.handle_join(*req).await,
                GuildCommand::Leave(req) => self.handle_leave(req).await,
                GuildCommand::VoiceServerUpdate(event) => {
                    self.handle_voice_server_update(&event).await;
                    self.sync_now_playing().await;
                }
                GuildCommand::Play(req) => {
                    self.handle_play(PendingPlay::Query(req)).await;
                    self.sync_now_playing().await;
                }
                GuildCommand::PlayTracks(req) => {
                    self.handle_play(PendingPlay::Tracks(req)).await;
                    self.sync_now_playing().await;
                }
                GuildCommand::CurrentChannel { reply } => {
                    let _ = reply.send(self.state.session_channel());
                }
                GuildCommand::CurrentNowPlaying { reply } => {
                    let _ = reply.send(self.state.now_playing_message);
                }
                GuildCommand::Skip { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_skip(&prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Stop { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_stop(&prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Queue { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let _ = reply.send(self.handle_queue(&prefix));
                }
                GuildCommand::Pause { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_pause(&prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Resume { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_resume(&prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Restart { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_restart(&prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Prev { prefix, reply } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_prev(&prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::Volume {
                    request,
                    prefix,
                    reply,
                } => {
                    self.remember_prefix(&prefix);
                    let outcome = self.handle_volume(request, &prefix);
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::PumpReport { generation, report } => {
                    self.handle_pump_report(generation, report).await;
                    self.sync_now_playing().await;
                }
                GuildCommand::Prepared {
                    generation,
                    outcome,
                } => {
                    self.handle_prepared(generation, outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::LookupDone { generation, result } => {
                    self.handle_lookup_done(generation, result);
                    self.sync_now_playing().await;
                }
                GuildCommand::JoinTimeout { join_id } => self.handle_join_timeout(join_id),
                GuildCommand::RoomDisconnected { session_id, reason } => {
                    self.handle_room_disconnected(session_id, &reason);
                    self.sync_now_playing().await;
                }
                GuildCommand::ReactionControl {
                    message_id,
                    channel_id,
                    user_id,
                    reactor_channel,
                    emoji,
                    reply,
                } => {
                    let outcome = self.handle_reaction_control(
                        message_id,
                        channel_id,
                        user_id,
                        reactor_channel,
                        &emoji,
                    );
                    // Answer the reaction handler first so it can clear the
                    // user's tap without waiting on the now-playing edit.
                    let _ = reply.send(outcome);
                    self.sync_now_playing().await;
                }
                GuildCommand::BlastRemoved {
                    message_id,
                    channel_id,
                    user_id,
                    reactor_channel,
                    remaining,
                } => {
                    self.handle_blast_removed(
                        message_id,
                        channel_id,
                        user_id,
                        reactor_channel,
                        remaining,
                    );
                    self.sync_now_playing().await;
                }
            }
        }
    }

    /// Handles a join: sends op 4 and waits for the grant. The reply goes out
    /// when the session is live, when the join fails, or when a newer join
    /// replaces this one.
    async fn handle_join(&mut self, req: JoinRequest) {
        match self.begin_join(req.channel_id, &req.prefix).await {
            JoinStart::AlreadyThere => {
                let _ = req.reply.send(format!("Already in <#{}>.", req.channel_id));
            }
            JoinStart::Pending | JoinStart::Moving => self.state.pending_reply = Some(req.reply),
            JoinStart::Failed(msg) => {
                let _ = req.reply.send(msg);
            }
        }
    }

    /// Starts (or moves to) a voice join through the gateway op 4 path.
    async fn begin_join(&mut self, channel_id: Id<ChannelMarker>, prefix: &str) -> JoinStart {
        let Some(ctx) = self.ctx() else {
            return JoinStart::Failed(
                "Voice is not ready yet — try again in a moment.".to_string(),
            );
        };

        // If a session is already live in this guild, move it: the gateway
        // op 4 carries the connection id, and the grant that follows carries
        // the connection id the next move/leave must use.
        if let Some(session) = self.state.session.as_ref() {
            if session.channel_id == Some(channel_id) {
                return JoinStart::AlreadyThere;
            }
            // Moving: the gateway op 4 carries the session's current
            // connection id. The old room keeps playing until the new grant
            // arrives, which replaces it and refreshes the connection id.
            let connection_id = session.connection_id.clone();
            if let Err(err) =
                send_op4(&ctx, self.guild_id, Some(channel_id), Some(&connection_id)).await
            {
                return JoinStart::Failed(format!("Failed to move to the voice channel: {err}"));
            }
            if let Some(reply) = self.state.pending_reply.take() {
                let _ = reply.send("Superseded by a newer join request.".to_string());
            }
            let id = self.state.next_join_id();
            self.state.pending = Some(PendingJoin {
                id,
                channel_id,
                prefix: prefix.to_string(),
                connecting: false,
                moving: true,
            });
            self.arm_join_timeout(id);
            return JoinStart::Moving;
        }

        // A previous join may still be pending; drop its reply (it is replaced).
        if let Some(reply) = self.state.pending_reply.take() {
            let _ = reply.send("Superseded by a newer join request.".to_string());
        }
        if let Some(play) = self.state.pending_play.take() {
            play.send_reply("Superseded by a newer join request.".to_string());
        }

        // Send op 4: a channel with no connection ID opens a new connection.
        if let Err(err) = send_op4(&ctx, self.guild_id, Some(channel_id), None).await {
            return JoinStart::Failed(format!("Failed to join the voice channel: {err}"));
        }

        let id = self.state.next_join_id();
        self.state.pending = Some(PendingJoin {
            id,
            channel_id,
            prefix: prefix.to_string(),
            connecting: false,
            moving: false,
        });
        self.arm_join_timeout(id);
        JoinStart::Pending
    }

    /// Arms the expiry deadline for pending join `join_id`: when it fires the
    /// actor expires the join and answers its pending replies, so a lost
    /// `VOICE_SERVER_UPDATE` cannot wedge the guild.
    fn arm_join_timeout(&self, join_id: u64) {
        let tx = self.tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(JOIN_TIMEOUT).await;
            let _ = tx.send(GuildCommand::JoinTimeout { join_id });
        });
    }

    /// Expires the pending join `join_id` if it is still the current one.
    fn handle_join_timeout(&mut self, join_id: u64) {
        if !self.state.is_current_join(join_id) {
            return;
        }
        warn!(
            guild = %self.guild_id,
            "No VOICE_SERVER_UPDATE arrived for the pending join; expiring it"
        );
        let channel_id = self.state.pending.as_ref().map(|j| j.channel_id);
        let prefix = self
            .state
            .pending
            .as_ref()
            .map(|j| j.prefix.clone())
            .unwrap_or_default();
        self.state.pending = None;
        let message = match channel_id {
            Some(id) => {
                format!("The voice server did not respond for <#{id}>. Try again in a moment.")
            }
            None => "The voice server did not respond. Try again in a moment.".to_string(),
        };
        if let Some(reply) = self.state.pending_reply.take() {
            let _ = reply.send(message.clone());
        }
        if let Some(play) = self.state.pending_play.take() {
            play.send_reply(format!("{message} Run `{prefix}play <query>` again."));
        }
        // A `SourceClosed` recovery waiting on this grant has failed: post the
        // note so the user knows playback stopped and how to resume.
        if self.state.is_recovering() {
            warn!(
                guild = %self.guild_id,
                "The voice server did not answer the audio-source recovery rejoin; giving up"
            );
            self.fail_source_recovery();
        }
    }

    /// Handles a leave: stops playback, sends op 4 with the connection ID, and
    /// closes the room. Only this guild's session is affected.
    async fn handle_leave(&mut self, req: LeaveRequest) {
        if !self.state.is_live() && !self.state.is_joining() {
            let _ = req
                .reply
                .send("Not connected to voice in this server.".to_string());
            return;
        }

        let connection_id = self.state.session.as_ref().map(|s| s.connection_id.clone());
        if let Some(ctx) = self.ctx()
            && let Err(err) = send_op4(&ctx, self.guild_id, None, connection_id.as_deref()).await
        {
            warn!(
                %err,
                guild = %self.guild_id,
                "Failed to send the voice-state update when leaving"
            );
        }

        end_session(&mut self.state.session);
        // The session (and its now-playing message) ends here: remove the
        // message before the state that names it is cleared.
        self.delete_now_playing_message().await;
        let (reply, play) = self.state.clear_for_leave();
        if let Some(reply) = reply {
            let _ = reply.send("Join cancelled: left the voice channel.".to_string());
        }
        if let Some(play) = play {
            play.send_reply("Join cancelled: left the voice channel.".to_string());
        }
        let _ = req.reply.send("Left the voice channel.".to_string());
    }

    /// Notes the configured prefix from a command, so reaction-control replies
    /// and the idle card interpolate the right one after the first `!play`.
    fn remember_prefix(&mut self, prefix: &str) {
        if !prefix.is_empty() {
            self.state.prefix = prefix.to_string();
        }
    }

    /// Brings the now-playing message in line with the guild state: posts it
    /// the first time a track is known, edits it in place when what it shows
    /// changes, and deletes it when the session ends.
    ///
    /// Runs on the guild actor (the only owner of the message id and the
    /// rendered state), awaits one bounded HTTP call at a time, and is a cheap
    /// no-op when nothing changed. A changed state that arrives while the call
    /// is in flight is picked up by the next sync.
    async fn sync_now_playing(&mut self) {
        if !self.state.is_live() {
            // A session that is gone: remove whatever message is still posted.
            self.delete_now_playing_message().await;
            return;
        }
        let wanted = self.state.wanted_now_playing();
        if wanted == self.state.now_playing_rendered {
            return; // Nothing changed: no HTTP call.
        }
        // A message can only be posted where the `!play` came from when that
        // channel is known; without one there is nowhere to show it.
        let Some(channel_id) = self.state.notify_channel else {
            return;
        };
        let Some(ctx) = self.ctx() else {
            return;
        };
        let prefix = self.state.prefix.clone();
        match &wanted {
            NowPlayingShown::Nothing => {
                self.delete_now_playing_message().await;
            }
            NowPlayingShown::Idle | NowPlayingShown::Track(_) => {
                let Some(embed) = wanted.embed(&prefix) else {
                    return;
                };
                let mut rendered = false;
                if let Some(message) = self.state.now_playing_message {
                    match tokio::time::timeout(
                        NOTE_TIMEOUT,
                        now_playing::edit_now_playing(
                            &ctx,
                            message.channel_id,
                            message.message_id,
                            embed.clone(),
                        ),
                    )
                    .await
                    {
                        Ok(Ok(())) => rendered = true,
                        Ok(Err(err)) => {
                            // The edit definitely failed (the message was
                            // deleted, or the bot lost access): forget it so
                            // the fresh post below brings the card back.
                            debug!(
                                guild = %self.guild_id,
                                %err,
                                "Failed to edit the now-playing message; reposting it"
                            );
                            self.state.now_playing_message = None;
                        }
                        Err(_) => {
                            // A timeout is ambiguous (the edit may still have
                            // landed): keep the stored message and let the next
                            // sync retry the edit rather than risk a duplicate.
                            debug!(guild = %self.guild_id, "Timed out editing the now-playing message");
                            return;
                        }
                    }
                }
                if !rendered && self.state.now_playing_message.is_none() {
                    // Post once; the controls' reactions are added by the
                    // helper (best effort). A timeout leaves no message and
                    // the next sync posts again.
                    match tokio::time::timeout(
                        NOTE_TIMEOUT,
                        now_playing::post_now_playing(&ctx, channel_id, embed),
                    )
                    .await
                    {
                        Ok(Ok(message_id)) => {
                            self.state.now_playing_message = Some(NowPlayingMessage {
                                channel_id,
                                message_id,
                            });
                            rendered = true;
                            self.add_control_reactions(&ctx, channel_id, message_id);
                        }
                        Ok(Err(err)) => {
                            debug!(guild = %self.guild_id, %err, "Failed to post the now-playing message");
                            return;
                        }
                        Err(_) => {
                            debug!(guild = %self.guild_id, "Timed out posting the now-playing message");
                            return;
                        }
                    }
                }
                // Only a call that actually succeeded counts as rendered: a
                // failed post or edit must be retried by the next sync.
                if rendered {
                    self.state.now_playing_rendered = wanted;
                }
            }
        }
    }

    /// Picks the reaction control action: when the reaction is on the guild's
    /// current now-playing message, the emoji is a control (or a hidden
    /// easter egg, like 💥), and the reactor is in the bot's live voice channel
    /// ([`same_voice_channel`]), performs the same action as the equivalent
    /// prefix command (through the same handler functions, so `!pause` and ⏯
    /// cannot drift apart) and reports `Handled` so the reaction handler clears
    /// the user's reaction.
    ///
    /// `user_id` carries the reactor's id (logged only; the presence rule has
    /// no admin or permission bypass). A reactor outside the bot's channel is
    /// ignored: `Ignored`, so the reaction is left in place.
    fn handle_reaction_control(
        &mut self,
        message_id: Id<MessageMarker>,
        channel_id: Id<ChannelMarker>,
        user_id: Id<UserMarker>,
        reactor_channel: Option<Id<ChannelMarker>>,
        emoji: &Emoji,
    ) -> ReactionOutcome {
        let Some(action) = control_action_for(
            self.state.now_playing_message,
            message_id,
            channel_id,
            emoji,
        ) else {
            return ReactionOutcome::Ignored;
        };
        // The voice-presence gate: the reactor must be in the bot's live voice
        // channel. A reaction from elsewhere is ignored silently (no reply, and
        // the reaction is not cleared).
        if !same_voice_channel(reactor_channel, self.state.session_channel()) {
            debug!(
                guild = %self.guild_id,
                %user_id,
                ?reactor_channel,
                bot_channel = ?self.state.session_channel(),
                "Ignored a now-playing reaction from outside the bot's voice channel"
            );
            return ReactionOutcome::Ignored;
        }
        let prefix = self.state.prefix.clone();
        // A pause control toggles: pause when playing, resume when paused.
        let reply = match action {
            ControlAction::PauseResume => {
                if self.state.playback.is_paused() {
                    self.handle_resume(&prefix)
                } else {
                    self.handle_pause(&prefix)
                }
            }
            ControlAction::Skip => self.handle_skip(&prefix),
            ControlAction::Prev => self.handle_prev(&prefix),
            ControlAction::Restart => self.handle_restart(&prefix),
            ControlAction::Shuffle => self.handle_shuffle(&prefix),
            ControlAction::Stop => self.handle_stop(&prefix),
            // Easter egg (💥): crank the gain to the blast level, far above the
            // `!volume` cap, so the audio distorts. The guild's `!volume`
            // setting is untouched, so removing the last 💥 restores it. The
            // reaction stays in place (`HandledKept`) because the burst lasts
            // as long as the reaction is on the message.
            ControlAction::Blast => {
                let started = self.state.start_blast();
                debug!(
                    guild = %self.guild_id,
                    %user_id,
                    started,
                    volume = self.state.effective_volume_percent(),
                    "💥 Volume blasted to the maximum"
                );
                format!("Volume cranked to {BLAST_VOLUME_PERCENT}%")
            }
        };
        debug!(
            guild = %self.guild_id,
            %user_id,
            ?action,
            %reply,
            "Now-playing reaction control acted"
        );
        if action == ControlAction::Blast {
            ReactionOutcome::HandledKept
        } else {
            ReactionOutcome::Handled
        }
    }

    /// Handles a 💥 reaction being removed from a message: when it was on the
    /// guild's current now-playing message, the remover is in the bot's voice
    /// channel ([`same_voice_channel`]), and none remain, the burst ends and
    /// the guild's `!volume` setting is restored. Anything else is ignored.
    fn handle_blast_removed(
        &mut self,
        message_id: Id<MessageMarker>,
        channel_id: Id<ChannelMarker>,
        user_id: Id<UserMarker>,
        reactor_channel: Option<Id<ChannelMarker>>,
        remaining: u32,
    ) {
        let Some(current) = self.state.now_playing_message else {
            return;
        };
        if current.message_id != message_id || current.channel_id != channel_id {
            return;
        }
        if !same_voice_channel(reactor_channel, self.state.session_channel()) {
            debug!(
                guild = %self.guild_id,
                %user_id,
                ?reactor_channel,
                bot_channel = ?self.state.session_channel(),
                "Ignored a 💥 reaction removal from outside the bot's voice channel"
            );
            return;
        }
        if !blast_ends(remaining) {
            return;
        }
        if self.state.end_blast() {
            debug!(
                guild = %self.guild_id,
                %user_id,
                volume = self.state.effective_volume_percent(),
                "The last 💥 was removed; volume restored"
            );
        }
    }

    /// Adds the control reactions to a freshly posted now-playing message,
    /// best effort: a failed add only means one control is missing. The
    /// message id is already stored, so a failure here never orphans the
    /// message.
    ///
    /// The adds run one after another, in [`now_playing::CONTROL_EMOJIS`]
    /// order, inside a detached task under one overall [`NOTE_TIMEOUT`]
    /// budget. Sequential adds make the reaction order deterministic (a
    /// concurrent set let five racing calls land in arbitrary order), while
    /// the detached task still keeps posting the card from holding the guild
    /// actor for five serial round-trips. Dropping the timeout's future
    /// cancels the remaining adds, so a stuck HTTP call cannot leak a task.
    fn add_control_reactions(
        &self,
        ctx: &Context,
        channel_id: Id<ChannelMarker>,
        message_id: Id<MessageMarker>,
    ) {
        let guild_id = self.guild_id;
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let adds = async {
                for emoji in now_playing::CONTROL_EMOJIS {
                    now_playing::add_control_reaction(&ctx, channel_id, message_id, emoji).await;
                }
            };
            if tokio::time::timeout(NOTE_TIMEOUT, adds).await.is_err() {
                debug!(guild = %guild_id, "Timed out adding the now-playing control reactions");
            }
        });
    }

    /// Deletes the guild's now-playing message, if one is posted, and forgets
    /// it. Used when the session ends (`!leave`, a room disconnect); a failure
    /// is only logged, since the message may already be gone.
    async fn delete_now_playing_message(&mut self) {
        let Some(message) = self.state.now_playing_message.take() else {
            self.state.now_playing_rendered = NowPlayingShown::Nothing;
            return;
        };
        self.state.now_playing_rendered = NowPlayingShown::Nothing;
        let Some(ctx) = self.ctx() else {
            return;
        };
        let _ = tokio::time::timeout(NOTE_TIMEOUT, now_playing::delete_now_playing(&ctx, message))
            .await;
    }

    /// Handles a `VOICE_SERVER_UPDATE` for this guild: if a join is pending,
    /// connects to LiveKit, starts the silence, and replies to the join.
    async fn handle_voice_server_update(&mut self, event: &VoiceServerUpdate) {
        // Only act on grants for this guild; the manager routes by guild id,
        // so this is a defensive check.
        if event.guild_id != Some(self.guild_id) {
            debug!(
                guild = %self.guild_id,
                "VOICE_SERVER_UPDATE for another guild; ignoring."
            );
            return;
        }
        let Some(pending) = self.state.pending.as_ref() else {
            debug!(
                guild = %self.guild_id,
                "VOICE_SERVER_UPDATE with no pending join; ignoring."
            );
            return;
        };
        if pending.connecting {
            return; // Already connecting.
        }

        // Mark connecting before the await so a duplicate grant is ignored.
        if let Some(pending) = self.state.pending.as_mut() {
            pending.connecting = true;
        }

        // A missing context here means the gateway connection is gone; the
        // LiveKit connect below does not need it (the grant carries everything).
        if self.ctx.get().is_none() {
            if let Some(reply) = self.state.pending_reply.take() {
                let _ = reply.send("Voice is not ready yet — try again in a moment.".to_string());
            }
            if let Some(play) = self.state.pending_play.take() {
                play.send_reply("Voice is not ready yet — try again in a moment.".to_string());
            }
            self.state.pending = None;
            return;
        }

        match connect_room(event, &self.livekit).await {
            Ok(live) => {
                let pending = self.state.pending.take();
                let channel_id = pending.as_ref().map(|p| p.channel_id);
                let prefix = pending
                    .as_ref()
                    .map(|p| p.prefix.clone())
                    .unwrap_or_default();
                let moving = pending.as_ref().is_some_and(|p| p.moving);
                let reply = self.state.pending_reply.take();
                let play = self.state.pending_play.take();

                // Replace any previous session: the grant is authoritative
                // for the connection id and the room. If a track was playing
                // or preparing, suspend it so it can be restarted on the new
                // room instead of being silently lost.
                let mut previous = self.state.session.take();
                end_session(&mut previous);
                let suspended = self.state.suspend_playback();

                // The session is live but nothing is queued: publish silence
                // until `!play` replaces it with music.
                let pump = tokio::spawn(silence_pump(live.source.clone()));
                let session_id = self.state.next_session_id();
                self.state.session = Some(ActiveSession {
                    id: session_id,
                    connection_id: live.connection_id,
                    channel_id,
                    room: live.room,
                    source: live.source,
                    pump,
                });
                // Watch the room's own events so a room-side disconnect (a
                // kick, a server shutdown) is noticed instead of leaving the
                // guild thinking it is still live.
                tokio::spawn(watch_room(session_id, live.events, self.tx.clone()));

                if let Some(reply) = reply {
                    let _ = reply.send(match (channel_id, moving) {
                        (Some(id), true) => format!("Moved to <#{id}>."),
                        (Some(id), false) => format!(
                            "Joined <#{id}>. Use `{prefix}play <query>` to start music, `{prefix}leave` to disconnect."
                        ),
                        (None, _) => {
                            format!(
                                "Joined the voice channel. Use `{prefix}play <query>` to start music."
                            )
                        }
                    });
                }
                // A `!play` that triggered the auto-join runs now; its reply is
                // the one the user is waiting for. Otherwise, resume any track
                // that a move interrupted.
                if let Some(play) = play {
                    // A move with a pending `!play`: any pending queue (which
                    // `suspend_playback` prepended the interrupted track to) is
                    // held aside so the requested track starts immediately; the
                    // held tracks follow it once the play has resolved.
                    let held = self.state.queue.drain_pending();
                    self.do_pending_play(play).await;
                    if !held.is_empty() {
                        if let Some(lookup) = self.state.lookup.as_mut() {
                            // The query is resolved off the actor: the held
                            // tracks are put back behind it when it finishes.
                            lookup.held = held;
                        } else {
                            // If the requested play produced nothing (a failed
                            // lookup), the held queue must not sit idle: start it.
                            let started = !self.state.playback.is_idle();
                            self.state.queue.push(held);
                            if !started {
                                let _ = self.kick_start();
                            }
                        }
                    }
                } else if suspended || self.state.can_resume_queue() {
                    // Resume playback: a track that a move interrupted (it was
                    // suspended above), or a queue kept across a room-side
                    // disconnect that a fresh grant (`!join` after the drop)
                    // should continue. `kick_start` is a no-op with an empty
                    // queue, so this only ever restarts pending work.
                    let _ = self.kick_start();
                }
            }
            Err(err) => {
                warn!(
                    %err,
                    guild = %self.guild_id,
                    "Failed to connect to the voice server"
                );
                let reply = self.state.pending_reply.take();
                let play = self.state.pending_play.take();
                self.state.pending = None;
                end_session(&mut self.state.session);
                // The room the track was on is gone: put any playing or
                // preparing track back at the front of the queue so the next
                // start retries it (the success arm and the room-disconnect
                // path do the same), instead of leaving it "playing" with
                // nowhere to go and `!skip`/`!stop` reporting "not connected".
                self.state.suspend_playback();
                if let Some(reply) = reply {
                    let _ = reply.send(format!("Failed to connect to the voice server: {err}"));
                }
                if let Some(play) = play {
                    play.send_reply(format!("Failed to connect to the voice server: {err}"));
                }
                if self.state.is_recovering() {
                    self.fail_source_recovery();
                }
            }
        }
    }

    /// Handles `!play` / `!playlist play`: joins the author's voice channel if
    /// the bot is not connected there, then queues the tracks and starts
    /// playback if nothing is playing. Both request kinds share this
    /// join/move/supersede plumbing; only the queueing step differs
    /// ([`Self::do_play`] resolves a query through Lavalink,
    /// [`Self::do_play_tracks`] uses the saved playlist's tracks as-is).
    async fn handle_play(&mut self, req: PendingPlay) {
        // Remember where this request came from: the now-playing message is
        // posted (and edited) in that channel.
        if let Some(channel) = req.notify_channel() {
            self.state.notify_channel = Some(channel);
        }
        let prefix = req.prefix().to_string();
        if !prefix.is_empty() {
            self.state.prefix = prefix.clone();
        }
        if self.state.is_live() {
            // Connected, but the caller is in a different voice channel: move
            // the bot to the caller's channel, then play there (the play runs
            // when the move's grant arrives).
            if let Some(author_channel) = req.author_channel()
                && self.state.session.as_ref().and_then(|s| s.channel_id) != Some(author_channel)
            {
                match self.begin_join(author_channel, &prefix).await {
                    JoinStart::AlreadyThere => {
                        // Already in the caller's channel (raced with a move):
                        // there is no grant coming, so play now.
                        self.do_pending_play(req).await;
                        return;
                    }
                    JoinStart::Failed(msg) => {
                        req.send_reply(msg);
                        return;
                    }
                    JoinStart::Pending | JoinStart::Moving => {}
                }
                if let Some(previous) = self.state.pending_play.replace(req) {
                    let previous_prefix = previous.prefix().to_string();
                    previous.send_reply(format!(
                        "Superseded by a newer play request; please run `{previous_prefix}play <query>` again in a moment."
                    ));
                }
                // A lookup still in flight is superseded by this newer play
                // too: a play parked behind the move must not land behind an
                // older lookup's tracks.
                self.state.supersede_lookup();
                return;
            }
            self.do_pending_play(req).await;
            return;
        }

        // Reuse a join that is already in flight for this guild: the play
        // request runs as soon as the grant arrives.
        if !self.state.is_joining() {
            let Some(channel_id) = req.author_channel() else {
                req.send_reply(format!(
                    "Not connected to voice. Join a voice channel first, or name one: \
                     `{prefix}join <#channel>`."
                ));
                return;
            };
            match self.begin_join(channel_id, &prefix).await {
                JoinStart::Failed(msg) => {
                    req.send_reply(msg);
                    return;
                }
                JoinStart::AlreadyThere => {
                    // Already in that channel: no join is pending, so play now.
                    self.do_pending_play(req).await;
                    return;
                }
                JoinStart::Pending | JoinStart::Moving => {}
            }
        }
        if let Some(previous) = self.state.pending_play.replace(req) {
            let previous_prefix = previous.prefix().to_string();
            previous.send_reply(format!(
                "Superseded by a newer play request; please run `{previous_prefix}play <query>` again in a moment."
            ));
        }
        // A lookup still in flight is superseded by this parked play too.
        self.state.supersede_lookup();
    }

    /// Runs a play request once the guild has a live session: a query spawns
    /// the Lavalink lookup task off the actor, a saved playlist's tracks are
    /// queued as-is.
    async fn do_pending_play(&mut self, req: PendingPlay) {
        match req {
            PendingPlay::Query(req) => self.do_play(req).await,
            PendingPlay::Tracks(req) => self.do_play_tracks(req).await,
        }
    }

    /// Starts the `!play` lookup for `req` in its own task and returns
    /// immediately: the actor stays free to answer `!skip`/`!stop`/`!leave`
    /// while Lavalink resolves the query. Spotify tracks come back unmatched and
    /// are searched lazily when they play, so this never searches. The resolved
    /// tracks (or the error message) come back as
    /// [`GuildCommand::LookupDone`] and are applied by [`Self::handle_lookup_done`],
    /// which also answers `req.reply`. Requires a live session in this guild.
    async fn do_play(&mut self, req: MusicRequest) {
        let Some(lavalink) = self.lavalink.clone() else {
            let _ = req
                .reply
                .send("Music is not configured on this bot.".to_string());
            return;
        };

        if !self.state.is_live() {
            let _ = req.reply.send(format!(
                "Not connected to voice. Join a voice channel first, or name one: \
                 `{}join <#channel>`.",
                req.prefix
            ));
            return;
        }

        // A second `!play` supersedes a lookup still in flight: abort it and
        // answer its handler now so it is not left waiting on a stale result.
        // Any tracks a channel move held aside for it stay in the queue.
        self.state.supersede_lookup();

        let generation = self.state.next_lookup_generation();
        let tx = self.tx.clone();
        let query = req.query.clone();
        let requester = req.requester.clone();
        let handle = tokio::spawn(async move {
            let result = resolve_query(&lavalink, &query, requester.as_deref()).await;
            let _ = tx.send(GuildCommand::LookupDone { generation, result });
        });
        self.state.lookup = Some(Lookup {
            generation,
            prefix: req.prefix,
            reply: req.reply,
            held: Vec::new(),
            abort: handle.abort_handle(),
        });
    }

    /// Applies the result of a `!play` lookup task. A result whose generation
    /// is not the in-flight lookup's is discarded (the lookup was cancelled by
    /// `!skip`/`!stop`/`!leave` or superseded by a newer `!play`), as is one
    /// that arrives after the session ended. A live result queues its tracks,
    /// starts playback when idle, and answers the waiting `!play` handler.
    fn handle_lookup_done(
        &mut self,
        generation: u64,
        result: std::result::Result<LookupTracks, String>,
    ) {
        if !self.state.is_current_lookup(generation) {
            debug!(
                guild = %self.guild_id,
                "Discarding a stale lookup result (generation {generation})."
            );
            return;
        }
        let Some(lookup) = self.state.lookup.take() else {
            return;
        };

        let reply = match result {
            Ok(resolved) => {
                if !self.state.is_live() {
                    self.release_held(lookup.held);
                    "Not connected to voice in this server.".to_string()
                } else {
                    let reply = self.queue_tracks_and_reply(
                        resolved.tracks,
                        &resolved.notes,
                        resolved.playlist.as_deref(),
                    );
                    // The tracks a channel move held aside follow the requested
                    // one (the queue was drained so the requested track starts
                    // immediately); if the lookup produced nothing to start,
                    // the held queue must not sit idle.
                    self.release_held(lookup.held);
                    reply
                }
            }
            Err(message) => {
                // A failed lookup still releases the held queue so it does not
                // sit idle with nowhere to go.
                self.release_held(lookup.held);
                message
            }
        };
        let _ = lookup.reply.send(reply);
    }

    /// Puts tracks a channel move held aside back into the queue when a lookup
    /// finishes, starting them when nothing else is playing or being prepared
    /// (the requested play produced nothing to start). A no-op for an empty
    /// `held`.
    fn release_held(&mut self, held: Vec<QueuedTrack>) {
        if held.is_empty() {
            return;
        }
        let started = !self.state.playback.is_idle();
        self.state.queue.push(held);
        if !started {
            let _ = self.kick_start();
        }
    }

    /// Queues a saved playlist's tracks (`!playlist play <name>`): the same
    /// queue-and-start path as a `!play` result, without the Lavalink lookup.
    /// The identifiers were resolved and stored when the playlist was saved;
    /// the prepare task resolves each one with yt-dlp when it starts.
    async fn do_play_tracks(&mut self, req: PlayTracksRequest) {
        if !self.state.is_live() {
            let _ = req.reply.send(format!(
                "Not connected to voice. Join a voice channel first, or name one: \
                 `{}join <#channel>`.",
                req.prefix
            ));
            return;
        }

        let requester = req.requester.clone();
        let tracks: Vec<QueuedTrack> = req
            .tracks
            .into_iter()
            .map(|track| QueuedTrack {
                requester: requester.clone(),
                ..track
            })
            .collect();
        if tracks.is_empty() {
            let _ = req
                .reply
                .send(format!("The playlist `{}` is empty.", req.playlist_name));
            return;
        }

        let reply_msg = self.queue_tracks_and_reply(tracks, "", None);
        let _ = req.reply.send(reply_msg);
    }

    /// Pushes `tracks` into this guild's queue and builds the reply: starts
    /// playback immediately when nothing is playing or being prepared,
    /// otherwise queues behind the current track. `extra_notes` is appended to
    /// the reply (the `!play` decode notes); `playlist` names the playlist the
    /// tracks came from (the `!play <playlist URL>` case), which prefixes the
    /// reply with the queued count. Returns the reply text; the caller answers
    /// the waiting command handler.
    fn queue_tracks_and_reply(
        &mut self,
        tracks: Vec<QueuedTrack>,
        extra_notes: &str,
        playlist: Option<&str>,
    ) -> String {
        // If nothing is playing or being prepared, start the first track now;
        // otherwise everything queues behind the current track.
        let idle = self.state.playback.is_idle();
        if idle {
            let loaded = tracks.len();
            let dropped = self.state.queue.push(tracks).dropped;
            let playlist_prefix = playlist
                .map(|name| playlist_reply_prefix(loaded - dropped, name))
                .unwrap_or_default();
            match self.kick_start() {
                Some(track) => {
                    let extra = if self.state.queue.pending().is_empty() {
                        String::new()
                    } else {
                        format!(" (+{} more queued)", self.state.queue.pending().len())
                    };
                    format!(
                        "{playlist_prefix}Starting: {} (`{}`){extra}{}{extra_notes}",
                        track_byline(&track.title, &track.author),
                        format_duration(track.duration_ms),
                        full_queue_note(dropped),
                    )
                }
                None => {
                    self.play_idle_silence();
                    format!(
                        "{playlist_prefix}Failed to start playback: no playable tracks{}{extra_notes}",
                        full_queue_note(dropped)
                    )
                }
            }
        } else {
            let first = tracks[0].clone();
            let extra = tracks.len() - 1;
            let outcome = self.state.queue.push(tracks);
            if outcome.accepted == 0 {
                format!(
                    "The queue is full ({} tracks); nothing was added.",
                    self.state.queue.pending().len()
                )
            } else if let Some(name) = playlist {
                // A playlist reply states the queued count and the name; the
                // per-track byline would just repeat it.
                format!(
                    "{}{}{extra_notes}",
                    playlist_reply_prefix(outcome.accepted, name),
                    full_queue_note(outcome.dropped)
                )
            } else {
                format!(
                    "{}{}{extra_notes}",
                    match extra {
                        0 => format!("Queued: {}.", track_byline(&first.title, &first.author)),
                        n => format!(
                            "Queued {} and {n} more track{}.",
                            track_byline(&first.title, &first.author),
                            if n == 1 { "" } else { "s" }
                        ),
                    },
                    full_queue_note(outcome.dropped)
                )
            }
        }
    }

    /// Handles `!skip`: aborts whatever is playing or being prepared and
    /// starts the next queued track. The reply names the track whose prepare
    /// was just launched; if the queue is empty the silence takes over. When
    /// nothing is playing but tracks are pending (a failed start no longer
    /// pins a track as current), it starts the front of the queue.
    fn handle_skip(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        // A lookup still in flight has not queued anything yet: cancel it so a
        // slow play request cannot land behind this skip. The skip itself
        // never waits for the lookup.
        let cancelled_lookup = self
            .state
            .cancel_lookup(|_| "The pending play request was cancelled by a skip.".to_string());
        let skipped_title = self.state.current_track().map(|t| t.title.clone());
        if skipped_title.is_none() && self.state.queue.pending().is_empty() {
            if cancelled_lookup {
                return format!(
                    "Cancelled the pending play request. Start something with `{prefix}play <query>`."
                );
            }
            return format!(
                "Nothing is playing. Start something with `{prefix}play <query>`, or `{prefix}leave` to disconnect."
            );
        };

        // A skipped track that had actually started was played (partly), so
        // remember it for `!prev`. A track still being prepared never played,
        // so a skip during a fresh prepare records nothing.
        if let Some(started) = self.state.playback.started_track().cloned() {
            self.state.history.record(started);
        }
        // Abort the prepare or the pump and drop the temp file, and bump the
        // generation so a notification already queued behind this `!skip` is
        // discarded.
        self.state.clear_playback();
        // A user-initiated skip earns a fresh `SourceClosed` recovery bound.
        self.state.reset_source_recovery();
        if let Some(session) = self.state.session.as_mut() {
            session.source.clear_buffer();
        }

        let started = self.kick_start();
        match (skipped_title, started) {
            (Some(skipped), Some(track)) => format!(
                "Skipped **{skipped}**. Starting: {}.",
                track_byline(&track.title, &track.author)
            ),
            (Some(skipped), None) => {
                self.play_idle_silence();
                format!("Skipped **{skipped}**. The queue is empty.")
            }
            (None, Some(track)) => {
                format!("Starting: {}.", track_byline(&track.title, &track.author))
            }
            (None, None) => {
                self.play_idle_silence();
                "Nothing is queued to start.".to_string()
            }
        }
    }

    /// Handles `!stop`: stops playback and clears the queue; the session stays
    /// live (in the voice channel) until `!leave`.
    fn handle_stop(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        let cancelled_lookup = self
            .state
            .cancel_lookup(|_| "The pending play request was cancelled by a stop.".to_string());
        if self.state.playback.is_idle() && self.state.queue.is_empty() {
            if cancelled_lookup {
                return format!(
                    "Cancelled the pending play request. Start something with `{prefix}play <query>`."
                );
            }
            return format!(
                "Nothing is playing. Start something with `{prefix}play <query>`, or `{prefix}leave` to disconnect."
            );
        }

        let mut dropped = self.state.queue.clear();
        if self.state.clear_playback().is_some() {
            dropped += 1;
        }
        // A user-initiated stop clears the recovery bound along with the queue.
        self.state.reset_source_recovery();
        // The history is kept so `!prev` still works.
        self.play_idle_silence();
        let where_is_bot = self
            .state
            .session
            .as_ref()
            .and_then(|session| session.channel_id)
            .map_or_else(
                || "Still connected".to_string(),
                |channel_id| format!("Still in <#{channel_id}>"),
            );
        format!(
            "Stopped and cleared {dropped} track{}. {where_is_bot} — `{prefix}leave` to disconnect.",
            if dropped == 1 { "" } else { "s" }
        )
    }

    /// Handles `!queue`: lists the current track and the queue.
    fn handle_queue(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        if self.state.playback.is_idle() && self.state.queue.is_empty() {
            return format!("The queue is empty. Use `{prefix}play <query>` to add tracks.");
        }

        let mut lines = Vec::new();
        match &self.state.playback {
            Playback::Idle => {}
            Playback::Preparing(preparing) => lines.push(format!(
                "Preparing: {} (`{}`)",
                track_byline(&preparing.track.title, &preparing.track.author),
                format_duration(preparing.track.duration_ms)
            )),
            Playback::Playing(active) => lines.push(format!(
                "Now playing: {} (`{}`)",
                track_byline(&active.track.title, &active.track.author),
                format_duration(active.track.duration_ms)
            )),
            Playback::Paused(active) => lines.push(format!(
                "Paused: {} (`{}`) at `{}`",
                track_byline(&active.track.title, &active.track.author),
                format_duration(active.track.duration_ms),
                format_duration(active.control.position_ms())
            )),
        }
        for (index, track) in self.state.queue.pending().iter().enumerate() {
            lines.push(format!(
                "{}. {} (`{}`)",
                index + 1,
                track_byline(&track.title, &track.author),
                format_duration(track.duration_ms)
            ));
        }
        truncate_queue_lines(&lines)
    }

    /// Handles `!pause`: flips the pump's pause flag. The decoder and its temp
    /// file stay alive, the pump publishes silence instead of audio, and the
    /// position is frozen where it stopped; resuming continues from the same
    /// file at the same position with no re-download or re-decode.
    fn handle_pause(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        let previous = std::mem::replace(&mut self.state.playback, Playback::Idle);
        match previous {
            Playback::Paused(active) => {
                self.state.playback = Playback::Paused(active);
                "Playback is already paused.".to_string()
            }
            Playback::Preparing(preparing) => {
                self.state.playback = Playback::Preparing(preparing);
                "Nothing is playing yet — the track is still being prepared.".to_string()
            }
            Playback::Idle => {
                format!("Nothing is playing. Start something with `{prefix}play <query>`.")
            }
            Playback::Playing(active) => {
                active.control.set_paused(true);
                let position_ms = active.control.position_ms();
                let title = active.track.title.clone();
                self.state.playback = Playback::Paused(active);
                format!(
                    "Paused **{}** at `{}` ({}% volume). Use `{prefix}resume` to continue.",
                    escape_markdown(&title),
                    format_duration(position_ms),
                    self.state.volume.percent()
                )
            }
        }
    }

    /// Handles `!resume`: clears the pump's pause flag. The same decoder and
    /// temp file continue from the exact frame where they stopped; no media is
    /// fetched or decoded again.
    fn handle_resume(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        let previous = std::mem::replace(&mut self.state.playback, Playback::Idle);
        match previous {
            Playback::Paused(active) => {
                active.control.set_paused(false);
                let position_ms = active.control.position_ms();
                let title = active.track.title.clone();
                self.state.playback = Playback::Playing(active);
                format!(
                    "Resuming **{}** from `{}` ({}% volume).",
                    escape_markdown(&title),
                    format_duration(position_ms),
                    self.state.volume.percent()
                )
            }
            Playback::Preparing(preparing) => {
                self.state.playback = Playback::Preparing(preparing);
                "Playback is not paused — the track is still being prepared.".to_string()
            }
            Playback::Playing(active) => {
                self.state.playback = Playback::Playing(active);
                "Playback is not paused.".to_string()
            }
            Playback::Idle => {
                format!("Nothing is paused. Start something with `{prefix}play <query>`.")
            }
        }
    }

    /// Handles the shuffle control: shuffles the pending queue in place.
    ///
    /// The current track is not part of the queue (it lives in the playback
    /// state), so only the tracks waiting behind it are reordered: a shuffle
    /// never interrupts what is playing. Fewer than two pending tracks is
    /// nothing to reorder, and the reply says so instead of pretending a
    /// one-track queue was shuffled.
    fn handle_shuffle(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        let shuffled = self.state.queue.shuffle();
        if shuffled == 0 {
            return if self.state.queue.is_empty() {
                format!(
                    "Nothing to shuffle — the queue is empty. Add tracks with `{prefix}play <query>`."
                )
            } else {
                "Nothing to shuffle — only one track is queued.".to_string()
            };
        }
        format!("Shuffled {shuffled} queued tracks.")
    }

    /// Handles `!restart`: replays the current track from 0:00 by re-decoding
    /// the same temp file (no re-download). A track that is still being
    /// prepared has no file yet, so it restarts from the beginning of its
    /// fetch instead.
    fn handle_restart(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        // A user-initiated restart earns a fresh `SourceClosed` recovery bound.
        self.state.reset_source_recovery();
        let previous = std::mem::replace(&mut self.state.playback, Playback::Idle);
        let was_paused = matches!(previous, Playback::Paused(_));
        match previous {
            Playback::Idle => {
                format!("Nothing is playing. Start something with `{prefix}play <query>`.")
            }
            Playback::Preparing(preparing) => {
                // No media yet: cancel the fetch and start the same track over
                // from the beginning.
                preparing.abort.abort();
                self.state.next_generation();
                let track = preparing.track;
                self.launch_prepare(track.clone(), self.state.current_spec(0));
                format!(
                    "Restarting {} from the beginning.",
                    track_byline(&track.title, &track.author)
                )
            }
            Playback::Playing(active) | Playback::Paused(active) => {
                // A streamed track cannot be rewound in place: its temp file is
                // only a prefix of the body. Drop it and re-prepare from byte 0
                // (a fresh stream and temp file), which is the simple correct
                // restart for a stream.
                if let MediaSource::Stream(_) = &active.media {
                    let track = active.track.clone();
                    active.pump.abort();
                    drop(active);
                    self.launch_prepare(track.clone(), self.state.current_spec(0));
                    return format!(
                        "Restarting {} from the beginning.",
                        track_byline(&track.title, &track.author)
                    );
                }
                // A complete file: re-decode the same file from 0:00, keeping
                // the file and the current volume; the pump is replaced in
                // place.
                let Some(source) = self.state.session.as_ref().map(|s| s.source.clone()) else {
                    self.state.playback = if was_paused {
                        Playback::Paused(active)
                    } else {
                        Playback::Playing(active)
                    };
                    return "Not connected to voice in this server.".to_string();
                };
                active.pump.abort();
                active.control.restart();
                active.control.set_paused(false);
                let generation = self.state.next_generation();
                let spec = self.state.current_spec(0);
                let pump = spawn_music_pump(
                    source,
                    self.guild_id,
                    generation,
                    active.track.clone(),
                    active.media.path().to_path_buf(),
                    spec,
                    Arc::clone(&active.control),
                    self.tx.clone(),
                );
                let track = active.track.clone();
                self.state.playback = Playback::Playing(ActiveTrack {
                    generation,
                    pump,
                    retried: false,
                    ..active
                });
                format!(
                    "Restarting {} from the beginning.",
                    track_byline(&track.title, &track.author)
                )
            }
        }
    }

    /// Handles `!prev`: replays the most recently finished track from 0:00.
    /// Anything playing or being prepared is put back at the front of the
    /// queue so it follows the replayed track instead of being lost.
    fn handle_prev(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        let Some(previous) = self.state.history.pop() else {
            return format!(
                "There is no previous track to replay. Tracks are remembered as they finish; \
                 start something with `{prefix}play <query>`."
            );
        };
        // Abort the in-flight prepare or pump and drop its temp file, then keep
        // the interrupted track behind the replayed one.
        self.state.displace_playback();
        // A user-initiated replay earns a fresh `SourceClosed` recovery bound.
        self.state.reset_source_recovery();
        let spec = self.state.current_spec(0);
        self.launch_prepare(previous.clone(), spec);
        format!(
            "Replaying: {} (`{}`).",
            track_byline(&previous.title, &previous.author),
            format_duration(previous.duration_ms)
        )
    }

    /// Handles `!volume [0-200]`: shows or sets this guild's playback volume.
    /// A change is applied to the playing or paused track immediately by
    /// updating the gain the pump applies to each decoded sample; no decoder
    /// is restarted and no media is fetched. When nothing is playing it
    /// applies to the next track.
    fn handle_volume(&mut self, request: VolumeRequest, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        match request {
            VolumeRequest::Show => format!(
                "Volume is {}%. Use `{prefix}volume <0-200>` to change it.",
                self.state.volume.percent()
            ),
            VolumeRequest::Set { percent, clamped } => {
                let volume = GuildVolume::clamped(percent);
                let clamped_note = if clamped { " (maximum is 200%)" } else { "" };
                // A manual `!volume` ends any active 💥 burst: the user's
                // explicit choice wins, and the burst is cleared so the new
                // setting is what plays (removing a 💥 later cannot restore
                // an older level over it).
                let was_blasting = std::mem::replace(&mut self.state.blast, false);
                let changed = volume != self.state.volume;
                self.state.volume = volume;
                if !changed && !was_blasting {
                    return format!(
                        "Volume is already {}%{clamped_note}. Use `{prefix}volume <0-200>` to change it.",
                        volume.percent()
                    );
                }
                // Apply the (non-blast) setting to the live pump, including when
                // the only change was ending a burst.
                self.state.apply_effective_volume();
                match &self.state.playback {
                    Playback::Playing(_) | Playback::Paused(_) => {
                        if self.state.playback.is_paused() {
                            return format!(
                                "Volume set to {}%{clamped_note}. It applies when `{prefix}resume` continues playback.",
                                volume.percent()
                            );
                        }
                        return format!(
                            "Volume set to {}%{clamped_note}. It applies to the current track immediately.",
                            volume.percent()
                        );
                    }
                    Playback::Preparing(_) => {
                        return format!(
                            "Volume set to {}%{clamped_note}. It applies to the track that is starting.",
                            volume.percent()
                        );
                    }
                    Playback::Idle => {}
                }
                format!(
                    "Volume set to {}%{clamped_note}. It applies to the next track.",
                    volume.percent()
                )
            }
        }
    }

    /// Handles a track ending (stream EOF or an unrecoverable failure): advances
    /// the queue. If the queue is empty, the silence takes over (the session
    /// stays live). Stale generations (the pump was already replaced by a
    /// skip/stop/new track) are discarded.
    ///
    /// Failures during auto-advance are logged and also posted in the guild's
    /// last command channel when one is known, so a listener sees why a track
    /// was skipped.
    fn handle_track_finished(&mut self, generation: u64) {
        if !self.state.is_current_generation(generation) {
            debug!(
                guild = %self.guild_id,
                "Discarding a stale track-end notification (generation {generation})."
            );
            return;
        }

        // The track that just finished is what `!prev` replays: record it
        // before advancing, and drop its temp file (the pump already ended).
        self.state.record_finished_track();
        // The track that finished is gone: a recovery spent on it no longer
        // bounds the next one.
        self.state.reset_source_recovery();
        match self.kick_start() {
            Some(track) => {
                info!(guild = %self.guild_id, title = %track.title, "Advancing to the next track");
            }
            None => {
                debug!(
                    guild = %self.guild_id,
                    "Queue empty after track end; playing the silence."
                );
                self.play_idle_silence();
            }
        }
    }

    /// Starts the next queued track: launches the prepare task off the actor
    /// for the front of the queue and returns that track. `None` when the
    /// queue is empty or the session is not live.
    ///
    /// Nothing is dropped here any more: every queued track is either a ready
    /// YouTube entry or a Spotify entry awaiting its lazy match, and a Spotify
    /// track that cannot be matched is a track-level failure the prepare task
    /// reports (see [`Self::handle_prepared`]), where the same consecutive-fail
    /// cap applies as to any other start failure.
    fn kick_start(&mut self) -> Option<QueuedTrack> {
        if !self.state.is_live() {
            return None;
        }
        let track = self.state.queue.take_next()?;
        // A track resumed after a closed source starts at the position it
        // stopped at, and stays paused if it was paused there; any other
        // start begins at 0:00.
        let resume = self.state.take_recovery_resume_for(&track.identity());
        let spec = self.state.current_spec(resume.offset_ms);
        self.launch_prepare(track.clone(), spec);
        self.state.mark_preparing_paused(resume.paused);
        Some(track)
    }

    /// Spawns the prepare task for `track`: it matches the track to a YouTube
    /// video id (for a Spotify track: a memo lookup, then a YouTube search) and
    /// resolves and fetches the media stream with yt-dlp, then sends the
    /// result back to this actor. Nothing here awaits: the actor stays
    /// responsive to `!skip`/`!stop`/`!leave` while the match and download run,
    /// and an abort cancels the in-flight search with the task.
    ///
    /// `spec` is where the decode starts (0 for a fresh track, the current
    /// position for a retry whose media file disappeared). The guild's volume
    /// is not part of the spec: it is applied to the decoded samples at publish
    /// time, so a volume change never re-prepares a track.
    fn launch_prepare(&mut self, track: QueuedTrack, spec: PlaybackSpec) {
        self.launch_prepare_inner(track, spec, false);
    }

    /// Re-prepares a track whose chunked stream was interrupted: the fresh
    /// `ActiveTrack` is marked retried, so a second interruption advances the
    /// queue instead of looping.
    fn launch_prepare_retry(&mut self, track: QueuedTrack, spec: PlaybackSpec) {
        self.launch_prepare_inner(track, spec, true);
    }

    /// The shared body of [`Self::launch_prepare`] and
    /// [`Self::launch_prepare_retry`]; `retried` becomes
    /// [`Preparing::retried`].
    ///
    /// This is where a Spotify track is matched to YouTube: the match runs in
    /// the spawned task (never on the actor), just before the download, so
    /// only the track actually being prepared searches.
    fn launch_prepare_inner(&mut self, track: QueuedTrack, spec: PlaybackSpec, retried: bool) {
        if let Some(session) = self.state.session.as_mut() {
            session.pump.abort();
            session.source.clear_buffer();
            // Keep the microphone alive while the media is fetched.
            session.pump = tokio::spawn(silence_pump(session.source.clone()));
        }
        let generation = self.state.next_generation();
        let ytdlp = self.ytdlp.clone();
        let tx = self.tx.clone();
        let lavalink = self.lavalink.clone();
        let cache = self.resolve_cache.clone();
        let preparing_track = track.clone();
        let handle = tokio::spawn(async move {
            let outcome = prepare_track(&preparing_track, lavalink.as_ref(), &cache, &ytdlp).await;
            let _ = tx.send(GuildCommand::Prepared {
                generation,
                outcome,
            });
        });
        self.state.playback = Playback::Preparing(Preparing {
            generation,
            track,
            spec,
            retried,
            paused: false,
            abort: handle.abort_handle(),
        });
    }

    /// Handles the result of a prepare task. A result whose generation is stale
    /// (the prepare was cancelled or replaced) is discarded, as is a result
    /// that arrived while another prepare is in flight.
    fn handle_prepared(&mut self, generation: u64, outcome: PreparedOutcome) {
        let Playback::Preparing(preparing) = &self.state.playback else {
            debug!(
                guild = %self.guild_id,
                "Discarding a prepare result with no prepare in flight."
            );
            return;
        };
        if preparing.generation != generation || !self.state.is_current_generation(generation) {
            debug!(
                guild = %self.guild_id,
                "Discarding a stale prepare result (generation {generation})."
            );
            return;
        }
        let Playback::Preparing(preparing) =
            std::mem::replace(&mut self.state.playback, Playback::Idle)
        else {
            unreachable!("the match above established Preparing");
        };
        let mut track = preparing.track;
        let spec = preparing.spec;
        let retried = preparing.retried;
        let was_paused = preparing.paused;

        // The session may have been torn down while the media was fetched.
        if !self.state.is_live() {
            debug!(
                guild = %self.guild_id,
                "Discarding a prepare result: the session is no longer live."
            );
            return;
        }

        match outcome {
            PreparedOutcome::Ready { video_id, media } => {
                // A Spotify track matched its YouTube video: the queued track
                // now carries that video id, so history, `!prev` and the
                // now-playing view report the track that actually played.
                track.source = QueuedSource::YouTube { video_id };
                let control =
                    PlaybackControl::new(spec.offset_ms, self.state.effective_volume_percent());
                if was_paused {
                    // A track recovered while the user had it paused comes back
                    // paused at the offset: the pump publishes silence until
                    // `!resume`, instead of starting to play on its own.
                    control.set_paused(true);
                }
                let Some(session) = self.state.session.as_mut() else {
                    return;
                };
                let pump = match &media {
                    // A complete file is decoded straight from disk.
                    MediaSource::File(file) => spawn_music_pump(
                        session.source.clone(),
                        self.guild_id,
                        generation,
                        track.clone(),
                        file.path().to_path_buf(),
                        spec,
                        Arc::clone(&control),
                        self.tx.clone(),
                    ),
                    // A long track is fed to FFmpeg's stdin in chunks as it
                    // plays. Only a File is a cache entry, so only a File is
                    // pinned below.
                    MediaSource::Stream(stream) => spawn_stream_pump(
                        session.source.clone(),
                        self.guild_id,
                        generation,
                        track.clone(),
                        Arc::clone(stream),
                        spec,
                        Arc::clone(&control),
                        self.tx.clone(),
                    ),
                };
                // The music pump is now the only publisher: stop the silence
                // pump that covered the prepare gap (two pumps would race for
                // the same source).
                session.pump.abort();
                // Protect the file being decoded from cache eviction (a long
                // track outlives the eviction grace window, and `!restart`
                // re-opens it). A stream is a per-play temp file and never a
                // cache entry, so it has nothing to pin. The pin is released
                // by `clear_playback`.
                if let MediaSource::File(file) = &media {
                    self.state.pin_media(file.path());
                }
                self.state.cache_retry_used = false;
                // A recovery spent on a *different* track is stale now that this
                // one started; the same track keeps its record so an automatic
                // recovery cannot reset its own bound.
                self.state.note_track_started(&track.identity());
                self.state.playback = if was_paused {
                    Playback::Paused(ActiveTrack {
                        generation,
                        track: track.clone(),
                        media,
                        control,
                        pump,
                        retried,
                    })
                } else {
                    Playback::Playing(ActiveTrack {
                        generation,
                        track: track.clone(),
                        media,
                        control,
                        pump,
                        retried,
                    })
                };
                self.state.reset_start_failures();
                info!(
                    guild = %self.guild_id,
                    title = %track.title,
                    video_id = %track.video_id().unwrap_or("<matched>"),
                    offset_ms = spec.offset_ms,
                    paused = was_paused,
                    volume_percent = self.state.volume.percent(),
                    "Started track decoding"
                );
            }
            PreparedOutcome::Failed(failure) => {
                // A systemic failure leaves the track queued and stops; a
                // track-level failure (a Spotify track with no YouTube match,
                // or a media error about the track) drops this track and tries
                // the next, unless too many tracks in a row have already
                // failed (a queue of unmatchable tracks must not burn through
                // every entry). `record_start_failure` is only consulted for a
                // track-level failure, so a systemic error never consumes the
                // cap.
                let message = failure.message();
                let may_try_next = !failure.is_systemic() && self.state.record_start_failure();
                match failure_disposition(&failure, may_try_next) {
                    FailureDisposition::Requeue => {
                        // Nothing is wrong with the track itself: keep it queued
                        // (one copy, at the front) and stop, so a broken yt-dlp
                        // or an unreachable Lavalink does not burn through the
                        // tracks behind it.
                        warn!(
                            guild = %self.guild_id,
                            title = %track.title,
                            %message,
                            "A systemic failure prevented the track from starting; keeping it queued"
                        );
                        self.state.queue.requeue_front(track);
                        self.play_idle_silence();
                        self.post_system_note(&format!(
                            "Could not start the next track: system error ({message}); it is still queued."
                        ));
                    }
                    FailureDisposition::TryNext => {
                        warn!(
                            guild = %self.guild_id,
                            title = %track.title,
                            %message,
                            "Failed to start a track; dropping it and trying the next one"
                        );
                        if self.kick_start().is_none() {
                            self.play_idle_silence();
                        }
                        self.post_system_note(&format!(
                            "Could not start the next track: {}: {message}",
                            track.title
                        ));
                    }
                    FailureDisposition::Stop => {
                        // Stop trying: the rest stays pending so a later `!skip`
                        // or `!play` can try again once the problem is fixed.
                        warn!(
                            guild = %self.guild_id,
                            title = %track.title,
                            %message,
                            "Failed to start a track; stopping after the consecutive-failure cap"
                        );
                        self.play_idle_silence();
                        self.post_system_note(&format!(
                            "Could not start the next track: {}: {message}; stopped after {MAX_CONSECUTIVE_START_FAILURES} tracks in a row failed to start",
                            track.title
                        ));
                    }
                }
            }
        }
    }

    /// Handles a pump task's report for `generation`. A stale report (the pump
    /// was replaced by a skip/stop/restart/new track) is discarded.
    async fn handle_pump_report(&mut self, generation: u64, report: PumpReport) {
        if !self.state.is_current_generation(generation) {
            debug!(
                guild = %self.guild_id,
                "Discarding a stale pump report (generation {generation})."
            );
            return;
        }
        match report {
            PumpReport::Finished => self.handle_track_finished(generation),
            PumpReport::SourceClosed => self.handle_source_closed().await,
            PumpReport::Interrupted(reason) => self.handle_pump_interrupted(generation, &reason),
            PumpReport::Failed(err) => {
                // A decode failure on a cached file can mean the cached copy
                // itself is bad (a truncated/corrupt download): invalidate the
                // cache entry and re-prepare the track once (a fresh download
                // via yt-dlp) before advancing the queue. Only a real cache
                // entry is invalidated; a temp file is simply dropped.
                let cached_path = self.state.track_media_path().filter(|path| {
                    !self.state.cache_retry_used
                        && self.state.is_cache_entry(path)
                        && self.state.media_cache.invalidate(path)
                });
                if let Some(path) = cached_path {
                    warn!(
                        %err,
                        guild = %self.guild_id,
                        path = %path.display(),
                        "FFmpeg failed on a cached media file; invalidating it and re-downloading once"
                    );
                    let track = self.state.clear_playback();
                    self.state.cache_retry_used = true;
                    if let Some(track) = track {
                        let spec = self.state.current_spec(0);
                        self.launch_prepare(track, spec);
                    } else {
                        self.play_idle_silence();
                    }
                } else {
                    warn!(
                        %err,
                        guild = %self.guild_id,
                        "FFmpeg music playback failed; advancing the queue"
                    );
                    self.handle_track_finished(generation);
                }
            }
        }
    }

    /// Handles the LiveKit audio source closing mid-track: the room's media
    /// path is unusable (the source's internal buffer stopped draining), so the
    /// session cannot publish another frame. Attempts a bounded recovery: the
    /// track is put back at the front of the queue at the position it stopped
    /// at, the guild rejoins its voice channel (a fresh room and source), and
    /// the track resumes there on the new session's grant. One recovery per
    /// track: a `SourceClosed` for a track that already spent its recovery
    /// posts a chat note and stops instead of retrying forever. A failure to
    /// even start the rejoin (no channel, op 4 failed) posts the same note.
    ///
    /// Only a music pump reports [`PumpReport::SourceClosed`], and a music
    /// pump only runs under a started track (playing or paused), so there is
    /// always a current track here: the silence pump logs and exits without
    /// reporting, and a report from a replaced pump is discarded as stale by
    /// generation before it reaches this handler. A report with no current
    /// track is therefore a logic error, not an idle path; it is logged and
    /// dropped rather than given its own recovery behaviour.
    ///
    /// The failure note goes to [`Self::post_system_note`], which prefers the
    /// captured `!play` channel ([`GuildState::notify_channel`]) and falls
    /// back to the guild's system channel; a failed rejoin does not clear
    /// `notify_channel`, so the note still lands where playback was started.
    async fn handle_source_closed(&mut self) {
        let Some(identifier) = self.state.playback.track().map(|track| track.identity()) else {
            debug!(
                guild = %self.guild_id,
                "Discarding a SourceClosed report with no current track."
            );
            return;
        };
        let offset_ms = self.state.live_position_ms();
        let was_paused = self.state.playback.is_paused();
        let channel_id = self.recovery_channel();
        let action =
            source_closed_action(self.state.source_recovery.as_ref(), &identifier, channel_id);
        // Put the interrupted track back at the front of the queue (once),
        // dropping its temp file: the new session's start re-prepares it. The
        // position was captured above, before the control is dropped.
        self.state.suspend_playback();
        match action {
            SourceClosedAction::Recover(channel_id) => {
                warn!(
                    guild = %self.guild_id,
                    track = %identifier,
                    offset_ms,
                    was_paused,
                    channel_id = ?channel_id,
                    "The LiveKit audio source closed; rejoining to resume the track"
                );
                self.state.source_recovery = Some(SourceRecovery {
                    identifier,
                    offset_ms,
                    was_paused,
                    pending: true,
                });
                self.start_source_recovery(channel_id).await;
            }
            SourceClosedAction::GiveUp => {
                warn!(
                    guild = %self.guild_id,
                    track = %identifier,
                    offset_ms,
                    "The LiveKit audio source closed again; stopping playback"
                );
                self.fail_source_recovery();
            }
        }
    }

    /// The channel a `SourceClosed` recovery should rejoin: the live session's
    /// channel, or a pending join's channel when the session is already gone.
    fn recovery_channel(&self) -> Option<Id<ChannelMarker>> {
        self.state
            .session
            .as_ref()
            .and_then(|session| session.channel_id)
            .or_else(|| self.state.pending.as_ref().map(|join| join.channel_id))
    }

    /// Starts the rejoin half of a `SourceClosed` recovery: closes the dead
    /// room and sends op 4 for `channel_id`, so a fresh grant arrives and
    /// starts a new session (which resumes the queued track at the recorded
    /// offset, still paused when it was paused). The pending join is bounded
    /// by [`JOIN_TIMEOUT`] like any other join. A join that cannot be started
    /// at all fails the recovery (the caller posts the note).
    async fn start_source_recovery(&mut self, channel_id: Id<ChannelMarker>) {
        let prefix = self.state.prefix.clone();
        // The old room (and its source) is closed so the rejoin's grant builds
        // a fresh one instead of moving a connection that can no longer
        // publish.
        end_session(&mut self.state.session);
        match self.begin_join(channel_id, &prefix).await {
            JoinStart::Pending | JoinStart::Moving => {}
            JoinStart::AlreadyThere => {
                // Nothing is live (the session was just ended), so this cannot
                // happen; treat it as a failure so the guild is never left
                // waiting for a grant that will not come.
                self.fail_source_recovery();
            }
            JoinStart::Failed(msg) => {
                warn!(
                    guild = %self.guild_id,
                    %msg,
                    "Failed to rejoin the voice channel to recover from a closed audio source"
                );
                self.fail_source_recovery();
            }
        }
    }

    /// Gives up on a `SourceClosed` recovery: drops the recovery record (so a
    /// later user command starts clean) and posts the chat note telling the
    /// user playback stopped and how to resume. The track stays at the front
    /// of the queue, so the resume command restarts it.
    fn fail_source_recovery(&mut self) {
        self.state.clear_source_recovery();
        let prefix = self.state.prefix.clone();
        self.play_idle_silence();
        self.post_system_note(&source_recovery_failed_note(&prefix));
    }

    /// Handles an interrupted decode: retry once from the current position
    /// using the same temp file (no re-download). Only if the file is gone is
    /// the media fetched again, from the current position. A second
    /// interruption advances the queue.
    fn handle_pump_interrupted(&mut self, generation: u64, reason: &str) {
        let (track, offset_ms, media_path, was_paused) = match &self.state.playback {
            Playback::Playing(active) => (
                active.track.clone(),
                active.control.position_ms(),
                active.media.path().to_path_buf(),
                false,
            ),
            Playback::Paused(active) => (
                active.track.clone(),
                active.control.position_ms(),
                active.media.path().to_path_buf(),
                true,
            ),
            Playback::Idle | Playback::Preparing(_) => return,
        };
        let is_stream = match &self.state.playback {
            Playback::Playing(active) | Playback::Paused(active) => active.media.is_stream(),
            Playback::Idle | Playback::Preparing(_) => return,
        };
        if self.state.playback.generation() != Some(generation) {
            return;
        }
        let retried = match &self.state.playback {
            Playback::Playing(active) | Playback::Paused(active) => active.retried,
            Playback::Idle | Playback::Preparing(_) => return,
        };
        if retried {
            warn!(
                %reason,
                guild = %self.guild_id,
                title = %track.title,
                "Playback was interrupted again; advancing the queue"
            );
            self.handle_track_finished(generation);
            return;
        }
        warn!(
            %reason,
            guild = %self.guild_id,
            title = %track.title,
            "Playback was interrupted; retrying once from the current position"
        );
        // Drop any PCM queued from the interrupted pass so the retry is not
        // preceded by a stale fragment.
        if let Some(session) = self.state.session.as_mut() {
            session.source.clear_buffer();
        }
        let Some(source) = self.state.session.as_ref().map(|s| s.source.clone()) else {
            self.state.clear_playback();
            return;
        };
        if is_stream {
            // A streamed track's temp file is only a prefix of the body, so it
            // cannot be re-decoded from an offset. Retry once by dropping the
            // stream and re-preparing from the current position (a fresh stream
            // from byte 0 decoded with an output-side `-ss <position>`). The
            // retried flag is carried into the new prepare so a second
            // interruption advances the queue.
            self.state.clear_playback();
            let spec = self.state.current_spec(offset_ms);
            self.launch_prepare_retry(track, spec);
            return;
        }
        if !media_path.exists() {
            // The temp file is gone (e.g. swept): fetch the media again from
            // the current position. The old track is dropped (its file is
            // already gone) and the prepare re-creates it.
            self.state.clear_playback();
            let spec = self.state.current_spec(offset_ms);
            self.launch_prepare(track, spec);
            return;
        }
        // Re-decode the same file from the current position.
        let new_generation = self.state.next_generation();
        let spec = self.state.current_spec(offset_ms);
        let active = match &mut self.state.playback {
            Playback::Playing(active) | Playback::Paused(active) => active,
            Playback::Idle | Playback::Preparing(_) => return,
        };
        active.pump.abort();
        active.retried = true;
        active.generation = new_generation;
        active.control.seek(offset_ms);
        // A paused track stays paused: the new decoder publishes silence
        // until the user resumes.
        active.control.set_paused(was_paused);
        let pump = spawn_music_pump(
            source,
            self.guild_id,
            new_generation,
            track,
            media_path,
            spec,
            Arc::clone(&active.control),
            self.tx.clone(),
        );
        active.pump = pump;
    }

    /// Handles a room-side disconnect for session `session_id`: tears the
    /// session down, notifies the guild when a channel is known, and leaves the
    /// queue as it was so a later `!play` can continue. Stale notifications
    /// (the room was already replaced) are ignored.
    fn handle_room_disconnected(&mut self, session_id: u64, reason: &str) {
        if !self.state.is_current_session(session_id) {
            debug!(
                guild = %self.guild_id,
                "Discarding a disconnect event for a replaced room (session {session_id})."
            );
            return;
        }
        warn!(
            guild = %self.guild_id,
            reason = %reason,
            "The LiveKit room disconnected unexpectedly; tearing the session down"
        );
        let channel_id = self
            .state
            .session
            .as_ref()
            .and_then(|session| session.channel_id);
        end_session(&mut self.state.session);
        // A lookup started for the dead room: cancel it so its reply does not
        // claim tracks were queued into a session that is gone.
        self.state.cancel_lookup(|_| {
            "The voice connection was lost before the play request resolved.".to_string()
        });
        // A track that was playing or being prepared belongs to the dead room:
        // put it back at the front of the queue so the next start retries it.
        self.state.suspend_playback();
        // A `SourceClosed` recovery bound belongs to the session that died
        // with the room; the note below is this path's own report.
        self.state.reset_source_recovery();
        if let Some(channel_id) = channel_id {
            self.post_system_note(&format!(
                "The voice connection to <#{channel_id}> was lost ({reason}); the queue is kept, \
                 run a command to reconnect."
            ));
        }
    }

    /// Posts a short note where the guild can see it: the channel the last
    /// command for this guild arrived in ([`GuildState::notify_channel`]),
    /// falling back to the guild's system channel when the gateway cache knows
    /// one. Used for notes the user did not ask for and so has no command
    /// reply to read (auto-advance, a systemic start failure); they belong
    /// where the `!play` was run, not in the server's general chat. Without any
    /// channel the event is only logged.
    fn post_system_note(&self, message: &str) {
        let Some(ctx) = self.ctx() else {
            return;
        };
        let Some(channel_id) = self.note_channel(&ctx) else {
            return;
        };
        let message = message.to_string();
        tokio::spawn(async move {
            let body = fluxer_neptunium::http::endpoints::channel::CreateMessageBody::builder()
                .content(message)
                .allowed_mentions(crate::mentions::suppressed())
                .build();
            let request = fluxer_neptunium::http::endpoints::channel::CreateMessage::builder()
                .channel_id(channel_id)
                .message(body)
                .build();
            match tokio::time::timeout(NOTE_TIMEOUT, ctx.get_http_client().execute(request)).await {
                Ok(Ok(_)) => {}
                Ok(Err(err)) => {
                    debug!(%err, %channel_id, "Failed to post a voice system note");
                }
                Err(_) => {
                    debug!(%channel_id, "Timed out posting a voice system note");
                }
            }
        });
    }

    /// The channel a note about this guild's playback belongs in: the channel
    /// the last command arrived in when one is known (the `!play` channel,
    /// where the now-playing card lives), otherwise the guild's system channel
    /// from the gateway cache. `None` when neither is known.
    fn note_channel(&self, ctx: &Context) -> Option<Id<ChannelMarker>> {
        let system_channel = ctx
            .cache
            .guilds
            .get(&self.guild_id)
            .and_then(|guild| guild.system_channel_id);
        note_channel_for(self.state.notify_channel, system_channel)
    }

    /// Keeps the published microphone track alive with silence while the bot is
    /// connected but has no active music. No audible tone is generated.
    fn play_idle_silence(&mut self) {
        if let Some(active) = self.state.session.as_mut() {
            active.pump.abort();
            active.source.clear_buffer();
            active.pump = tokio::spawn(silence_pump(active.source.clone()));
        }
    }
}

/// The channel a playback note belongs in: the last command channel when one
/// is known (the `!play` channel), otherwise the guild's system channel.
/// Pure so the preference order is unit-testable without a gateway cache.
#[must_use]
fn note_channel_for(
    command_channel: Option<Id<ChannelMarker>>,
    system_channel: Option<Id<ChannelMarker>>,
) -> Option<Id<ChannelMarker>> {
    command_channel.or(system_channel)
}

/// The gain a pump applies right now: the 💥 blast gain while a burst is
/// active, otherwise the guild's `!volume` setting. Pure so the blast overlay
/// is unit-testable without an actor.
#[must_use]
fn effective_volume_percent(volume: GuildVolume, blast: bool) -> u16 {
    if blast {
        BLAST_VOLUME_PERCENT
    } else {
        u16::from(volume.percent())
    }
}

/// Whether removing a 💥 from the now-playing message ends the burst: only
/// when none are left on the message. Pure so the restore decision is
/// unit-testable.
#[must_use]
fn blast_ends(remaining: u32) -> bool {
    remaining == 0
}

/// Whether a user in `user_channel` may act on the bot's voice session in
/// `bot_channel`: they must be in the same voice channel as the bot.
///
/// This is the single voice-presence rule — used for reactions here and for
/// the voice commands in `commands/voice.rs` — with no admin or permission
/// bypass. It is pure so the decision is unit-testable without a live session.
#[must_use]
pub fn same_voice_channel(
    user_channel: Option<Id<ChannelMarker>>,
    bot_channel: Option<Id<ChannelMarker>>,
) -> bool {
    match (user_channel, bot_channel) {
        (Some(user), Some(bot)) => user == bot,
        // No live session (no bot channel): there is nothing to control. A
        // user not in voice can never be in the bot's channel.
        _ => false,
    }
}

/// Whether a reaction belongs to this guild's now-playing message and, if so,
/// which control action it stands for. Pure, so the "is this my message, and
/// is this a control?" gate is unit-testable without an actor. Includes the
/// hidden easter eggs ([`now_playing::reaction_action`]), so 💥 is recognised
/// on the player message without being one of the controls the bot adds.
fn control_action_for(
    current: Option<NowPlayingMessage>,
    message_id: Id<MessageMarker>,
    channel_id: Id<ChannelMarker>,
    emoji: &Emoji,
) -> Option<ControlAction> {
    let current = current?;
    if current.message_id != message_id || current.channel_id != channel_id {
        return None;
    }
    now_playing::reaction_action(emoji)
}

/// Watches a LiveKit room's event stream and tells the guild actor when the
/// room disconnects on its own. `session_id` lets the actor ignore a late event
/// from a room that has already been replaced.
async fn watch_room(
    session_id: u64,
    mut events: mpsc::UnboundedReceiver<RoomEvent>,
    tx: mpsc::UnboundedSender<GuildCommand>,
) {
    while let Some(event) = events.recv().await {
        if let RoomEvent::Disconnected { reason } = event {
            let reason = format!("{reason:?}");
            let _ = tx.send(GuildCommand::RoomDisconnected { session_id, reason });
            return;
        }
    }
}

/// Whether a start failure says nothing about the track itself (a broken
/// yt-dlp, a timeout, a network/HTTP failure). Such a failure must keep the
/// track queued instead of burning through the queue: the next track would fail
/// the same way.
///
/// The distinction is made on the typed [`AppError::Media`] error, not on its
/// text: [`MediaError::is_systemic`] classifies each failure at the point it
/// is produced in `ytdlp.rs`. Any other `AppError` on this path is about the
/// bot or the network, so it is systemic too; a bare [`AppError::Internal`]
/// carries no classification and is treated as track-level so a genuinely
/// broken track cannot wedge the queue forever.
/// Runs the preparation for one track off the actor: picks the YouTube video
/// id to stream (for a Spotify track: the memo first, then a YouTube search
/// through the lazy match), then opens that video's media stream with yt-dlp.
///
/// This is the whole of the lazy Spotify matching: the search is spent only on
/// the track actually being prepared, and because the match and the download
/// run inside the prepare task, an abort (`!skip`/`!stop`/`!leave`) cancels an
/// in-flight search with the task just like it cancels a download.
///
async fn prepare_track(
    track: &QueuedTrack,
    lavalink: Option<&LavalinkClient>,
    cache: &ResolveCache,
    ytdlp: &YtdlpResolver,
) -> PreparedOutcome {
    let video_id = match memoized_video_id(cache, track) {
        Some(video_id) => video_id,
        None => {
            let Some(lavalink) = lavalink else {
                return PreparedOutcome::Failed(StartFailure::SearchUnavailable(
                    "music is not configured on this bot".to_string(),
                ));
            };
            match match_decision(match_spotify_track(lavalink, cache, track).await) {
                Ok(video_id) => video_id,
                Err(failure) => return PreparedOutcome::Failed(failure),
            }
        }
    };
    match tokio::time::timeout(MEDIA_OPEN_TIMEOUT, ytdlp.open_audio_stream(&video_id)).await {
        Ok(Ok(media)) => PreparedOutcome::Ready { video_id, media },
        Ok(Err(err)) => PreparedOutcome::Failed(StartFailure::Media(err)),
        Err(_) => PreparedOutcome::Failed(StartFailure::Media(exn::Exn::new(AppError::Media(
            MediaError::OpenTimeout,
        )))),
    }
}

#[must_use]
fn is_systemic_start_error(err: &AppError) -> bool {
    match err {
        AppError::Media(media) => media.is_systemic(),
        // Any non-media failure on the start path is about the bot or the
        // network, not about one track, so it is treated as systemic: the
        // track stays queued instead of being silently dropped.
        AppError::Http(_) | AppError::Database(_) | AppError::Fluxer(_) | AppError::Config(_) => {
            true
        }
        // A bare internal error carries no typed classification: treat it as
        // track-level so a genuinely broken track cannot wedge the queue
        // forever.
        AppError::Internal(_) => false,
    }
}

/// Runs one `!play` lookup off the actor: resolves `query` through Lavalink
/// (bounded by [`lookup_timeout`]: a URL gets the longer playlist budget) and
/// decodes the load result. Spotify tracks come back unmatched
/// ([`TrackSource::Spotify`]) and are searched lazily when they reach the front
/// of the queue (see [`prepare_track`]), so this never searches. Returns the
/// tracks to queue (with the requester already stamped), the playlist's name
/// when the result was one, and the reply notes, or the user-facing error
/// message.
///
/// Pure I/O with no actor state: the caller spawns it and applies the result
/// through [`GuildActor::handle_lookup_done`], so a slow Lavalink never blocks
/// the guild's actor loop.
async fn resolve_query(
    lavalink: &LavalinkClient,
    query: &str,
    requester: Option<&str>,
) -> std::result::Result<LookupTracks, String> {
    // Resolve the query into tracks (search prefix for non-URLs).
    let identifier = normalize_identifier(query);
    let timeout = lookup_timeout(query);
    let body = match tokio::time::timeout(timeout, lavalink.load_tracks(&identifier)).await {
        Ok(Ok(body)) => body,
        Ok(Err(err)) => return Err(format!("Failed to reach the music server: {err}")),
        Err(_) => {
            return Err("The music server timed out; please try again in a moment.".to_string());
        }
    };
    let playlist = playlist_name(&body);
    let decoded = decode_load_result(body)?;
    let skipped_live = decoded.skipped_live;
    let skipped_too_long = decoded.skipped_too_long;
    let tracks = decoded.entries;
    if tracks.is_empty() {
        return Err("No results found.".to_string());
    }
    // Stamp the requester on every queued track so the now-playing embed
    // credits whoever queued it (and `!prev` keeps the credit).
    let tracks: Vec<QueuedTrack> = tracks
        .into_iter()
        .map(|track| QueuedTrack {
            requester: requester.map(str::to_string),
            ..track
        })
        .collect();
    let notes = format!(
        "{}{}",
        skipped_live_note(skipped_live),
        skipped_too_long_note(skipped_too_long)
    );
    Ok(LookupTracks {
        tracks,
        notes,
        playlist,
    })
}

/// Formats a track's `**Title** by Author` byline for a text reply, escaping
/// both as untrusted markdown. When the source reported no artist (empty or a
/// placeholder like `unknown`), the `by …` part is omitted: `**Title**`.
fn track_byline(title: &str, author: &str) -> String {
    let title = escape_markdown(title);
    match display_author(author) {
        Some(author) => format!("**{title}** by {}", escape_markdown(author)),
        None => format!("**{title}**"),
    }
}

/// Formats the note appended to a reply when tracks longer than
/// [`crate::voice::queue::MAX_TRACK_DURATION_MS`] were dropped from the result.
fn skipped_too_long_note(skipped: usize) -> String {
    if skipped == 0 {
        String::new()
    } else {
        format!(
            " ({skipped} track{} longer than {} skipped)",
            plural_s(skipped),
            format_duration(crate::voice::queue::MAX_TRACK_DURATION_MS)
        )
    }
}

/// Formats the note appended to a reply when live streams were dropped from
/// the result.
fn skipped_live_note(skipped: usize) -> String {
    if skipped == 0 {
        String::new()
    } else {
        format!(
            " ({skipped} live stream{} skipped: live cannot be played)",
            plural_s(skipped)
        )
    }
}

/// Formats the note appended to a reply when some queued tracks were dropped
/// because the queue reached its cap.
fn full_queue_note(dropped: usize) -> String {
    if dropped == 0 {
        String::new()
    } else {
        format!(
            " ({dropped} track{} dropped: queue is full)",
            plural_s(dropped)
        )
    }
}

/// The reply prefix for a playlist result: the queued count and the playlist's
/// name (escaped: it comes from the music server). `count` is how many tracks
/// of the playlist were actually queued (the queue cap's drops are noted
/// separately by [`full_queue_note`]).
#[must_use]
fn playlist_reply_prefix(count: usize, name: &str) -> String {
    format!(
        "Queued {count} track{} from {}.\n",
        plural_s(count),
        escape_markdown(name)
    )
}

fn plural_s(count: usize) -> &'static str {
    if count == 1 { "" } else { "s" }
}

/// The maximum length of a single message on Fluxer, matching the platform
/// limit. Mirrors `commands::listing::MESSAGE_CHAR_LIMIT`; kept local so the
/// voice module does not depend on a command module.
const QUEUE_MESSAGE_CHAR_LIMIT: usize = 2000;

/// Escapes markdown syntax characters in untrusted text (track titles and
/// authors come from Lavalink): bold/italic/strikethrough markers, code and
/// spoiler fences, table pipes, quote markers, and link brackets. A stray
/// `**` would otherwise swallow the rest of the reply's formatting.
fn escape_markdown(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if matches!(ch, '*' | '_' | '~' | '`' | '|' | '>' | '\\' | '[' | ']') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// Joins the `!queue` lines under [`QUEUE_MESSAGE_CHAR_LIMIT`], replacing the
/// tail with a "…and N more" summary when the listing would overflow the
/// platform's message limit.
fn truncate_queue_lines(lines: &[String]) -> String {
    let full = lines.join("\n");
    if full.chars().count() <= QUEUE_MESSAGE_CHAR_LIMIT {
        return full;
    }
    // Leave room for the summary line, which is at most a few dozen chars.
    let summary_reserve = 40;
    let budget = QUEUE_MESSAGE_CHAR_LIMIT.saturating_sub(summary_reserve);
    let mut kept = Vec::new();
    let mut used = 0usize;
    for (index, line) in lines.iter().enumerate() {
        // +1 for the newline joining this line to the previous ones.
        let line_chars = line.chars().count();
        let cost = line_chars + usize::from(!kept.is_empty());
        if used + cost > budget {
            let remaining = lines.len() - index;
            kept.push(format!(
                "…and {remaining} more track{}",
                plural_s(remaining)
            ));
            return kept.join("\n");
        }
        used += cost;
        kept.push(line.clone());
    }
    kept.join("\n")
}

/// Sends gateway op 4 (`VoiceStateUpdateOutgoing`).
async fn send_op4(
    ctx: &Context,
    guild_id: Id<GuildMarker>,
    channel_id: Option<Id<ChannelMarker>>,
    connection_id: Option<&str>,
) -> Result<()> {
    let msg = OutgoingGatewayMessage::VoiceStateUpdate(VoiceStateUpdateOutgoing {
        guild_id: MissingOrNull::Some(guild_id),
        channel_id: match channel_id {
            Some(id) => MissingOrNull::Some(id),
            None => MissingOrNull::Null,
        },
        connection_id: connection_id.map(str::to_string),
        self_mute: Some(false),
        self_deaf: Some(false),
        self_video: Some(false),
        self_stream: Some(false),
        is_mobile: Some(false),
        viewer_stream_keys: MissingOrNull::Missing,
        latitude: None,
        longitude: None,
        p2p: Some(false),
    });
    let send = ctx.send_any_gateway_message(msg);
    match tokio::time::timeout(NETWORK_TIMEOUT, send).await {
        Ok(result) => crate::error::fluxer(result),
        Err(_) => Err(exn::Exn::new(AppError::internal(
            "The gateway voice-state update timed out.",
        ))),
    }
}

/// A connected LiveKit room with its published audio source, before any
/// pump is spawned (the caller chooses silence or music).
struct LiveRoom {
    /// The gateway voice state's connection ID.
    connection_id: String,
    /// The connected room.
    room: Room,
    /// The published native audio source.
    source: NativeAudioSource,
    /// The room's own event stream, watched for a room-side disconnect.
    events: mpsc::UnboundedReceiver<RoomEvent>,
}

/// Connects to the LiveKit endpoint from the grant (or the operator's
/// `LIVEKIT_URL` override — see [`LiveKitConnectConfig`]) and publishes the
/// audio track, returning the connected room (the caller spawns the pump).
async fn connect_room(
    event: &VoiceServerUpdate,
    config: &LiveKitConnectConfig,
) -> std::result::Result<LiveRoom, AppError> {
    let resolved = config.resolve(&event.endpoint, &event.token);

    // Token precedence: self-minted (when LIVEKIT_API_KEY/SECRET are set) >
    // the gateway grant token.
    let token = match resolved.minted {
        Some(creds) => {
            // The room name is not a field of the gateway grant: Fluxer puts
            // it in the grant token's video grant, so read it from there.
            // Without it there is nothing to pin to - fall back to an
            // all-rooms grant and say so, rather than guessing a room the
            // humans are not in.
            let room = livekit_connect::room_from_grant_token(&event.token).unwrap_or_else(|| {
                warn!(
                    guild = ?event.guild_id,
                    "The gateway grant token carries no room; minting an unscoped join token"
                );
                "*".to_string()
            });
            // One participant identity per guild session, not a shared
            // constant: two guilds connected at once must not collide.
            let identity = match event.guild_id {
                Some(guild_id) => format!("piebot-{guild_id}"),
                None => "piebot".to_string(),
            };
            info!(
                url = resolved.url,
                %identity,
                %room,
                "Minting a LiveKit join token from LIVEKIT_API_KEY/SECRET"
            );
            livekit_connect::mint_join_token(creds, &identity, &room).map_err(|err| {
                AppError::config(format!("Failed to mint a LiveKit join token: {err}"))
            })?
        }
        None => resolved.token.unwrap_or_default().to_string(),
    };

    info!(
        endpoint = resolved.url,
        url_source = resolved.source.as_str(),
        "Connecting to LiveKit"
    );

    // Single peer connection is disabled deliberately: the SDK default
    // (single PC for both publish and subscribe) was implicated in
    // `wait_pc_connection timed out` against some servers; dual peer
    // connections are the classic, best-tested negotiation path.
    let mut room_options = RoomOptions::default();
    room_options.single_peer_connection = false;

    let connected = tokio::time::timeout(
        NETWORK_TIMEOUT,
        Room::connect(resolved.url, &token, room_options),
    )
    .await
    .map_err(|_| {
        AppError::internal(format!(
            "LiveKit connect timed out (endpoint: {}, source: {})",
            resolved.url,
            resolved.source.as_str()
        ))
    })?;
    let (room, events) = connected.map_err(|err| {
        AppError::internal(format!(
            "LiveKit connect failed: {err} (endpoint: {}, source: {})",
            resolved.url,
            resolved.source.as_str()
        ))
    })?;

    // Create the audio source and publish it. Every pump (silence or music)
    // captures frames into this source.
    let source = NativeAudioSource::new(
        AudioSourceOptions {
            echo_cancellation: false,
            noise_suppression: false,
            auto_gain_control: false,
        },
        SAMPLE_RATE,
        NUM_CHANNELS,
        200, // 200 ms internal queue
    );
    let track =
        LocalAudioTrack::create_audio_track("piebot-audio", RtcAudioSource::Native(source.clone()));
    // Publish explicitly as a microphone source: Fluxer grants voice
    // permissions per participant channel permissions, and the SDK's
    // default source can come through as an unspecified kind. Music, not
    // speech: 128 kbps stereo, and no silence suppression (DTX would gate
    // quiet passages of the music).
    let publish_options = TrackPublishOptions {
        source: TrackSource::Microphone,
        audio_encoding: Some(livekit::options::audio::MUSIC_HIGH_QUALITY_STEREO.encoding),
        dtx: false,
        ..Default::default()
    };
    // Bounded: a publish that never completes must not hold the actor (this
    // runs inside the grant handler) past `NETWORK_TIMEOUT`.
    let participant = room.local_participant();
    let publish = participant.publish_track(LocalTrack::Audio(track), publish_options);
    match tokio::time::timeout(NETWORK_TIMEOUT, publish).await {
        Ok(Ok(_)) => {}
        Ok(Err(err)) => {
            return Err(AppError::internal(format!(
                "Failed to publish the audio track: {err}"
            )));
        }
        Err(_) => {
            return Err(AppError::internal(
                "Publishing the audio track timed out.".to_string(),
            ));
        }
    }

    Ok(LiveRoom {
        connection_id: event.connection_id.clone(),
        room,
        source,
        events,
    })
}

/// Captures silence frames while the session is idle. The same 20 ms frame
/// cadence is paced by LiveKit's `capture_frame` implementation.
async fn silence_pump(source: NativeAudioSource) {
    let samples = vec![0i16; ffmpeg::FRAME_SAMPLES * NUM_CHANNELS as usize];
    let frame = AudioFrame {
        data: samples.into(),
        sample_rate: SAMPLE_RATE,
        num_channels: NUM_CHANNELS,
        samples_per_channel: ffmpeg::FRAME_SAMPLES as u32,
    };

    loop {
        if !ffmpeg::capture_with_retry(&source, &frame).await {
            warn!("Idle silence pump: capture failed; the audio source is closed, stopping.");
            break;
        }
    }
}

/// Spawns the decode task for a chunked stream: FFmpeg reads the body from
/// stdin while the feeder task pulls chunks, publishes through `source`, and
/// reports its outcome to the guild actor. The stream (and its temp file) is
/// owned by the actor's [`ActiveTrack`] through a shared `Arc`, not by this
/// task, so pause/resume/volume keep it alive and a skip/stop drops it.
#[expect(
    clippy::too_many_arguments,
    reason = "the pump's inputs are all distinct"
)]
fn spawn_stream_pump(
    source: NativeAudioSource,
    guild_id: Id<GuildMarker>,
    generation: u64,
    track: QueuedTrack,
    stream: Arc<ChunkedStream>,
    spec: PlaybackSpec,
    control: Arc<PlaybackControl>,
    tx: mpsc::UnboundedSender<GuildCommand>,
) -> AbortHandle {
    let handle = tokio::spawn(music_stream_pump(
        source,
        StreamPump {
            guild_id,
            generation,
            track,
            spec,
            control,
            tx,
        },
        stream,
    ));
    handle.abort_handle()
}

/// Everything the stream pump needs to decode one track, bundled so the spawn
/// site stays readable.
struct StreamPump {
    /// The guild this pump reports to (for log context).
    guild_id: Id<GuildMarker>,
    /// The generation this pump belongs to; reported with the outcome.
    generation: u64,
    /// The track being played (for logs).
    track: QueuedTrack,
    /// Where the decode starts.
    spec: PlaybackSpec,
    /// Pause flag, volume, and position shared with the actor.
    control: Arc<PlaybackControl>,
    /// Where the pump reports its outcome.
    tx: mpsc::UnboundedSender<GuildCommand>,
}

/// Decodes a chunked stream through FFmpeg (`-i pipe:0`) and reports the
/// outcome to the guild actor, mirroring [`music_pump`]. The actor decides
/// what an interruption means (a fresh stream from the current position, or
/// advance); this task only decodes and reports.
async fn music_stream_pump(
    source: NativeAudioSource,
    args: StreamPump,
    stream: Arc<ChunkedStream>,
) {
    let StreamPump {
        guild_id,
        generation,
        track,
        spec,
        control,
        tx,
    } = args;
    let report = match ffmpeg::pump_stream(stream, source, spec, control).await {
        Ok(PumpOutcome::TrackFinished) => PumpReport::Finished,
        Ok(PumpOutcome::SourceClosed) => PumpReport::SourceClosed,
        Ok(PumpOutcome::Interrupted(reason)) => {
            warn!(
                %reason,
                guild = %guild_id,
                title = %track.title,
                "Streamed playback was interrupted"
            );
            PumpReport::Interrupted(reason)
        }
        Err(err) => {
            warn!(
                %err,
                guild = %guild_id,
                title = %track.title,
                "FFmpeg music playback failed"
            );
            PumpReport::Failed(err)
        }
    };
    if tx
        .send(GuildCommand::PumpReport { generation, report })
        .is_err()
    {
        warn!("Voice supervisor is gone; dropping a pump report.");
    }
}

/// Spawns the decode task for one track: FFmpeg reads `media_path` from
/// `spec.offset_ms`, publishes through `source`, and reports its outcome to
/// the guild actor as [`GuildCommand::PumpReport`]. The temp file is owned by
/// the actor's [`ActiveTrack`], not by this task, so pause/resume/volume and a
/// restart keep it alive.
#[expect(
    clippy::too_many_arguments,
    reason = "the pump's inputs are all distinct"
)]
fn spawn_music_pump(
    source: NativeAudioSource,
    guild_id: Id<GuildMarker>,
    generation: u64,
    track: QueuedTrack,
    media_path: std::path::PathBuf,
    spec: PlaybackSpec,
    control: Arc<PlaybackControl>,
    tx: mpsc::UnboundedSender<GuildCommand>,
) -> AbortHandle {
    let handle = tokio::spawn(music_pump(
        source,
        MusicPump {
            guild_id,
            generation,
            track,
            media_path,
            spec,
            control,
            tx,
        },
    ));
    handle.abort_handle()
}

/// Everything the music pump needs to decode one track, bundled so the spawn
/// site stays readable.
struct MusicPump {
    /// The guild this pump reports to (for log context).
    guild_id: Id<GuildMarker>,
    /// The generation this pump belongs to; reported with the outcome.
    generation: u64,
    /// The track being played (for logs).
    track: QueuedTrack,
    /// The downloaded temp file to decode (owned by the actor's playback
    /// state, not by this task).
    media_path: std::path::PathBuf,
    /// Where the decode starts.
    spec: PlaybackSpec,
    /// Pause flag, volume, and position shared with the actor.
    control: Arc<PlaybackControl>,
    /// Where the pump reports its outcome.
    tx: mpsc::UnboundedSender<GuildCommand>,
}

/// Decodes one track file through FFmpeg and reports the outcome to the guild
/// actor. The actor decides what an interruption means (retry from the current
/// position using the same file, or advance); the pump itself only decodes
/// and reports. Cancellation by skip/stop/leave/restart aborts this task; the
/// FFmpeg module kills its child, and the temp file is removed when the
/// actor's [`ActiveTrack`] is dropped.
async fn music_pump(source: NativeAudioSource, args: MusicPump) {
    let MusicPump {
        guild_id,
        generation,
        track,
        media_path,
        spec,
        control,
        tx,
    } = args;
    let report = match ffmpeg::pump_response(&media_path, source, spec, control).await {
        Ok(PumpOutcome::TrackFinished) => PumpReport::Finished,
        Ok(PumpOutcome::SourceClosed) => PumpReport::SourceClosed,
        Ok(PumpOutcome::Interrupted(reason)) => {
            warn!(
                %reason,
                guild = %guild_id,
                title = %track.title,
                "Playback was interrupted"
            );
            PumpReport::Interrupted(reason)
        }
        Err(err) => {
            warn!(
                %err,
                guild = %guild_id,
                title = %track.title,
                "FFmpeg music playback failed"
            );
            PumpReport::Failed(err)
        }
    };
    if tx
        .send(GuildCommand::PumpReport { generation, report })
        .is_err()
    {
        warn!("Voice supervisor is gone; dropping a pump report.");
    }
}

/// Ends a session: aborts the pump and closes the LiveKit room.
fn end_session(session: &mut Option<ActiveSession>) {
    if let Some(active) = session.take() {
        active.pump.abort();
        // Best effort: the room close is asynchronous and its failure is not
        // actionable here (the gateway op 4 already tells Fluxer we left).
        let room = active.room;
        tokio::spawn(async move {
            // `Room::close` disconnects with `ClientInitiated`.
            if let Err(err) = room.close().await {
                debug!(%err, "Failed to close the LiveKit room cleanly");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::voice::ytdlp::{FailureKind, MediaFile, ResolveFailure, TempFileError};

    /// An abort handle for a never-completing task, so a `Preparing` or
    /// `ActiveTrack` can be built in a synchronous test.
    fn pending_abort_handle() -> AbortHandle {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        runtime.spawn(std::future::pending::<()>()).abort_handle()
    }

    fn track(title: &str) -> QueuedTrack {
        QueuedTrack {
            source: QueuedSource::YouTube {
                video_id: title.to_string(),
            },
            title: title.to_string(),
            author: "author".to_string(),
            duration_ms: 60_000,
            requester: None,
        }
    }

    /// A Spotify-sourced queued track awaiting its lazy match.
    fn spotify_track(track_id: &str, title: &str) -> QueuedTrack {
        QueuedTrack {
            source: QueuedSource::Spotify {
                track_id: track_id.to_string(),
                isrc: Some(format!("ISRC-{track_id}")),
            },
            title: title.to_string(),
            author: "Artist".to_string(),
            duration_ms: 180_000,
            requester: Some("Thomas".to_string()),
        }
    }

    /// A `Preparing` state for `track` at the state's next generation.
    fn preparing(state: &mut GuildState, title: &str) -> Playback {
        let generation = state.next_generation();
        Playback::Preparing(Preparing {
            generation,
            track: track(title),
            spec: PlaybackSpec::default(),
            retried: false,
            paused: false,
            abort: pending_abort_handle(),
        })
    }

    /// An `ActiveTrack` for `track` with a temp file that does not exist (the
    /// tests never spawn a real decoder). `position_ms` seeds the shared
    /// control's position.
    fn active_track(state: &mut GuildState, title: &str, position_ms: u64) -> ActiveTrack {
        let generation = state.next_generation();
        ActiveTrack {
            generation,
            track: track(title),
            media: MediaSource::File(MediaFile::for_test(std::path::PathBuf::from(
                "/nonexistent/media.bin",
            ))),
            control: PlaybackControl::new(position_ms, state.effective_volume_percent()),
            pump: pending_abort_handle(),
            retried: false,
        }
    }

    /// A `Playing` state for `track` at `position_ms`.
    fn playing(state: &mut GuildState, title: &str, position_ms: u64) -> Playback {
        Playback::Playing(active_track(state, title, position_ms))
    }

    /// A `Paused` state for `track` at `position_ms`.
    fn paused(state: &mut GuildState, title: &str, position_ms: u64) -> Playback {
        Playback::Paused(active_track(state, title, position_ms))
    }

    /// The titles in `state`'s pending queue, in order.
    fn pending_titles(state: &GuildState) -> Vec<&str> {
        state
            .queue
            .pending()
            .iter()
            .map(|t| t.title.as_str())
            .collect()
    }

    /// A `Lookup` state for a never-completing lookup task, so the state-level
    /// lookup bookkeeping can be tested without a live actor or Lavalink.
    fn lookup(
        state: &mut GuildState,
        held: Vec<QueuedTrack>,
    ) -> (Lookup, oneshot::Receiver<String>) {
        let generation = state.next_lookup_generation();
        let (reply, reply_rx) = oneshot::channel();
        (
            Lookup {
                generation,
                prefix: "!".to_string(),
                reply,
                held,
                abort: pending_abort_handle(),
            },
            reply_rx,
        )
    }

    #[test]
    fn a_stale_lookup_generation_is_not_current() {
        let mut state = GuildState::default();
        // No lookup in flight: no generation is current.
        assert!(!state.is_current_lookup(0));
        let (running, _reply) = lookup(&mut state, Vec::new());
        let first = running.generation;
        state.lookup = Some(running);
        assert!(state.is_current_lookup(first));
        // Cancelling bumps the generation, so a result already queued behind
        // the cancel is stale even if the slot were somehow repopulated.
        assert!(state.cancel_lookup(|_| "cancelled".to_string()));
        assert!(state.lookup.is_none());
        assert!(!state.is_current_lookup(first));
        let (second, _reply) = lookup(&mut state, Vec::new());
        let second_generation = second.generation;
        assert_ne!(first, second_generation);
        state.lookup = Some(second);
        assert!(state.is_current_lookup(second_generation));
        assert!(!state.is_current_lookup(first));
    }

    #[test]
    fn cancelling_a_lookup_without_one_is_a_noop() {
        let mut state = GuildState::default();
        let before = state.next_lookup_generation();
        assert!(!state.cancel_lookup(|_| "never sent".to_string()));
        // The generation does not advance when there was nothing to cancel.
        assert_eq!(state.lookup_generation, before);
    }

    #[test]
    fn cancelling_a_lookup_answers_it_and_restores_held_tracks_in_order() {
        let mut state = GuildState::default();
        let (running, mut reply_rx) = lookup(&mut state, vec![track("b"), track("c")]);
        state.lookup = Some(running);
        assert!(state.cancel_lookup(|prefix| format!("{prefix}play cancelled")));
        assert_eq!(
            reply_rx.try_recv().expect("the handler is answered"),
            "!play cancelled"
        );
        assert_eq!(pending_titles(&state), ["b", "c"]);
    }

    #[test]
    fn stale_generations_cannot_advance_the_queue() {
        let mut state = GuildState::default();
        assert!(state.is_current_generation(0));
        let first = state.next_generation();
        assert_eq!(first, 1);
        assert!(state.is_current_generation(first));
        let second = state.next_generation();
        assert_ne!(first, second);
        assert!(!state.is_current_generation(first));
        assert!(state.is_current_generation(second));
    }

    #[test]
    fn a_fresh_guild_state_is_disconnected_and_idle() {
        let state = GuildState::default();
        assert!(!state.is_live());
        assert!(!state.is_joining());
        assert!(state.queue.is_empty());
        assert!(state.pending_reply.is_none());
        assert!(state.pending_play.is_none());
    }

    #[test]
    fn leave_clears_pending_join_and_queue() {
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "a", 0);
        state.queue.push([track("b")]);
        state.pending = Some(PendingJoin {
            id: 1,
            channel_id: Id::new(10),
            prefix: "!".to_string(),
            connecting: false,
            moving: false,
        });
        assert!(state.is_joining());

        let (reply, play) = state.clear_for_leave();
        assert!(reply.is_none());
        assert!(play.is_none());
        assert!(state.queue.is_empty());
        assert!(state.playback.is_idle());
        assert!(!state.is_joining());
        // The generation counter is monotonic and survives a leave so a late
        // pump notification cannot look current.
        let generation = state.next_generation();
        state.clear_for_leave();
        assert!(!state.is_current_generation(generation));
    }

    #[test]
    fn markdown_in_titles_is_escaped() {
        assert_eq!(escape_markdown("plain title"), "plain title");
        assert_eq!(
            escape_markdown("**bold** and _italic_"),
            "\\*\\*bold\\*\\* and \\_italic\\_"
        );
        assert_eq!(
            escape_markdown("a `code` | quote > ~s~"),
            "a \\`code\\` \\| quote \\> \\~s\\~"
        );
        assert_eq!(escape_markdown("[link](x) 1\\"), "\\[link\\](x) 1\\\\");
    }

    #[test]
    fn queue_lines_are_capped_with_a_more_summary() {
        let short = vec!["a".to_string(), "b".to_string()];
        assert_eq!(truncate_queue_lines(&short), "a\nb");

        // Many long lines must not exceed the message limit and must end
        // with an "…and N more" line.
        let many: Vec<String> = (0..200)
            .map(|i| format!("{i}. {}", "x".repeat(40)))
            .collect();
        let out = truncate_queue_lines(&many);
        assert!(
            out.chars().count() <= QUEUE_MESSAGE_CHAR_LIMIT,
            "output is {} chars",
            out.chars().count()
        );
        let last = out.lines().last().unwrap_or_default();
        assert!(last.starts_with("…and "), "last line was {last:?}");
        assert!(last.ends_with(" more track") || last.ends_with(" more tracks"));
        // The first line is kept intact.
        assert!(out.starts_with(&many[0]));
    }

    #[test]
    fn full_queue_note_is_silent_without_drops_and_pluralized_with_them() {
        assert_eq!(full_queue_note(0), "");
        assert_eq!(full_queue_note(1), " (1 track dropped: queue is full)");
        assert_eq!(full_queue_note(3), " (3 tracks dropped: queue is full)");
    }

    #[test]
    fn url_queries_get_the_longer_lookup_timeout() {
        // A URL may be a playlist, which resolves much slower than a search:
        // URLs take the 60 s budget, plain-text searches keep 10 s.
        assert_eq!(
            lookup_timeout("https://www.youtube.com/playlist?list=abc"),
            URL_LOOKUP_TIMEOUT
        );
        assert_eq!(
            lookup_timeout("http://example.com/a.mp3"),
            URL_LOOKUP_TIMEOUT
        );
        assert_eq!(
            lookup_timeout("  https://example.com/x  "),
            URL_LOOKUP_TIMEOUT
        );
        assert_eq!(lookup_timeout("never gonna give you up"), LOOKUP_TIMEOUT);
        assert_eq!(lookup_timeout("ytsearch:daft punk"), LOOKUP_TIMEOUT);
        // The reply budget must cover a pending join plus the URL lookup, so a
        // playlist lookup cannot time out the handler at the same moment the
        // lookup itself gives up.
        assert!(PLAY_REPLY_TIMEOUT > JOIN_TIMEOUT + URL_LOOKUP_TIMEOUT);
    }

    #[test]
    fn the_playlist_reply_prefix_names_the_count_and_the_playlist() {
        assert_eq!(
            playlist_reply_prefix(3, "Big Spotify"),
            "Queued 3 tracks from Big Spotify.\n"
        );
        assert_eq!(
            playlist_reply_prefix(1, "Solo"),
            "Queued 1 track from Solo.\n"
        );
        // The name comes from the music server: markdown in it is escaped.
        assert_eq!(
            playlist_reply_prefix(2, "**mix**"),
            "Queued 2 tracks from \\*\\*mix\\*\\*.\n"
        );
    }

    #[test]
    fn systemic_start_errors_keep_the_track_queued() {
        // A missing/broken yt-dlp, a timeout, an HTTP failure, a failed or
        // truncated download, and a temp-file failure say
        // nothing about the track itself.
        let systemic = [
            MediaError::YtdlpNotStarted,
            MediaError::YtdlpTimeout { seconds: 20 },
            MediaError::OpenTimeout,
            MediaError::HttpStatus {
                status: 403,
                attempts: 4,
            },
            MediaError::DownloadFailed,
            MediaError::DownloadTruncated,
            MediaError::TempFile(TempFileError::Create),
            MediaError::TempFile(TempFileError::Write),
            MediaError::TempFile(TempFileError::Flush),
            MediaError::TempFile(TempFileError::Directory),
            MediaError::Network("connection reset".to_string()),
        ];
        for media in systemic {
            let err = AppError::Media(media.clone());
            assert!(is_systemic_start_error(&err), "{media} must be systemic");
            assert_eq!(media.kind(), FailureKind::Systemic, "{media}");
        }
        // A non-media failure on the start path (a gateway or HTTP error) is
        // also systemic: it says nothing about the track.
        assert!(is_systemic_start_error(&AppError::Config(
            "bad config".to_string()
        )));
    }

    #[test]
    fn track_level_start_errors_drop_the_track() {
        // A track the source refuses (a non-zero yt-dlp exit, a bad video id)
        // or one whose output is not a usable stream URL is about the track:
        // the next track may still play fine.
        let track_level = [
            MediaError::YtdlpExit { code: Some(1) },
            MediaError::YtdlpExit { code: None },
            MediaError::UrlInvalid {
                identifier: "x".to_string(),
            },
            MediaError::ResolveFailed(ResolveFailure::Empty),
            MediaError::ResolveFailed(ResolveFailure::Unparseable),
            MediaError::ResolveFailed(ResolveFailure::Rejected),
        ];
        for media in track_level {
            let err = AppError::Media(media.clone());
            assert!(
                !is_systemic_start_error(&err),
                "{media} must be track-level"
            );
            assert_eq!(media.kind(), FailureKind::Track, "{media}");
        }
        // A bare internal error carries no typed classification: treat it as
        // track-level so a genuinely broken track cannot wedge the queue.
        assert!(!is_systemic_start_error(&AppError::internal(
            "something completely unexpected"
        )));
    }

    #[test]
    fn media_error_messages_name_the_failure_without_the_stream_url() {
        // The user-facing text stays descriptive (the old string markers were
        // the reason a broken yt-dlp drained the queue, but the text itself
        // is still what users read).
        assert_eq!(
            MediaError::HttpStatus {
                status: 403,
                attempts: 4
            }
            .to_string(),
            "The media stream was unavailable (HTTP 403) after 4 attempt(s)"
        );
        assert_eq!(
            MediaError::YtdlpNotStarted.to_string(),
            "yt-dlp could not be started; check that the binary exists and is executable."
        );
        assert_eq!(
            MediaError::YtdlpExit { code: Some(2) }.to_string(),
            "yt-dlp failed to resolve the track (exit code 2)"
        );
        assert_eq!(
            MediaError::YtdlpTimeout { seconds: 20 }.to_string(),
            "yt-dlp timed out after 20 seconds resolving the track"
        );
        assert_eq!(
            MediaError::DownloadFailed.to_string(),
            "The media download failed before the track was complete."
        );
        assert_eq!(
            MediaError::DownloadTruncated.to_string(),
            "The media download was truncated before the track was complete."
        );
        assert_eq!(
            MediaError::TempFile(TempFileError::Create).to_string(),
            "Failed to create the media temp file."
        );
    }

    #[test]
    fn a_stale_prepare_result_is_discarded() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "a");
        assert!(state.is_preparing());
        let stale = state.playback.generation().expect("a generation");

        // Bumping the generation (a skip/stop/new track) invalidates the
        // in-flight prepare, so its result is no longer current.
        let current = state.next_generation();
        assert!(!state.is_current_generation(stale));
        assert!(state.is_current_generation(current));
        assert_ne!(state.playback.generation(), Some(current));
    }

    #[test]
    fn clear_playback_returns_the_track_and_clears_the_slot() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "a");
        let generation = state.playback.generation().expect("a generation");

        let cancelled = state.clear_playback().expect("returns the track");
        assert_eq!(cancelled.title, "a");
        assert!(state.playback.is_idle());
        assert!(state.clear_playback().is_none());
        // The generation moved on, so a late result from the cancelled prepare
        // cannot look current.
        assert!(!state.is_current_generation(generation));
    }

    #[test]
    fn join_ids_are_monotonic_and_only_the_current_join_expires() {
        let mut state = GuildState::default();
        let first = state.next_join_id();
        state.pending = Some(PendingJoin {
            id: first,
            channel_id: Id::new(10),
            prefix: "!".to_string(),
            connecting: false,
            moving: false,
        });
        assert!(state.is_current_join(first));

        let second = state.next_join_id();
        state.pending = Some(PendingJoin {
            id: second,
            channel_id: Id::new(11),
            prefix: "!".to_string(),
            connecting: false,
            moving: true,
        });
        // A timer for the superseded join must not expire the newer one.
        assert!(!state.is_current_join(first));
        assert!(state.is_current_join(second));
    }

    #[test]
    fn a_disconnect_from_a_replaced_session_is_ignored() {
        let mut state = GuildState::default();
        let first = state.next_session_id();
        let second = state.next_session_id();
        assert_ne!(first, second);
        // No session live yet: neither id is current.
        assert!(!state.is_current_session(first));
        assert!(!state.is_current_session(second));
    }

    #[test]
    fn a_track_gets_at_most_one_source_closed_recovery() {
        // No recovery record: the first SourceClosed may try a rejoin.
        assert_eq!(
            source_closed_action(None, "track-a", Some(Id::new(10))),
            SourceClosedAction::Recover(Id::new(10))
        );
        // A recovery was already spent on this track: give up (no loop).
        let spent = SourceRecovery {
            identifier: "track-a".to_string(),
            offset_ms: 12_000,
            was_paused: false,
            pending: false,
        };
        assert_eq!(
            source_closed_action(Some(&spent), "track-a", Some(Id::new(10))),
            SourceClosedAction::GiveUp
        );
        // The same record does not block a different track: it starts clean.
        assert_eq!(
            source_closed_action(Some(&spent), "track-b", Some(Id::new(10))),
            SourceClosedAction::Recover(Id::new(10))
        );
        // No channel to rejoin: never attempt (and never loop).
        assert_eq!(
            source_closed_action(None, "track-a", None),
            SourceClosedAction::GiveUp
        );
    }

    #[test]
    fn a_recovery_resume_applies_only_to_its_own_track_once() {
        let mut state = GuildState::default();
        // Nothing recovering: every start begins at 0:00 and playing.
        assert_eq!(
            state.take_recovery_resume_for("a"),
            RecoveryResume::default()
        );
        assert!(!state.is_recovering());

        state.source_recovery = Some(SourceRecovery {
            identifier: "a".to_string(),
            offset_ms: 83_045,
            was_paused: true,
            pending: true,
        });
        assert!(state.is_recovering());
        // The recovered track resumes from the captured offset, paused, once.
        assert_eq!(
            state.take_recovery_resume_for("a"),
            RecoveryResume {
                offset_ms: 83_045,
                paused: true,
            }
        );
        assert!(!state.is_recovering());
        // A second start (a retry, a skip back) begins at 0:00 playing: the
        // offset and pause were spent, so they cannot leak onto a later start.
        assert_eq!(
            state.take_recovery_resume_for("a"),
            RecoveryResume::default()
        );

        // A different track at the front does not inherit the resume, and the
        // pending flag is still cleared.
        state.source_recovery = Some(SourceRecovery {
            identifier: "a".to_string(),
            offset_ms: 20_000,
            was_paused: true,
            pending: true,
        });
        assert_eq!(
            state.take_recovery_resume_for("b"),
            RecoveryResume::default()
        );
        assert!(!state.is_recovering());
    }

    #[test]
    fn a_recovered_paused_track_is_restored_paused() {
        // The recovery record records whether the track was paused when its
        // source closed, and the prepare that the recovered start launches
        // carries the flag so the started track comes up paused instead of
        // playing a track the user had paused.
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "playing");
        state.source_recovery = Some(SourceRecovery {
            identifier: "playing".to_string(),
            offset_ms: 12_000,
            was_paused: true,
            pending: true,
        });
        let resume = state.take_recovery_resume_for("playing");
        assert!(resume.paused);
        assert_eq!(resume.offset_ms, 12_000);
        state.mark_preparing_paused(resume.paused);
        let Playback::Preparing(preparing) = &state.playback else {
            panic!("expected Preparing");
        };
        assert!(preparing.paused);
        assert_eq!(preparing.spec.offset_ms, 0, "the spec is set by the caller");
    }

    #[test]
    fn a_recovery_record_survives_its_own_track_and_drops_for_the_next() {
        // An automatic recovery replays the same track: the record (which
        // carries the bound) must survive that start, or a track whose source
        // keeps closing would recover forever.
        let mut state = GuildState {
            source_recovery: Some(SourceRecovery {
                identifier: "a".to_string(),
                offset_ms: 5_000,
                was_paused: false,
                pending: false,
            }),
            ..GuildState::default()
        };
        state.note_track_started("a");
        assert!(state.source_recovery.is_some());
        assert_eq!(
            source_closed_action(state.source_recovery.as_ref(), "a", Some(Id::new(10))),
            SourceClosedAction::GiveUp
        );
        // Once a different track starts (the queue advanced), the spent
        // record is stale and is dropped.
        state.note_track_started("b");
        assert!(state.source_recovery.is_none());
        assert_eq!(
            source_closed_action(state.source_recovery.as_ref(), "b", Some(Id::new(10))),
            SourceClosedAction::Recover(Id::new(10))
        );
    }

    #[test]
    fn the_source_recovery_failed_note_names_the_join_command() {
        // After a failed rejoin there is no session, so `!skip` would only say
        // "Not connected": the note names the command that actually works.
        let note = source_recovery_failed_note("!");
        assert!(note.contains("Playback stopped"), "{note}");
        assert!(note.contains("`!join`"), "{note}");
        assert!(!note.contains("skip"), "{note}");
        // The prefix is interpolated, not hard-coded.
        let custom = source_recovery_failed_note(">>");
        assert!(custom.contains("`>>join`"), "{custom}");
        assert!(!custom.contains("skip"), "{custom}");
    }

    #[test]
    fn suspend_playback_requeues_the_current_track() {
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "playing", 0);
        state.queue.push([track("next")]);
        assert!(state.suspend_playback());
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["playing", "next"]);

        // Nothing playing and nothing preparing: nothing to suspend.
        assert!(!state.suspend_playback());
    }

    #[test]
    fn a_suspended_paused_track_is_requeued_once() {
        // A paused track is still the current track; a channel move or
        // room-side disconnect puts it back exactly once (and drops its temp
        // file with the playback state).
        let mut state = GuildState::default();
        state.playback = paused(&mut state, "playing", 12_000);
        state.queue.push([track("next")]);

        assert!(state.suspend_playback());
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn a_preparing_track_is_requeued_once_on_suspend() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "fetching");
        state.queue.push([track("next")]);

        assert!(state.suspend_playback());
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["fetching", "next"]);
    }

    #[test]
    fn displacing_playback_for_prev_queues_the_current_track_once() {
        // `!prev` displaces whatever is playing: the current track is queued
        // once behind the replayed track, never twice.
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "playing", 0);
        state.queue.push([track("next")]);

        assert!(state.displace_playback());
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn displacing_a_fresh_prepare_for_prev_queues_it_once() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "fetching");
        state.queue.push([track("next")]);

        assert!(state.displace_playback());
        assert_eq!(pending_titles(&state), ["fetching", "next"]);
    }

    #[test]
    fn the_playback_enum_has_exactly_one_current_track() {
        // The enum makes aliasing impossible: a track is either idle, being
        // prepared, playing, or paused — never two at once.
        let mut state = GuildState::default();
        assert!(state.playback.track().is_none());
        assert!(state.playback.started_track().is_none());

        state.playback = preparing(&mut state, "fetching");
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("fetching")
        );
        // A track still being prepared has not started: a skip must not record
        // it in the history.
        assert!(state.playback.started_track().is_none());

        state.playback = playing(&mut state, "playing", 0);
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("playing")
        );
        assert_eq!(
            state.playback.started_track().map(|t| t.title.as_str()),
            Some("playing")
        );

        state.playback = paused(&mut state, "paused", 1_000);
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("paused")
        );
        assert_eq!(
            state.playback.started_track().map(|t| t.title.as_str()),
            Some("paused")
        );
    }

    #[test]
    fn pause_and_resume_keep_the_same_temp_file_and_position() {
        // Pause/resume are flag flips on the same ActiveTrack: the temp file
        // is not dropped and the position is not reset, which is what makes
        // them re-download-free.
        let dir = std::env::temp_dir().join(format!(
            "piebot-pause-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("media.bin");
        std::fs::write(&path, b"not real audio").expect("temp file");

        let mut state = GuildState::default();
        let generation = state.next_generation();
        state.playback = Playback::Playing(ActiveTrack {
            generation,
            track: track("playing"),
            media: MediaSource::File(MediaFile::for_test(path.clone())),
            control: PlaybackControl::new(12_000, 100),
            pump: pending_abort_handle(),
            retried: false,
        });

        // Pause: flip the flag, keep the file and the position.
        let Playback::Playing(active) = std::mem::replace(&mut state.playback, Playback::Idle)
        else {
            panic!("expected Playing");
        };
        active.control.set_paused(true);
        state.playback = Playback::Paused(active);
        assert!(state.playback.is_paused());
        assert!(path.exists(), "the temp file must survive a pause");
        assert_eq!(state.position_ms(), Some(12_000));

        // Resume: flip the flag back, still the same file and position.
        let Playback::Paused(active) = std::mem::replace(&mut state.playback, Playback::Idle)
        else {
            panic!("expected Paused");
        };
        active.control.set_paused(false);
        state.playback = Playback::Playing(active);
        assert!(!state.playback.is_paused());
        assert!(path.exists(), "the temp file must survive a resume");
        assert_eq!(state.position_ms(), Some(12_000));

        // Dropping the playback state (skip/stop/leave/track end) deletes the
        // temp file.
        state.clear_playback();
        assert!(
            !path.exists(),
            "clearing playback must delete the temp file"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn volume_changes_apply_to_the_live_control_without_restarting() {
        // A volume change updates the shared control in place; the track, its
        // file, and its position are untouched.
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "playing", 5_000);
        let Playback::Playing(active) = &state.playback else {
            panic!("expected Playing");
        };
        active.control.set_volume_percent(150);
        assert_eq!(active.control.volume_percent(), 150);
        assert_eq!(state.position_ms(), Some(5_000));
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("playing")
        );
    }

    #[test]
    fn a_finished_track_is_recorded_and_no_longer_current() {
        // The finished track goes to history and playback returns to idle, so
        // while the next track prepares the queue never shows the finished one
        // (and `!prev` cannot requeue it twice).
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "finished", 60_000);
        state.queue.push([track("next")]);

        let recorded = state.record_finished_track().expect("a finished track");
        assert_eq!(recorded.title, "finished");
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["next"]);
        assert_eq!(
            state.history.pop().map(|t| t.title),
            Some("finished".to_string())
        );
        // Nothing current: a second finish records nothing.
        assert!(state.record_finished_track().is_none());
    }

    #[test]
    fn track_level_failures_stop_after_the_consecutive_limit() {
        // A queue of broken tracks must not burn through every entry: after
        // MAX_CONSECUTIVE_START_FAILURES track-level failures in a row the
        // actor stops trying.
        let mut state = GuildState::default();
        for attempt in 1..MAX_CONSECUTIVE_START_FAILURES {
            assert!(
                state.record_start_failure(),
                "attempt {attempt} may try the next track"
            );
        }
        assert!(
            !state.record_start_failure(),
            "the limit-th failure must stop the loop"
        );

        // A successful start resets the count.
        state.reset_start_failures();
        assert!(state.record_start_failure());
    }

    #[test]
    fn a_grant_resumes_a_pending_queue_when_nothing_is_current() {
        // After a room-side disconnect the queue is kept with the interrupted
        // track back in `pending` and nothing current: a fresh grant (a
        // `!join` after the drop) must resume it.
        let mut state = GuildState::default();
        state.queue.push([track("kept")]);
        assert!(state.can_resume_queue());

        // A live current track means the queue is already running.
        state.playback = playing(&mut state, "playing", 0);
        assert!(!state.can_resume_queue());

        // An in-flight prepare is already a start.
        state.playback = preparing(&mut state, "kept");
        assert!(!state.can_resume_queue());

        // An empty queue has nothing to resume.
        state.playback = Playback::Idle;
        state.queue = GuildQueue::new();
        assert!(!state.can_resume_queue());
    }

    #[test]
    fn a_systemic_failure_leaves_one_copy_of_the_track() {
        // The systemic-failure branch requeues the track at the front after
        // clearing the playback state: exactly one copy, ahead of the queue.
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "playing");
        state.queue.push([track("next")]);
        let displaced = state.clear_playback().expect("the track");
        state.queue.requeue_front(displaced);
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn track_byline_omits_an_unknown_artist() {
        // A real artist is shown (both parts escaped).
        assert_eq!(
            track_byline("Song *one*", "Rick Astley"),
            "**Song \\*one\\*** by Rick Astley"
        );
        // A placeholder/empty artist omits the `by …` part.
        for author in ["", "unknown", "Unknown Artist"] {
            assert_eq!(track_byline("Song", author), "**Song**");
        }
    }

    #[test]
    fn a_thousand_spotify_entries_queue_without_any_search() {
        // A 1000-entry Spotify playlist decodes to 1000 unmatched entries and
        // queues all of them. There is no Lavalink client in this test, so a
        // search at queue time would be impossible: the load path never
        // searches, the entries are matched lazily when they play.
        let count = 1_000;
        let tracks: Vec<serde_json::Value> = (0..count)
            .map(|i| {
                serde_json::json!({
                    "encoded": format!("enc-sp{i}"),
                    "info": {
                        "identifier": format!("sp{i}"),
                        "isSeekable": true,
                        "author": "Artist",
                        "length": 180_000,
                        "isStream": false,
                        "position": 0,
                        "title": format!("Song {i}"),
                        "uri": "https://example.invalid/track",
                        "artworkUrl": null,
                        "isrc": "USRC17607839",
                        "sourceName": "spotify"
                    },
                    "pluginInfo": {},
                    "userData": null
                })
            })
            .collect();
        let value = serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": { "name": "Big Spotify", "selectedTrack": 0 },
                "tracks": tracks,
                "pluginInfo": {}
            }
        });
        let result: lavalink_rs::model::track::Track =
            serde_json::from_value(value).expect("valid Lavalink response");
        let decoded = decode_load_result(result).expect("decodes");
        assert_eq!(decoded.entries.len(), count);
        let mut queue = GuildQueue::new();
        let outcome = queue.push(decoded.entries);
        assert_eq!(outcome.accepted, count);
        assert_eq!(queue.pending().len(), count);
        assert!(
            queue
                .pending()
                .iter()
                .all(|track| track.video_id().is_none())
        );
    }

    #[test]
    fn only_the_front_entry_is_taken_for_matching() {
        let mut queue = GuildQueue::new();
        queue.push([
            spotify_track("sp1", "One"),
            spotify_track("sp2", "Two"),
            spotify_track("sp3", "Three"),
        ]);
        let next = queue.take_next().expect("the front entry");
        assert_eq!(
            next.source,
            QueuedSource::Spotify {
                track_id: "sp1".to_string(),
                isrc: Some("ISRC-sp1".to_string()),
            }
        );
        // The tracks behind it stay in the queue, untouched and unmatched: only
        // the entry that is being prepared is ever matched.
        assert_eq!(queue.pending().len(), 2);
        assert!(
            queue
                .pending()
                .iter()
                .all(|track| matches!(track.source, QueuedSource::Spotify { .. }))
        );
    }

    #[test]
    fn a_spotify_match_routes_no_match_and_server_failure_differently() {
        let matched = match_decision(SpotifyMatch::Matched("vid1".to_string()));
        assert_eq!(
            matched.expect("a matched track yields its video id"),
            "vid1"
        );
        // No YouTube match: about the track, so the actor drops it.
        let no_match = match_decision(SpotifyMatch::NoMatch).expect_err("no match fails");
        assert!(!no_match.is_systemic());
        assert_eq!(
            failure_disposition(&no_match, true),
            FailureDisposition::TryNext
        );
        // The search never ran: systemic, so the track stays queued.
        let unavailable = match_decision(SpotifyMatch::SearchUnavailable("down".to_string()))
            .expect_err("an unavailable search fails");
        assert!(unavailable.is_systemic());
        assert_eq!(
            failure_disposition(&unavailable, true),
            FailureDisposition::Requeue
        );
    }

    #[test]
    fn unmatched_tracks_stop_at_the_consecutive_failure_cap() {
        // A systemic failure never consumes the cap: it always requeues.
        let systemic = StartFailure::SearchUnavailable("down".to_string());
        assert_eq!(
            failure_disposition(&systemic, false),
            FailureDisposition::Requeue
        );
        // No-match failures are track-level: each one advances the queue until
        // the cap, then the actor stops so the queue is not drained.
        let mut state = GuildState::default();
        let mut attempts = 0;
        loop {
            attempts += 1;
            let may_try_next = state.record_start_failure();
            let disposition = failure_disposition(&StartFailure::NoMatch, may_try_next);
            if disposition == FailureDisposition::Stop {
                break;
            }
            assert_eq!(disposition, FailureDisposition::TryNext);
        }
        assert_eq!(attempts, MAX_CONSECUTIVE_START_FAILURES);
    }

    #[tokio::test]
    async fn clear_playback_aborts_an_in_flight_prepare_search() {
        // The lazy match runs inside the prepare task, so its abort handle
        // covers the search: clearing playback (a skip, stop or leave) cancels
        // the task and with it the in-flight search.
        let mut state = GuildState::default();
        let task = tokio::spawn(std::future::pending::<()>());
        let abort = task.abort_handle();
        let generation = state.next_generation();
        state.playback = Playback::Preparing(Preparing {
            generation,
            track: spotify_track("sp1", "One"),
            spec: PlaybackSpec::default(),
            retried: false,
            paused: false,
            abort,
        });
        let cancelled = state.clear_playback().expect("the preparing track");
        assert_eq!(cancelled.title, "One");
        let joined = task.await;
        assert!(
            joined
                .expect_err("the prepare task must be cancelled")
                .is_cancelled(),
            "the in-flight match must be aborted"
        );
        assert!(state.playback.is_idle());
    }

    #[tokio::test]
    async fn prepare_track_downloads_a_youtube_track_without_searching() {
        // A YouTube track goes straight to the download: with no Lavalink
        // client it still produces a media failure (yt-dlp is missing in this
        // test), never a search failure.
        let cache = ResolveCache::new();
        let ytdlp = YtdlpResolver::new("/nonexistent/yt-dlp").expect("resolver");
        let outcome = prepare_track(&track("video123"), None, &cache, &ytdlp).await;
        assert!(
            matches!(outcome, PreparedOutcome::Failed(StartFailure::Media(_))),
            "a YouTube track must not search"
        );
    }

    #[tokio::test]
    async fn prepare_track_matches_a_memoised_spotify_track_without_lavalink() {
        // A Spotify track already in the memo needs no search either: with no
        // Lavalink client the prepare proceeds straight to the download.
        let cache = ResolveCache::new();
        cache.insert("sp1".to_string(), "cachedVid".to_string());
        let ytdlp = YtdlpResolver::new("/nonexistent/yt-dlp").expect("resolver");
        let outcome = prepare_track(&spotify_track("sp1", "One"), None, &cache, &ytdlp).await;
        assert!(
            matches!(outcome, PreparedOutcome::Failed(StartFailure::Media(_))),
            "a memoised match must not search"
        );
    }

    #[tokio::test]
    async fn prepare_track_reports_an_unavailable_search_for_an_unmatched_track() {
        // A Spotify track that needs a search and has no Lavalink client is a
        // systemic failure (the search could not run), not a no-match.
        let cache = ResolveCache::new();
        let ytdlp = YtdlpResolver::new("/nonexistent/yt-dlp").expect("resolver");
        let outcome = prepare_track(&spotify_track("sp9", "One"), None, &cache, &ytdlp).await;
        assert!(
            matches!(
                outcome,
                PreparedOutcome::Failed(StartFailure::SearchUnavailable(_))
            ),
            "an unmatched track with no search server must stay queued"
        );
    }

    #[test]
    fn skipped_notes_are_silent_at_zero() {
        assert_eq!(skipped_live_note(0), "");
        assert!(skipped_live_note(1).contains("1 live stream skipped"));
        assert!(skipped_live_note(2).contains("2 live streams skipped"));
        assert_eq!(skipped_too_long_note(0), "");
        assert!(skipped_too_long_note(1).contains("1 track longer than 24:00:00 skipped"));
        assert!(skipped_too_long_note(2).contains("2 tracks longer than 24:00:00 skipped"));
    }

    #[test]
    fn guild_states_do_not_share_queue_or_generation() {
        let mut a = GuildState::default();
        let mut b = GuildState::default();
        a.playback = playing(&mut a, "a", 0);
        b.playback = playing(&mut b, "b", 0);
        assert_eq!(a.playback.track().map(|t| t.title.as_str()), Some("a"));
        assert_eq!(b.playback.track().map(|t| t.title.as_str()), Some("b"));
        assert_eq!(a.next_generation(), 2);
        assert_eq!(b.track_generation, 1);
    }

    #[test]
    fn volume_defaults_to_100_and_clamps_at_200() {
        assert_eq!(GuildVolume::default().percent(), 100);
        assert_eq!(GuildVolume::clamped(0).percent(), 0);
        assert_eq!(GuildVolume::clamped(150).percent(), 150);
        assert_eq!(GuildVolume::clamped(200).percent(), 200);
        // Anything above the maximum is clamped.
        assert_eq!(GuildVolume::clamped(255).percent(), 200);
    }

    #[test]
    fn the_blast_overlay_restores_the_volume_setting() {
        // While blasting, the effective gain is the blast level, which is
        // above the `!volume` cap; otherwise it is the guild's setting.
        let volume = GuildVolume::clamped(80);
        assert_eq!(effective_volume_percent(volume, false), 80);
        assert_eq!(effective_volume_percent(volume, true), BLAST_VOLUME_PERCENT);
        assert!(
            effective_volume_percent(volume, true) > u16::from(MAX_VOLUME_PERCENT),
            "the blast gain must exceed the !volume cap"
        );
        // Ending the burst restores the pre-burst setting (never snapshotted:
        // the burst only overlays it).
        assert_eq!(effective_volume_percent(volume, false), 80);

        // The burst ends only when the last 💥 is removed.
        assert!(blast_ends(0));
        assert!(!blast_ends(1));
        assert!(!blast_ends(5));

        // State-level: a first blast flips the overlay on, a second does not
        // re-snapshot, and ending restores the setting unchanged.
        let mut state = GuildState {
            volume: GuildVolume::clamped(80),
            ..GuildState::default()
        };
        assert_eq!(state.effective_volume_percent(), 80);
        assert!(state.start_blast());
        assert_eq!(state.effective_volume_percent(), BLAST_VOLUME_PERCENT);
        assert!(!state.start_blast(), "a second blast must be a no-op");
        assert_eq!(state.volume.percent(), 80, "the setting is never touched");
        assert!(state.end_blast());
        assert_eq!(state.effective_volume_percent(), 80);
        assert!(!state.end_blast(), "ending twice is a no-op");
        // A leave drops the message (and its 💥 reactions) and the burst.
        state.blast = true;
        state.clear_for_leave();
        assert!(!state.blast);
        assert_eq!(state.volume.percent(), 80);
    }

    #[test]
    fn current_spec_tracks_the_offset() {
        let state = GuildState::default();
        let spec = state.current_spec(83_045);
        assert_eq!(spec.offset_ms, 83_045);
    }

    #[test]
    fn position_is_reported_only_for_a_live_decoder() {
        let mut state = GuildState::default();
        // Nothing playing: no position.
        assert_eq!(state.position_ms(), None);

        // A preparing track has no decoder yet.
        state.playback = preparing(&mut state, "fetching");
        assert_eq!(state.position_ms(), None);

        // A playing track reports its control's position.
        state.playback = playing(&mut state, "playing", 5_000);
        assert_eq!(state.position_ms(), Some(5_000));

        // A paused track keeps its frozen position.
        state.playback = paused(&mut state, "paused", 7_500);
        assert_eq!(state.position_ms(), Some(7_500));
    }

    #[test]
    fn pause_keeps_the_track_and_its_position_and_resume_continues_it() {
        // Pause/resume are flag flips on the same ActiveTrack: the track, its
        // temp file, and its position are unchanged across the transition.
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "playing", 12_000);
        state.queue.push([track("next")]);

        // Pausing does not advance the queue: the track stays current and the
        // pending track stays queued.
        let Playback::Playing(active) = std::mem::replace(&mut state.playback, Playback::Idle)
        else {
            panic!("expected Playing");
        };
        active.control.set_paused(true);
        state.playback = Playback::Paused(active);
        assert!(state.playback.is_paused());
        assert_eq!(
            state.playback.track().map(|t| t.title.as_str()),
            Some("playing")
        );
        assert_eq!(state.position_ms(), Some(12_000));
        assert_eq!(state.queue.pending().len(), 1);

        // Resuming flips the flag back without touching the position.
        let Playback::Paused(active) = std::mem::replace(&mut state.playback, Playback::Idle)
        else {
            panic!("expected Paused");
        };
        active.control.set_paused(false);
        state.playback = Playback::Playing(active);
        assert!(!state.playback.is_paused());
        assert_eq!(state.position_ms(), Some(12_000));

        // A room change drops the paused track (and its file) into the queue.
        state.playback = paused(&mut state, "playing", 12_000);
        state.suspend_playback();
        assert!(state.playback.is_idle());
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn leave_clears_playback_history_and_volume_stays_per_guild() {
        let mut state = GuildState {
            volume: GuildVolume::clamped(80),
            ..GuildState::default()
        };
        state.playback = paused(&mut state, "a", 1_000);
        state.history.record(track("old"));
        state.clear_for_leave();
        assert!(state.playback.is_idle());
        assert!(state.history.is_empty());
        // The volume is a guild preference and survives a leave.
        assert_eq!(state.volume.percent(), 80);
    }

    #[test]
    fn history_records_a_finished_track_for_prev() {
        let mut state = GuildState::default();
        state.playback = playing(&mut state, "finished", 0);
        state.history.record(
            state
                .playback
                .track()
                .cloned()
                .expect("a current track to record"),
        );
        assert_eq!(
            state.history.pop().map(|t| t.title),
            Some("finished".to_string())
        );
    }

    #[test]
    fn a_state_with_no_session_wants_no_now_playing_message() {
        let mut state = GuildState::default();
        // Not live and no channel: there is nowhere to post anything.
        assert_eq!(state.wanted_now_playing(), NowPlayingShown::Nothing);

        // Even a channel alone is not enough while the bot is not connected.
        state.notify_channel = Some(Id::new(42));
        assert_eq!(state.wanted_now_playing(), NowPlayingShown::Nothing);
    }

    #[test]
    fn a_playing_track_wants_a_track_view_with_its_requester() {
        let mut state = GuildState {
            notify_channel: Some(Id::new(42)),
            ..GuildState::default()
        };
        // `is_live` is `session.is_some()`, which cannot be built in a unit
        // test (Room/JoinHandle); the view builder is exercised directly.
        let mut playing = track("song");
        playing.requester = Some("Thomas".to_string());
        state.playback = Playback::Playing(ActiveTrack {
            generation: state.next_generation(),
            track: playing,
            media: MediaSource::File(MediaFile::for_test(std::path::PathBuf::from(
                "/nonexistent/media.bin",
            ))),
            control: PlaybackControl::new(0, state.effective_volume_percent()),
            pump: pending_abort_handle(),
            retried: false,
        });
        let view = state.now_playing_view().expect("a view");
        assert_eq!(view.track.title, "song");
        assert_eq!(view.track.requester.as_deref(), Some("Thomas"));
        assert!(!view.paused);
        assert!(!view.loading);
        assert_eq!(view.queue_depth, 0);
    }

    #[test]
    fn a_queued_track_is_counted_and_a_pause_is_shown() {
        let mut state = GuildState::default();
        state.playback = paused(&mut state, "song", 3_500);
        state.queue.push([track("next"), track("later")]);
        let view = state.now_playing_view().expect("a view");
        assert!(view.paused);
        assert_eq!(view.paused_position_ms, Some(3_500));
        assert_eq!(view.queue_depth, 2);
        // While paused, the track stays current (the queue does not advance).
        assert!(state.playback.track().is_some());
    }

    #[test]
    fn a_preparing_track_is_shown_as_loading() {
        let mut state = GuildState::default();
        state.playback = preparing(&mut state, "fetching");
        let view = state.now_playing_view().expect("a view");
        assert_eq!(view.track.title, "fetching");
        assert!(view.loading);
        assert!(!view.paused);
    }

    #[test]
    fn the_view_carries_the_blast_overlay() {
        let mut state = GuildState {
            notify_channel: Some(Id::new(42)),
            ..GuildState::default()
        };
        state.playback = playing(&mut state, "song", 0);
        let view = state.now_playing_view().expect("a view");
        assert!(!view.blasting);
        assert_eq!(view.volume_percent, DEFAULT_VOLUME_PERCENT);

        assert!(state.start_blast());
        let view = state.now_playing_view().expect("a view");
        assert!(view.blasting, "the view must reflect the active blast");
        // The setting underneath is untouched: the card only shows the funny
        // blast display, the `!volume` value stays what it was.
        assert_eq!(view.volume_percent, DEFAULT_VOLUME_PERCENT);

        assert!(state.end_blast());
        let view = state.now_playing_view().expect("a view");
        assert!(
            !view.blasting,
            "ending the blast restores the normal volume"
        );
    }

    #[test]
    fn nothing_playing_or_loading_is_the_idle_card() {
        let state = GuildState {
            notify_channel: Some(Id::new(42)),
            ..GuildState::default()
        };
        assert!(state.now_playing_view().is_none());
        // With a session the wanted state would be Idle; without one it is
        // Nothing, so the idle card is only reachable through a live session.
        assert_eq!(state.wanted_now_playing(), NowPlayingShown::Nothing);
    }

    #[test]
    fn clearing_for_leave_forgets_the_now_playing_message_and_channel() {
        let mut state = GuildState {
            notify_channel: Some(Id::new(42)),
            now_playing_message: Some(NowPlayingMessage {
                channel_id: Id::new(42),
                message_id: Id::new(7),
            }),
            now_playing_rendered: NowPlayingShown::Idle,
            ..GuildState::default()
        };
        state.clear_for_leave();
        assert!(state.notify_channel.is_none());
        assert!(state.now_playing_message.is_none());
        assert_eq!(state.now_playing_rendered, NowPlayingShown::Nothing);
    }

    #[test]
    fn playback_notes_prefer_the_command_channel_over_the_system_channel() {
        let command = Id::new(42);
        let system = Id::new(7);
        // Errors and notes for a command go back to the channel the command
        // was run in (`!play`'s channel), not the guild's general/system chat.
        assert_eq!(note_channel_for(Some(command), Some(system)), Some(command));
        assert_eq!(note_channel_for(Some(command), None), Some(command));
        // Without a known command channel the system channel is the fallback.
        assert_eq!(note_channel_for(None, Some(system)), Some(system));
        assert_eq!(note_channel_for(None, None), None);
    }

    #[test]
    fn reaction_controls_require_the_reactor_to_be_in_the_bot_channel() {
        let channel = Id::new(42);
        let message = Id::new(7);
        let current = Some(NowPlayingMessage {
            channel_id: channel,
            message_id: message,
        });
        let skip = Emoji::Default(now_playing::SKIP_EMOJI.to_string());

        // The voice-presence rule: same channel, some channel, multiple some
        // channels would be wrong — only the same channel is allowed.
        assert!(same_voice_channel(Some(Id::new(9)), Some(Id::new(9))));
        assert!(!same_voice_channel(Some(Id::new(8)), Some(Id::new(9))));
        // Not in voice, or the bot not connected: no control.
        assert!(!same_voice_channel(None, Some(Id::new(9))));
        assert!(!same_voice_channel(Some(Id::new(9)), None));
        assert!(!same_voice_channel(None, None));

        // The gate is checked only after the message/emoji match: a control
        // emoji on our message from the bot's own channel is a control, and
        // a reactor elsewhere never gets past `same_voice_channel`.
        assert!(control_action_for(current, message, channel, &skip).is_some());
    }

    #[test]
    fn session_channel_reports_the_live_session_channel_only() {
        let mut state = GuildState::default();
        // No session: nothing for the presence gate to compare against.
        assert_eq!(state.session_channel(), None);
        // A pending join has no channel yet (`session` is still `None`).
        state.pending = Some(PendingJoin {
            id: 1,
            channel_id: Id::new(10),
            prefix: "!".to_string(),
            connecting: false,
            moving: false,
        });
        assert_eq!(state.session_channel(), None);
    }

    #[test]
    fn reaction_controls_only_match_the_current_now_playing_message() {
        let channel = Id::new(42);
        let message = Id::new(7);
        let current = Some(NowPlayingMessage {
            channel_id: channel,
            message_id: message,
        });
        let skip = Emoji::Default(now_playing::SKIP_EMOJI.to_string());

        // The current message + a control emoji: an action.
        assert_eq!(
            control_action_for(current, message, channel, &skip),
            Some(ControlAction::Skip)
        );
        // The shuffle control maps to its own action on the same message.
        let shuffle = Emoji::Default(now_playing::SHUFFLE_EMOJI.to_string());
        assert_eq!(
            control_action_for(current, message, channel, &shuffle),
            Some(ControlAction::Shuffle)
        );
        assert_eq!(
            control_action_for(current, Id::new(8), channel, &shuffle),
            None
        );
        // A different message id or channel id: not ours.
        assert_eq!(
            control_action_for(current, Id::new(8), channel, &skip),
            None
        );
        assert_eq!(
            control_action_for(current, message, Id::new(43), &skip),
            None
        );
        // A non-control emoji on our message: not a control.
        assert_eq!(
            control_action_for(current, message, channel, &Emoji::Default("🎉".to_string())),
            None
        );
        // The 💥 easter egg is recognised on our message (it is not one of the
        // controls the bot adds, but a user adding it still gets the action).
        let blast = Emoji::Default(now_playing::BLAST_EMOJI.to_string());
        assert_eq!(
            control_action_for(current, message, channel, &blast),
            Some(ControlAction::Blast)
        );
        // ... and it still needs the right message: another message is ignored.
        assert_eq!(
            control_action_for(current, Id::new(8), channel, &blast),
            None
        );
        // No now-playing message at all: nothing to control.
        assert_eq!(control_action_for(None, message, channel, &skip), None);
    }

    /// Aborting a silence pump leaves a rejected-capture window behind: the
    /// next capture of a bare `capture_frame` fails while the aborted pump's
    /// completion callback is still pending, and `capture_with_retry` rides it
    /// out. Returns `(retry_failures, bare_failures)` over `ITERATIONS`.
    async fn capture_rejections_after_abort() -> (u32, u32) {
        const ITERATIONS: u32 = 100;
        let source = NativeAudioSource::new(
            AudioSourceOptions {
                echo_cancellation: false,
                noise_suppression: false,
                auto_gain_control: false,
            },
            SAMPLE_RATE,
            NUM_CHANNELS,
            200,
        );
        let frame = AudioFrame {
            data: vec![0i16; ffmpeg::FRAME_SAMPLES * NUM_CHANNELS as usize].into(),
            sample_rate: SAMPLE_RATE,
            num_channels: NUM_CHANNELS,
            samples_per_channel: ffmpeg::FRAME_SAMPLES as u32,
        };

        let mut retry_failures = 0;
        let mut bare_failures = 0;
        for _ in 0..ITERATIONS {
            let handle = tokio::spawn(silence_pump(source.clone()));
            tokio::time::sleep(Duration::from_millis(40)).await;
            handle.abort();
            let _ = handle.await;
            source.clear_buffer();

            if !ffmpeg::capture_with_retry(&source, &frame).await {
                retry_failures += 1;
            }
            source.clear_buffer();

            // The control: a bare capture right after the abort.
            let handle = tokio::spawn(silence_pump(source.clone()));
            tokio::time::sleep(Duration::from_millis(40)).await;
            handle.abort();
            let _ = handle.await;
            source.clear_buffer();

            if source.capture_frame(&frame).await.is_err() {
                bare_failures += 1;
            }
            source.clear_buffer();
        }
        (retry_failures, bare_failures)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn capture_with_retry_survives_an_aborted_pump() {
        let (retry_failures, bare_failures) = capture_rejections_after_abort().await;
        assert_eq!(retry_failures, 0, "the retry path must never give up");
        assert!(
            bare_failures > 0,
            "expected a bare capture to be rejected after an abort"
        );
    }
}
