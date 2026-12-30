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
            self, DEFAULT_VOLUME_PERCENT, MAX_VOLUME_PERCENT, NUM_CHANNELS, PlaybackProgress,
            PlaybackSpec, PumpOutcome, SAMPLE_RATE,
        },
        lavalink::{LavalinkClient, normalize_identifier},
        livekit_connect::{self, LiveKitConnectConfig},
        now_playing::{self, ControlAction, NowPlayingMessage, NowPlayingView},
        queue::{
            DecodedTracks, GuildQueue, MAX_PLAYLIST_TRACKS, QueuedTrack, TrackHistory,
            decode_load_result, format_duration, is_supported_source,
        },
        ytdlp::{MediaError, MediaFile, YtdlpResolver},
    },
};

/// How long a command handler waits for its guild actor to answer before
/// replying "timed out" (the actor may be waiting on a grant, a Lavalink
/// lookup, or a LiveKit connect).
const REPLY_TIMEOUT: Duration = Duration::from_secs(15);

/// How long one network step (a media-stream open, a LiveKit connect, a
/// gateway op 4) may take before it is abandoned. Each guild has its own
/// actor, so this bounds the actor's own latency without affecting any other
/// guild. Media fetches run in a prepare task off the actor, so a slow
/// download no longer stalls the actor at all.
const NETWORK_TIMEOUT: Duration = Duration::from_secs(20);
/// How long a media prepare may take: `open_audio_stream` resolves the stream
/// URL with yt-dlp, and an extractor-failure retry may run a 60 s self-update
/// first. Kept above that so an update+retry is not reported as a timeout.
const MEDIA_OPEN_TIMEOUT: Duration = Duration::from_secs(120);
/// How long a Lavalink lookup for `!play` may occupy the actor. Kept below
/// [`REPLY_TIMEOUT`] so a slow search cannot make `!play` report a timeout.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);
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
    /// `!playlist save <name>`: snapshot the queue (now-playing first, then
    /// pending) so the command can store it.
    QueueSnapshot {
        /// Answers with the snapshot, or `None` when the guild has no live
        /// voice session or nothing is playing/queued.
        reply: oneshot::Sender<Option<Vec<QueuedTrack>>>,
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
    /// The pump finished a track (stream EOF, or a retry could not recover an
    /// interruption); advance the queue. `generation` discards stale
    /// notifications from pumps that were already replaced (skip/stop/new
    /// track).
    TrackFinished {
        /// The generation of the track that ended.
        generation: u64,
    },
    /// A prepare task finished resolving and downloading a track. `generation`
    /// discards a result whose prepare was cancelled (`!skip`, `!stop`,
    /// `!leave`) or replaced before it arrived.
    Prepared {
        /// The generation the prepare was spawned for.
        generation: u64,
        /// The fetched media, or why the fetch failed.
        result: Result<MediaFile>,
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
    ReactionControl {
        /// The message the reaction was added to.
        message_id: Id<MessageMarker>,
        /// The channel the message is in.
        channel_id: Id<ChannelMarker>,
        /// The user who reacted (guaranteed not the bot).
        user_id: Id<UserMarker>,
        /// The reaction emoji as the gateway reported it.
        emoji: Emoji,
        /// Whether the actor accepted the reaction as its control surface, or
        /// why it declined (for the debug log).
        reply: oneshot::Sender<ReactionOutcome>,
    },
}

/// What the actor did with a reaction on a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReactionOutcome {
    /// The reaction was on the current now-playing message and a control
    /// action was performed; the reaction handler should clear the user's
    /// reaction so the control can be tapped again.
    Handled,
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
                    ytdlp: self.ytdlp.clone(),
                    livekit: self.livekit.clone(),
                    tx: tx.clone(),
                    state: GuildState::default(),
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
        await_reply(reply_rx).await
    }

    /// Asks the supervisor for the current queue of `guild_id`: the track
    /// playing (or being prepared) first, then the pending tracks in queue
    /// order. Answers `None` when the guild has no live voice session or
    /// nothing is playing/queued. Used by `!playlist save`.
    ///
    /// An actor for a guild that has never been voiced in is not spawned: the
    /// answer is `None` (there is nothing to save).
    pub async fn queue_snapshot(&self, guild_id: Id<GuildMarker>) -> Option<Vec<QueuedTrack>> {
        let tx = self.existing_sender(guild_id)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        if tx
            .send(GuildCommand::QueueSnapshot { reply: reply_tx })
            .is_err()
        {
            return None;
        }
        match tokio::time::timeout(REPLY_TIMEOUT, reply_rx).await {
            Ok(Ok(snapshot)) => snapshot,
            _ => None,
        }
    }

    /// Asks the supervisor to enqueue the tracks of a saved playlist in
    /// `guild_id` and waits for the reply (`!playlist play <name>`).
    ///
    /// `tracks` are built by the command handler from the stored playlist
    /// rows (their YouTube `identifier` plus the saved display metadata); the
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
}

/// Waits for a command reply, bounded by [`REPLY_TIMEOUT`].
async fn await_reply(reply_rx: oneshot::Receiver<String>) -> String {
    match tokio::time::timeout(REPLY_TIMEOUT, reply_rx).await {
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
    /// The track being prepared. When [`current`](Self::current) is false this
    /// track came out of `GuildQueue::pending` and is not marked as playing
    /// yet; when it is true the track is already the queue's `now_playing`
    /// (a resume, restart, or volume change re-preparing it), so the prepare
    /// must not `start` it a second time.
    track: QueuedTrack,
    /// Where in the track the decode starts and how loud it plays. A resumed,
    /// restarted, or volume-adjusted track carries its own offset/volume here.
    spec: PlaybackSpec,
    /// Whether this prepare is for the track that is already `now_playing`.
    /// Set for a re-prepare (resume, restart, volume change); false for a
    /// fresh start taken from `pending`.
    current: bool,
    /// Aborted by `!skip`, `!stop`, `!leave`, or a newer start.
    abort: AbortHandle,
}

/// A cancelled prepare: the track it was fetching, and whether that track was
/// already the queue's `now_playing` (a re-prepare) rather than a pending
/// track taken out of the queue.
struct CancelledPrepare {
    /// The track the cancelled prepare was fetching.
    track: QueuedTrack,
    /// Whether the track is still `now_playing` (it is not in `pending`).
    current: bool,
}

/// A track paused mid-playback: the pump was aborted (which deletes the
/// downloaded media) and only the position needed to resume a fresh decode is
/// remembered. The track itself stays as the queue's `now_playing`, so the
/// queue does not advance while paused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PausedTrack {
    /// How far into the track playback stopped, in milliseconds (the number
    /// of 20 ms frames the paused pump had published).
    position_ms: u64,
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

/// What one start attempt did: the track whose preparation was launched, if
/// any, and one user-facing message per track dropped on the way.
#[derive(Debug, Default)]
struct StartOutcome {
    /// The track moved to the preparing state (its media is being fetched).
    started: Option<QueuedTrack>,
    /// Messages describing tracks dropped because they can never play.
    failures: Vec<String>,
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
    /// The in-flight track preparation, if any: the track is neither playing
    /// nor queued waiting for a start — it is being fetched.
    preparing: Option<Preparing>,
    /// The music queue for this guild.
    queue: GuildQueue,
    /// The bounded record of tracks that finished playing, for `!prev`.
    history: TrackHistory,
    /// The pause position of the current track, when playback is paused. The
    /// paused track stays the queue's `now_playing`, so the queue does not
    /// advance while paused.
    paused: Option<PausedTrack>,
    /// This guild's playback volume.
    volume: GuildVolume,
    /// Live playback position of the running music pump, read when a command
    /// needs "where are we now" (pause, volume change, restart). `None` while
    /// no music pump is running (idle, preparing, or paused).
    progress: Option<Arc<PlaybackProgress>>,
    /// Incremented every time a track start (or prepare) is launched; pump
    /// tasks and prepare results carry their generation so stale notifications
    /// are discarded.
    track_generation: u64,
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

    /// Whether a join is waiting for its grant.
    fn is_joining(&self) -> bool {
        self.pending.is_some()
    }

    /// Whether a fresh grant should resume the queue: nothing is playing or
    /// being prepared, but tracks are waiting (the queue kept across a
    /// room-side disconnect, or a track suspended by a channel move).
    fn can_resume_queue(&self) -> bool {
        !self.is_preparing()
            && self.queue.now_playing().is_none()
            && !self.queue.pending().is_empty()
    }

    /// The track-finish transition: records the finished (current) track in
    /// the history for `!prev` and clears it from `now_playing`, so the queue
    /// never shows a finished track as current while the next one prepares.
    /// Returns the finished track, if there was one.
    fn record_finished_track(&mut self) -> Option<QueuedTrack> {
        let finished = self.queue.now_playing().cloned()?;
        self.history.record(finished.clone());
        self.queue.clear_current();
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
    fn is_preparing(&self) -> bool {
        self.preparing.is_some()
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

    /// Aborts the in-flight prepare (if any) and returns the track it was
    /// fetching (plus whether that track is already `now_playing`), so the
    /// caller can re-queue it exactly once. The generation is bumped so a
    /// prepare result already queued for delivery is discarded.
    fn cancel_prepare(&mut self) -> Option<CancelledPrepare> {
        let preparing = self.preparing.take()?;
        preparing.abort.abort();
        self.next_generation();
        Some(CancelledPrepare {
            track: preparing.track,
            current: preparing.current,
        })
    }

    /// Puts the playing and/or preparing track back at the front of the queue,
    /// each exactly once, with the preparing track ahead of the displaced
    /// current one (it was next). Returns whether anything was put back.
    ///
    /// A re-prepare of the current track (resume/volume/restart) is the same
    /// track in both `now_playing` and `preparing`: it is requeued once, not
    /// twice. This is the shared core of `!prev` and of a room-side
    /// disconnect/move.
    fn displace_playback(&mut self) -> bool {
        let current = self.queue.now_playing().cloned();
        let cancelled = self.cancel_prepare();
        self.queue.clear_current();
        let mut displaced = false;
        if let Some(current) = current {
            self.queue.requeue_front(current);
            displaced = true;
        }
        if let Some(cancelled) = cancelled {
            // The cancelled prepare's track is the same track as `current`
            // when it was a re-prepare; it was already requeued above.
            if !(cancelled.current && displaced) {
                self.queue.requeue_front(cancelled.track);
            }
            displaced = true;
        }
        displaced
    }

    /// Puts any playing or preparing track back at the front of the queue (a
    /// room-side disconnect or a channel move interrupted it) so it can be
    /// restarted on the next/current room. Returns whether anything was put
    /// back.
    fn suspend_playback(&mut self) -> bool {
        let resumed = self.displace_playback();
        // A track interrupted by a room change restarts from its beginning on
        // the new room; the pause position (if any) belongs to the old room.
        self.paused = None;
        self.progress = None;
        // Invalidate the old pump: it belongs to a room that no longer exists.
        self.next_generation();
        resumed
    }

    /// The playback position a fresh decode should start at for the current
    /// track: the pause position when paused, otherwise the live pump's
    /// position (0 when no music pump is running).
    fn resume_position_ms(&self) -> u64 {
        self.paused
            .map(|paused| paused.position_ms)
            .or_else(|| {
                self.progress
                    .as_ref()
                    .map(|progress| progress.position_ms())
            })
            .unwrap_or(0)
    }

    /// The playback spec for a decode of `track` starting at its current
    /// position (a pause, volume change, or restart resume).
    fn current_spec(&self, offset_ms: u64) -> PlaybackSpec {
        PlaybackSpec {
            offset_ms,
            volume_percent: self.volume.percent(),
        }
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

    /// The `!leave` transition: drops the pending join and clears the queue,
    /// returning the pending join/play replies so the caller can signal that
    /// the join was cancelled. The live session (if any) is ended by the
    /// caller, because closing the LiveKit room is async.
    fn clear_for_leave(&mut self) -> (Option<oneshot::Sender<String>>, Option<PendingPlay>) {
        // Invalidate any in-flight track before the queue is dropped, so a
        // `TrackFinished` already queued behind this `!leave` is discarded
        // rather than advancing a session that no longer exists.
        self.next_generation();
        if let Some(preparing) = self.preparing.take() {
            preparing.abort.abort();
        }
        self.pending = None;
        self.queue = GuildQueue::new();
        self.history.clear();
        self.paused = None;
        self.progress = None;
        // The now-playing message belongs to the session that is ending: the
        // caller deletes it and these slots start fresh.
        self.notify_channel = None;
        self.now_playing_message = None;
        self.now_playing_rendered = NowPlayingShown::Nothing;
        (self.pending_reply.take(), self.pending_play.take())
    }

    /// The queue snapshot `!playlist save` stores: the track playing now (or
    /// the one being prepared, when nothing is playing yet) first, then the
    /// pending tracks in queue order. `None` when the queue is empty — there
    /// is nothing to save.
    ///
    /// The snapshot is intentionally taken from the queue state alone (not
    /// the live session): after a room-side disconnect the queue is kept, and
    /// saving it is still useful. A guild that never had a voice actor has no
    /// queue at all and yields `None` at the manager level.
    fn queue_snapshot(&self) -> Option<Vec<QueuedTrack>> {
        let mut tracks = Vec::new();
        if let Some(now) = self.queue.now_playing() {
            tracks.push(now.clone());
        } else if let Some(preparing) = self.preparing.as_ref() {
            tracks.push(preparing.track.clone());
        }
        tracks.extend(self.queue.pending().iter().cloned());
        if tracks.is_empty() {
            None
        } else {
            Some(tracks)
        }
    }

    /// Builds the now-playing view from the current state: the paused track if
    /// paused, the track being prepared if loading, otherwise the playing
    /// track. `None` when nothing is playing or loading (the idle view).
    fn now_playing_view(&self) -> Option<NowPlayingView> {
        let (track, paused_position_ms) = if let Some(paused) = self.paused {
            let track = self.queue.now_playing()?.clone();
            (track, Some(paused.position_ms))
        } else if let Some(preparing) = self.preparing.as_ref() {
            (preparing.track.clone(), None)
        } else {
            (self.queue.now_playing()?.clone(), None)
        };
        Some(NowPlayingView {
            track,
            paused: paused_position_ms.is_some(),
            loading: paused_position_ms.is_none() && self.preparing.is_some(),
            paused_position_ms,
            volume_percent: self.volume.percent(),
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
                GuildCommand::QueueSnapshot { reply } => {
                    let _ = reply.send(self.handle_queue_snapshot());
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
                GuildCommand::TrackFinished { generation } => {
                    self.handle_track_finished(generation);
                    self.sync_now_playing().await;
                }
                GuildCommand::Prepared { generation, result } => {
                    self.handle_prepared(generation, result);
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
                    emoji,
                    reply,
                } => {
                    let outcome =
                        self.handle_reaction_control(message_id, channel_id, user_id, &emoji);
                    // Answer the reaction handler first so it can clear the
                    // user's tap without waiting on the now-playing edit.
                    let _ = reply.send(outcome);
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
    /// current now-playing message and the emoji is a control, performs the
    /// same action as the equivalent prefix command (through the same handler
    /// functions, so `!pause` and ⏯ cannot drift apart) and reports `Handled`
    /// so the reaction handler clears the user's reaction.
    ///
    /// `user_id` carries the reactor's id (logged today, no permission checks:
    /// any user may drive playback, matching the prefix commands).
    fn handle_reaction_control(
        &mut self,
        message_id: Id<MessageMarker>,
        channel_id: Id<ChannelMarker>,
        user_id: Id<UserMarker>,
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
        let prefix = self.state.prefix.clone();
        // A pause control toggles: pause when playing, resume when paused.
        let reply = match action {
            ControlAction::PauseResume => {
                if self.state.paused.is_some() {
                    self.handle_resume(&prefix)
                } else {
                    self.handle_pause(&prefix)
                }
            }
            ControlAction::Skip => self.handle_skip(&prefix),
            ControlAction::Prev => self.handle_prev(&prefix),
            ControlAction::Restart => self.handle_restart(&prefix),
            ControlAction::Stop => self.handle_stop(&prefix),
        };
        debug!(
            guild = %self.guild_id,
            %user_id,
            ?action,
            %reply,
            "Now-playing reaction control acted"
        );
        ReactionOutcome::Handled
    }

    /// Adds the control reactions to a freshly posted now-playing message,
    /// best effort: a failed add only means one control is missing. The
    /// message id is already stored, so a failure here never orphans the
    /// message.
    ///
    /// The adds run concurrently in a detached task under one overall
    /// [`NOTE_TIMEOUT`] budget, so posting the now-playing card never holds
    /// the guild actor for five serial round-trips.
    fn add_control_reactions(
        &self,
        ctx: &Context,
        channel_id: Id<ChannelMarker>,
        message_id: Id<MessageMarker>,
    ) {
        let guild_id = self.guild_id;
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let mut set = tokio::task::JoinSet::new();
            for emoji in now_playing::CONTROL_EMOJIS {
                let ctx = ctx.clone();
                set.spawn(async move {
                    now_playing::add_control_reaction(&ctx, channel_id, message_id, emoji).await;
                });
            }
            // One overall budget: dropping the set on timeout aborts any add
            // still in flight, so a stuck HTTP call cannot leak tasks.
            if tokio::time::timeout(NOTE_TIMEOUT, async {
                while set.join_next().await.is_some() {}
            })
            .await
            .is_err()
            {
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
                    // held tracks follow it.
                    let held = self.state.queue.drain_pending();
                    self.do_pending_play(play).await;
                    if !held.is_empty() {
                        self.state.queue.push(held);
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
                if let Some(reply) = reply {
                    let _ = reply.send(format!("Failed to connect to the voice server: {err}"));
                }
                if let Some(play) = play {
                    play.send_reply(format!("Failed to connect to the voice server: {err}"));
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
    }

    /// Runs a play request once the guild has a live session: a query is
    /// resolved through Lavalink, a saved playlist's tracks are queued as-is.
    async fn do_pending_play(&mut self, req: PendingPlay) {
        match req {
            PendingPlay::Query(req) => self.do_play(req).await,
            PendingPlay::Tracks(req) => self.do_play_tracks(req).await,
        }
    }

    /// Resolves `req.query` through Lavalink, queues the tracks, and starts
    /// playback if nothing is playing. Requires a live session in this guild.
    ///
    /// The track start itself is asynchronous (the prepare task fetches the
    /// media off this actor), so the reply names the track that is being
    /// prepared instead of waiting for the download to finish.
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

        // Resolve the query into tracks (search prefix for non-URLs).
        let identifier = normalize_identifier(&req.query);
        let body =
            match tokio::time::timeout(LOOKUP_TIMEOUT, lavalink.load_tracks(&identifier)).await {
                Ok(Ok(body)) => body,
                Ok(Err(err)) => {
                    let _ = req
                        .reply
                        .send(format!("Failed to reach the music server: {err}"));
                    return;
                }
                Err(_) => {
                    let _ = req.reply.send(
                        "The music server timed out; please try again in a moment.".to_string(),
                    );
                    return;
                }
            };
        let decoded = match decode_load_result(body) {
            Ok(decoded) => decoded,
            Err(msg) => {
                let _ = req.reply.send(msg);
                return;
            }
        };
        let DecodedTracks {
            tracks,
            truncated,
            skipped_live,
        } = decoded;
        if tracks.is_empty() {
            let _ = req.reply.send("No results found.".to_string());
            return;
        }
        // Stamp the requester on every queued track so the now-playing embed
        // credits whoever queued it (and `!prev` keeps the credit).
        let requester = req.requester.clone();
        let tracks: Vec<QueuedTrack> = tracks
            .into_iter()
            .map(|track| QueuedTrack {
                requester: requester.clone(),
                ..track
            })
            .collect();
        let dropped_notes = format!(
            "{}{}",
            truncated_note(truncated),
            skipped_live_note(skipped_live)
        );

        let reply_msg = self.queue_tracks_and_reply(tracks, &dropped_notes);
        let _ = req.reply.send(reply_msg);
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

        let reply_msg = self.queue_tracks_and_reply(tracks, "");
        let _ = req.reply.send(reply_msg);
    }

    /// Pushes `tracks` into this guild's queue and builds the reply: starts
    /// playback immediately when nothing is playing or being prepared,
    /// otherwise queues behind the current track. `extra_notes` is appended to
    /// the reply (the `!play` decode notes). Returns the reply text; the caller
    /// answers the waiting command handler.
    fn queue_tracks_and_reply(&mut self, tracks: Vec<QueuedTrack>, extra_notes: &str) -> String {
        // If nothing is playing or being prepared, start the first track now;
        // otherwise everything queues behind the current track.
        let idle = self.state.queue.now_playing().is_none() && !self.state.is_preparing();
        if idle {
            let dropped = self.state.queue.push(tracks).dropped;
            let outcome = self.kick_start();
            match outcome.started {
                Some(track) => {
                    let extra = if self.state.queue.pending().is_empty() {
                        String::new()
                    } else {
                        format!(" (+{} more queued)", self.state.queue.pending().len())
                    };
                    format!(
                        "Starting: **{}** by {} (`{}`){extra}{}{}{extra_notes}",
                        track.title,
                        track.author,
                        format_duration(track.duration_ms),
                        failed_tracks_note(&outcome.failures),
                        full_queue_note(dropped),
                    )
                }
                None => {
                    self.play_idle_silence();
                    let reason = if outcome.failures.is_empty() {
                        "no playable tracks".to_string()
                    } else {
                        outcome.failures.join("; ")
                    };
                    format!(
                        "Failed to start playback: {reason}{}{extra_notes}",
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
            } else {
                format!(
                    "{}{}{extra_notes}",
                    match extra {
                        0 => format!("Queued: **{}** by {}.", first.title, first.author),
                        n => format!(
                            "Queued **{}** by {} and {n} more track{}.",
                            first.title,
                            first.author,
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
        let skipped_title = self
            .state
            .preparing
            .as_ref()
            .map(|p| p.track.title.clone())
            .or_else(|| self.state.queue.now_playing().map(|now| now.title.clone()));
        if skipped_title.is_none() && self.state.queue.pending().is_empty() {
            return format!(
                "Nothing is playing. Start something with `{prefix}play <query>`, or `{prefix}leave` to disconnect."
            );
        };

        // Abort the in-flight prepare (its track is the one being skipped) and
        // the current pump, and bump the generation so a prepare result already
        // queued behind this `!skip` is discarded.
        self.abort_prepare();
        if let Some(session) = self.state.session.as_mut() {
            session.pump.abort();
            session.source.clear_buffer();
        }
        // A skipped track was played (partly), so remember it for `!prev`.
        // `now_playing` is only set for a track that actually started (a
        // finished track is cleared by `handle_track_finished`), so a skip
        // during a fresh prepare records nothing and a skip during a
        // re-prepare records the track that was playing.
        if let Some(now) = self.state.queue.now_playing().cloned() {
            self.state.history.record(now);
        }
        // Pausing does not survive a skip: the skipped track is gone.
        self.state.paused = None;
        self.state.progress = None;
        self.state.queue.clear_current();

        let outcome = self.kick_start();
        let note = failed_tracks_note(&outcome.failures);
        match (skipped_title, outcome.started) {
            (Some(skipped), Some(track)) => format!(
                "Skipped **{skipped}**. Starting: **{}** by {}.{note}",
                track.title, track.author
            ),
            (Some(skipped), None) => {
                self.play_idle_silence();
                format!("Skipped **{skipped}**. The queue is empty.{note}")
            }
            (None, Some(track)) => {
                format!("Starting: **{}** by {}.{note}", track.title, track.author)
            }
            (None, None) => {
                self.play_idle_silence();
                format!(
                    "Failed to start the next track: {}",
                    outcome.failures.join("; ")
                )
            }
        }
    }

    /// Handles `!stop`: stops playback and clears the queue; the session stays
    /// live (in the voice channel) until `!leave`.
    fn handle_stop(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        if !self.state.queue.is_active() && !self.state.is_preparing() {
            return format!(
                "Nothing is playing. Start something with `{prefix}play <query>`, or `{prefix}leave` to disconnect."
            );
        }

        let mut dropped = self.state.queue.clear();
        if self.abort_prepare().is_some() {
            dropped += 1;
        }
        // Stopping ends any pause; the history is kept so `!prev` still works.
        self.state.paused = None;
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

    /// Builds the queue snapshot for `!playlist save`: the track playing (or
    /// being prepared, when nothing is playing yet) first, then the pending
    /// tracks in queue order. `None` when the session is not live or the queue
    /// is empty — there is nothing to save.
    fn handle_queue_snapshot(&mut self) -> Option<Vec<QueuedTrack>> {
        self.state.queue_snapshot()
    }

    /// Handles `!queue`: lists the current track and the queue.
    fn handle_queue(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        if self.state.queue.is_empty() && !self.state.is_preparing() {
            return format!("The queue is empty. Use `{prefix}play <query>` to add tracks.");
        }

        let mut lines = Vec::new();
        if let Some(preparing) = self.state.preparing.as_ref() {
            lines.push(format!(
                "Preparing: **{}** by {} (`{}`)",
                escape_markdown(&preparing.track.title),
                escape_markdown(&preparing.track.author),
                format_duration(preparing.track.duration_ms)
            ));
        }
        if let Some(now) = self.state.queue.now_playing() {
            lines.push(format!(
                "Now playing: **{}** by {} (`{}`)",
                escape_markdown(&now.title),
                escape_markdown(&now.author),
                format_duration(now.duration_ms)
            ));
        }
        for (index, track) in self.state.queue.pending().iter().enumerate() {
            lines.push(format!(
                "{}. {} by {} (`{}`)",
                index + 1,
                escape_markdown(&track.title),
                escape_markdown(&track.author),
                format_duration(track.duration_ms)
            ));
        }
        truncate_queue_lines(&lines)
    }

    /// Handles `!pause`: aborts the music pump and remembers how far into the
    /// track playback had got. The downloaded temp file is deleted by the
    /// aborted pump, so resuming re-fetches the media and starts a fresh
    /// decode at the remembered offset. The paused track stays the queue's
    /// `now_playing` (silence replaces it), so the queue cannot advance while
    /// paused.
    fn handle_pause(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        if self.state.paused.is_some() {
            return "Playback is already paused.".to_string();
        }
        if self.state.is_preparing() {
            return "Nothing is playing yet — the track is still being prepared.".to_string();
        }
        let Some(now) = self.state.queue.now_playing().cloned() else {
            return format!("Nothing is playing. Start something with `{prefix}play <query>`.");
        };
        let position_ms = self.state.resume_position_ms();
        if let Some(active) = self.state.session.as_mut() {
            active.pump.abort();
            active.source.clear_buffer();
            // Publish silence while paused so the microphone stays alive.
            active.pump = tokio::spawn(silence_pump(active.source.clone()));
        }
        self.state.progress = None;
        self.state.paused = Some(PausedTrack { position_ms });
        format!(
            "Paused **{}** at `{}` ({}% volume). Use `{prefix}resume` to continue.",
            escape_markdown(&now.title),
            format_duration(position_ms),
            self.state.volume.percent()
        )
    }

    /// Handles `!resume`: re-prepares the paused track from its remembered
    /// position and continues into the same LiveKit source.
    fn handle_resume(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        let Some(paused) = self.state.paused else {
            return if self.state.is_preparing() {
                "Playback is not paused — the track is still being prepared.".to_string()
            } else if self.state.queue.now_playing().is_some() {
                "Playback is not paused.".to_string()
            } else {
                format!("Nothing is paused. Start something with `{prefix}play <query>`.")
            };
        };
        let Some(track) = self.state.queue.now_playing().cloned() else {
            // Defensive: a pause should always name a current track.
            self.state.paused = None;
            return format!("Nothing is paused. Start something with `{prefix}play <query>`.");
        };
        self.state.paused = None;
        let spec = self.state.current_spec(paused.position_ms);
        // The track is still `now_playing`: `launch_prepare` sees the
        // re-prepare and does not start it a second time.
        self.launch_prepare(track.clone(), spec);
        format!(
            "Resuming **{}** from `{}` ({}% volume).",
            escape_markdown(&track.title),
            format_duration(paused.position_ms),
            self.state.volume.percent()
        )
    }

    /// Handles `!restart`: replays the current track from 0:00 by re-preparing
    /// its media through the normal off-actor path.
    fn handle_restart(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        let track = self
            .state
            .preparing
            .as_ref()
            .map(|preparing| preparing.track.clone())
            .or_else(|| self.state.queue.now_playing().cloned());
        let Some(track) = track else {
            return format!("Nothing is playing. Start something with `{prefix}play <query>`.");
        };
        // Abort the current pump and any in-flight prepare, then restart from
        // the beginning with the current volume.
        self.abort_prepare();
        self.state.paused = None;
        let spec = self.state.current_spec(0);
        self.launch_prepare(track.clone(), spec);
        format!(
            "Restarting **{}** by {} from the beginning.",
            escape_markdown(&track.title),
            escape_markdown(&track.author)
        )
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
        // Abort the in-flight prepare and current pump, then keep the
        // interrupted tracks behind the replayed one: the track that was being
        // prepared was next, so it comes first, then the displaced current.
        // Each interrupted track is requeued exactly once (a re-prepare of the
        // current track is the same track as `now_playing`).
        self.state.displace_playback();
        self.state.paused = None;
        let spec = self.state.current_spec(0);
        // `!prev` starts a track that is not the queue's `now_playing` (the
        // previous one comes from history), so this is a fresh start.
        self.launch_prepare(previous.clone(), spec);
        format!(
            "Replaying: **{}** by {} (`{}`).",
            escape_markdown(&previous.title),
            escape_markdown(&previous.author),
            format_duration(previous.duration_ms)
        )
    }

    /// Handles `!volume [0-200]`: shows or sets this guild's playback volume.
    /// A change is applied to the current track immediately by re-preparing it
    /// at its current offset (so the new gain takes effect at once); when
    /// nothing is playing it applies to the next track. Paused playback keeps
    /// its position and picks the new volume up on `!resume`.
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
                let changed = volume != self.state.volume;
                self.state.volume = volume;
                if !changed {
                    return format!(
                        "Volume is already {}%{clamped_note}. Use `{prefix}volume <0-200>` to change it.",
                        volume.percent()
                    );
                }
                // A track that is still being prepared has not started yet and
                // its decode spec is still held in the `Preparing` slot, so
                // updating the gain there takes effect when the media arrives
                // (no re-download needed).
                if let Some(preparing) = self.state.preparing.as_mut() {
                    preparing.spec.volume_percent = volume.percent();
                    return format!(
                        "Volume set to {}%{clamped_note}. It applies to the track that is starting.",
                        volume.percent()
                    );
                }
                // Apply to the playing track immediately when a music pump is
                // running: reopen it at the current offset with the new gain.
                if self.state.paused.is_none()
                    && self.state.progress.is_some()
                    && let Some(track) = self.state.queue.now_playing().cloned()
                {
                    let offset_ms = self.state.resume_position_ms();
                    let spec = self.state.current_spec(offset_ms);
                    self.launch_prepare(track, spec);
                    return format!(
                        "Volume set to {}%{clamped_note}. Reopening the current track at `{}` with the new volume.",
                        volume.percent(),
                        format_duration(offset_ms)
                    );
                }
                if self.state.paused.is_some() {
                    format!(
                        "Volume set to {}%{clamped_note}. It applies when `{prefix}resume` continues playback.",
                        volume.percent()
                    )
                } else {
                    format!(
                        "Volume set to {}%{clamped_note}. It applies to the next track.",
                        volume.percent()
                    )
                }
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
        // before advancing, then clear it so it is not left as `now_playing`
        // while the next track prepares.
        self.state.record_finished_track();
        // A finished track is neither paused nor has a live position any more.
        self.state.paused = None;
        self.state.progress = None;
        let outcome = self.kick_start();
        match outcome.started {
            Some(track) => {
                info!(guild = %self.guild_id, title = %track.title, "Advancing to the next track");
                for failure in &outcome.failures {
                    warn!(guild = %self.guild_id, %failure, "Dropped a track that failed to start");
                }
            }
            None => {
                debug!(
                    guild = %self.guild_id,
                    "Queue empty after track end; playing the silence."
                );
                self.play_idle_silence();
            }
        }
        if !outcome.failures.is_empty() {
            let note = format!(
                "Could not start the next track: {}",
                outcome.failures.join("; ")
            );
            self.post_system_note(&note);
        }
    }

    /// Starts the next queued track: drops tracks that fail at the track level
    /// (an unsupported source), keeps the track and stops on a systemic failure
    /// (a broken yt-dlp or network), and launches the prepare task off the
    /// actor for the first track that can be attempted. Returns the track whose
    /// prepare was launched (if any) and one user-facing message per dropped
    /// track.
    fn kick_start(&mut self) -> StartOutcome {
        if !self.state.is_live() {
            return StartOutcome::default();
        }
        let spec = self.state.current_spec(0);
        let mut failures = Vec::new();
        loop {
            let Some(track) = self.state.queue.take_next() else {
                self.state.queue.clear_current();
                return StartOutcome {
                    started: None,
                    failures,
                };
            };
            if !is_supported_source(&track.source_name) {
                self.state.queue.clear_current();
                let message = format!(
                    "{}: the '{}' source is not supported; only YouTube tracks can be streamed",
                    track.title, track.source_name
                );
                warn!(guild = %self.guild_id, title = %track.title, %message, "Dropping an unsupported track");
                failures.push(message);
                if !self.state.record_start_failure() {
                    return StartOutcome {
                        started: None,
                        failures,
                    };
                }
                continue;
            }
            self.launch_prepare(track.clone(), spec);
            return StartOutcome {
                started: Some(track),
                failures,
            };
        }
    }

    /// Spawns the prepare task for `track`: it resolves the media stream URL
    /// with yt-dlp and fetches it, then sends the result back to this actor.
    /// Nothing here awaits: the actor stays responsive to `!skip`/`!stop`/
    /// `!leave` while the download runs.
    ///
    /// `spec` is where the decode starts and how loud it plays. A fresh track
    /// uses offset 0 and the guild's volume; `!resume`, a restart, `!prev` and
    /// a volume change re-prepare the current track through this same path so
    /// all the actor ever does is spawn the off-actor download.
    ///
    /// Whether this is a re-prepare of the current track is derived from the
    /// queue (`now_playing == track`), not from the caller: a re-prepare must
    /// not `start` the track again on success (that would put the same track
    /// in both `now_playing` and `pending`) and must keep it as `now_playing`
    /// if the prepare fails at the track level (it is not in `pending`, so
    /// dropping it would lose it).
    fn launch_prepare(&mut self, track: QueuedTrack, spec: PlaybackSpec) {
        let current = self.state.queue.now_playing() == Some(&track);
        if let Some(session) = self.state.session.as_mut() {
            session.pump.abort();
            session.source.clear_buffer();
            // Keep the microphone alive while the media is fetched.
            session.pump = tokio::spawn(silence_pump(session.source.clone()));
        }
        // No music pump is running once a new prepare is launched.
        self.state.progress = None;
        let generation = self.state.next_generation();
        let ytdlp = self.ytdlp.clone();
        let tx = self.tx.clone();
        let identifier = track.identifier.clone();
        let handle = tokio::spawn(async move {
            let result = match tokio::time::timeout(
                MEDIA_OPEN_TIMEOUT,
                ytdlp.open_audio_stream(&identifier),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => Err(exn::Exn::new(AppError::Media(MediaError::OpenTimeout))),
            };
            let _ = tx.send(GuildCommand::Prepared { generation, result });
        });
        self.state.preparing = Some(Preparing {
            generation,
            track,
            spec,
            current,
            abort: handle.abort_handle(),
        });
    }

    /// Aborts the in-flight prepare (if any) and returns the track it was
    /// fetching, with whether it is still `now_playing`. Bumps the generation
    /// so a result already queued for delivery is discarded.
    fn abort_prepare(&mut self) -> Option<CancelledPrepare> {
        self.state.cancel_prepare()
    }

    /// Handles the result of a prepare task. A result whose generation is stale
    /// (the prepare was cancelled or replaced) is discarded, as is a result
    /// that arrived while another prepare is in flight.
    fn handle_prepared(&mut self, generation: u64, result: Result<MediaFile>) {
        let Some(preparing) = self.state.preparing.as_ref() else {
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
        let Some(preparing) = self.state.preparing.take() else {
            return;
        };
        let track = preparing.track;
        let spec = preparing.spec;
        let current = preparing.current;

        // The session may have been torn down while the media was fetched.
        if !self.state.is_live() {
            debug!(
                guild = %self.guild_id,
                "Discarding a prepare result: the session is no longer live."
            );
            return;
        }

        match result {
            Ok(media) => {
                // Shared with the pump: it advances the position once per
                // published frame; the actor reads it on pause/volume/restart.
                let progress = PlaybackProgress::new(spec.offset_ms);
                let Some(active) = self.state.session.as_mut() else {
                    return;
                };
                active.pump = tokio::spawn(music_pump(
                    active.source.clone(),
                    MusicPump {
                        guild_id: self.guild_id,
                        generation,
                        media,
                        ytdlp: self.ytdlp.clone(),
                        track: track.clone(),
                        tx: self.tx.clone(),
                        spec,
                        progress: Arc::clone(&progress),
                    },
                ));
                self.state.progress = Some(progress);
                // A successful prepare ends any paused state.
                self.state.paused = None;
                // One source of truth: the track becomes `now_playing` unless
                // it already is (a re-prepare of the current track must not
                // `start` it a second time, which would put the same track in
                // both `now_playing` and `pending`).
                if !current || self.state.queue.now_playing() != Some(&track) {
                    self.state.queue.start(track.clone());
                }
                self.state.reset_start_failures();
                info!(
                    guild = %self.guild_id,
                    title = %track.title,
                    identifier = %track.identifier,
                    offset_ms = spec.offset_ms,
                    volume_percent = spec.volume_percent,
                    "Started YouTube track decoding"
                );
            }
            Err(err) if is_systemic_start_error(&err) => {
                // Nothing is wrong with the track itself: keep it queued (one
                // copy, at the front) and stop, so a broken yt-dlp does not
                // burn through the tracks behind it. For a re-prepare the
                // track is `now_playing` rather than in `pending`, so clearing
                // the current slot first keeps exactly one copy.
                warn!(
                    %err,
                    guild = %self.guild_id,
                    title = %track.title,
                    current,
                    "A systemic failure prevented the track from starting; keeping it queued"
                );
                self.state.queue.clear_current();
                self.state.queue.requeue_front(track);
                self.play_idle_silence();
                self.post_system_note(&format!(
                    "Could not start the next track: system error ({err}); it is still queued."
                ));
            }
            Err(err) if current => {
                // A track-level failure while re-preparing the current track
                // (resume/restart/volume): the track is not in `pending`, so
                // clearing it would lose it. Keep it as `now_playing` (silence
                // plays until the user skips or retries) and say so.
                warn!(
                    %err,
                    guild = %self.guild_id,
                    title = %track.title,
                    "Failed to re-prepare the current track; keeping it as the current track"
                );
                self.play_idle_silence();
                let prefix = self.state.prefix.clone();
                self.post_system_note(&format!(
                    "Could not start **{}**: {err}. It is still the current track; \
                     use `{prefix}skip` or `{prefix}prev` to move on.",
                    escape_markdown(&track.title)
                ));
            }
            Err(err) => {
                // A track-level failure: drop this track and try the next,
                // unless too many tracks in a row have already failed (a queue
                // of broken tracks must not burn through every entry).
                warn!(
                    %err,
                    guild = %self.guild_id,
                    title = %track.title,
                    "Failed to start a track; dropping it and trying the next one"
                );
                self.state.queue.clear_current();
                let failure = format!("{}: {err}", track.title);
                let more = self.state.record_start_failure();
                let mut failures = vec![failure];
                if more {
                    let outcome = self.kick_start();
                    if outcome.started.is_none() {
                        self.play_idle_silence();
                    }
                    failures.extend(outcome.failures);
                } else {
                    // Stop trying: the rest stays pending so a later `!skip` or
                    // `!play` can try again once the problem is fixed.
                    self.play_idle_silence();
                    failures.push(format!(
                        "stopped after {MAX_CONSECUTIVE_START_FAILURES} tracks in a row failed to start"
                    ));
                }
                if !failures.is_empty() {
                    self.post_system_note(&format!(
                        "Could not start the next track: {}",
                        failures.join("; ")
                    ));
                }
            }
        }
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
        // A track that was playing or being prepared belongs to the dead room:
        // put it back at the front of the queue so the next start retries it.
        self.state.suspend_playback();
        if let Some(channel_id) = channel_id {
            self.post_system_note(&format!(
                "The voice connection to <#{channel_id}> was lost ({reason}); the queue is kept, \
                 run a command to reconnect."
            ));
        }
    }

    /// Posts a short note where the guild can see it: the guild's system
    /// channel, when the gateway cache knows one. Used for failures the user
    /// did not ask for and so has no command reply to read (auto-advance, a
    /// systemic start failure). Without a channel the event is only logged.
    fn post_system_note(&self, message: &str) {
        let Some(ctx) = self.ctx() else {
            return;
        };
        let Some(channel_id) = ctx
            .cache
            .guilds
            .get(&self.guild_id)
            .and_then(|guild| guild.system_channel_id)
        else {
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

    /// Keeps the published microphone track alive with silence while the bot is
    /// connected but has no active music. No audible tone is generated.
    fn play_idle_silence(&mut self) {
        self.state.progress = None;
        if let Some(active) = self.state.session.as_mut() {
            active.pump.abort();
            active.source.clear_buffer();
            active.pump = tokio::spawn(silence_pump(active.source.clone()));
        }
    }
}

/// Whether a reaction belongs to this guild's now-playing message and, if so,
/// which control action it stands for. Pure, so the "is this my message, and
/// is this a control?" gate is unit-testable without an actor.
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
    now_playing::reaction_control(emoji)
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

/// Formats the note appended to a reply when a playlist was truncated at
/// [`MAX_PLAYLIST_TRACKS`].
fn truncated_note(truncated: usize) -> String {
    if truncated == 0 {
        String::new()
    } else {
        format!(
            " (only the first {MAX_PLAYLIST_TRACKS} playlist tracks were queued; {truncated} more left out)"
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

/// Formats the note appended when tracks were dropped because they failed to
/// start.
fn failed_tracks_note(failures: &[String]) -> String {
    if failures.is_empty() {
        String::new()
    } else {
        format!(
            " (dropped {} that failed to start: {})",
            if failures.len() == 1 {
                "1 track".to_string()
            } else {
                format!("{} tracks", failures.len())
            },
            failures.join("; ")
        )
    }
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
    // default source can come through as an unspecified kind.
    let publish_options = TrackPublishOptions {
        source: TrackSource::Microphone,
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
        if source.capture_frame(&frame).await.is_err() {
            debug!("Idle silence pump: capture failed; stopping.");
            break;
        }
    }
}

/// Everything the music pump needs to decode one track, bundled so the
/// spawn site (and the pump signature) stays readable.
struct MusicPump {
    /// The guild this pump reports to (for log context).
    guild_id: Id<GuildMarker>,
    /// The generation this pump belongs to; reported with `TrackFinished`.
    generation: u64,
    /// The downloaded media to decode.
    media: MediaFile,
    /// Used to re-fetch the media on an interruption retry.
    ytdlp: YtdlpResolver,
    /// The track being played (for logs and the retry identifier).
    track: QueuedTrack,
    /// Where the pump reports the track ending.
    tx: mpsc::UnboundedSender<GuildCommand>,
    /// Where the decode starts and how loud it plays.
    spec: PlaybackSpec,
    /// The shared position counter the actor reads for pause/volume/restart.
    progress: Arc<PlaybackProgress>,
}

/// Decodes one compressed track through FFmpeg and notifies the guild's actor
/// when playback finishes. A mid-stream interruption (a truncated upstream
/// body, a download that failed partway, or a decoder stall) is retried once
/// from the start of the track; the media is resolved and fetched again with
/// yt-dlp because googlevideo URLs expire. Only a second failure advances the
/// queue, so the queue can never wedge. Cancellation by skip/stop/leave aborts
/// this task; the FFmpeg module also kills its child and cancels the feeder,
/// and the downloaded temp file is removed when its [`MediaFile`] is dropped.
async fn music_pump(source: NativeAudioSource, args: MusicPump) {
    let MusicPump {
        guild_id,
        generation,
        media,
        ytdlp,
        track,
        tx,
        spec,
        progress,
    } = args;
    let mut pending_media = Some(media);
    let mut retried = false;
    // The first decode starts at the spec's offset (a resumed or re-prepared
    // track); a retry restarts the whole track from 0:00.
    let mut current_spec = spec;
    let should_advance = loop {
        let current = match pending_media.take() {
            Some(current) => current,
            None => {
                let reopened = tokio::time::timeout(
                    MEDIA_OPEN_TIMEOUT,
                    ytdlp.open_audio_stream(&track.identifier),
                )
                .await;
                match reopened {
                    Ok(Ok(current)) => current,
                    Ok(Err(err)) => {
                        warn!(
                            %err,
                            guild = %guild_id,
                            title = %track.title,
                            "Failed to reopen the media stream for a retry; advancing the queue"
                        );
                        break true;
                    }
                    Err(_) => {
                        warn!(
                            guild = %guild_id,
                            title = %track.title,
                            "Timed out reopening the media stream for a retry; advancing the queue"
                        );
                        break true;
                    }
                }
            }
        };

        match ffmpeg::pump_response(current, source.clone(), current_spec, Arc::clone(&progress))
            .await
        {
            Ok(PumpOutcome::TrackFinished) => break true,
            Ok(PumpOutcome::SourceClosed) => break false,
            Ok(PumpOutcome::Interrupted(reason)) => {
                if retried {
                    warn!(
                        %reason,
                        guild = %guild_id,
                        title = %track.title,
                        "Playback was interrupted again; advancing the queue"
                    );
                    break true;
                }
                warn!(
                    %reason,
                    guild = %guild_id,
                    title = %track.title,
                    "Playback was interrupted; restarting the track once"
                );
                // Drop PCM queued from the truncated pass so the restart is
                // not preceded by a stale fragment of the old position, and
                // restart the decode from the beginning of the track.
                source.clear_buffer();
                progress.restart();
                current_spec.offset_ms = 0;
                retried = true;
            }
            // A genuine failure (FFmpeg missing, a dead pipe, a non-zero
            // decoder exit) is not an interruption; retrying it would only
            // repeat the same failure, so advance instead of wedging.
            Err(err) => {
                warn!(
                    %err,
                    guild = %guild_id,
                    title = %track.title,
                    "FFmpeg music playback failed"
                );
                break true;
            }
        }
    };

    if should_advance && tx.send(GuildCommand::TrackFinished { generation }).is_err() {
        warn!("Voice supervisor is gone; dropping a track-end notification.");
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
    use crate::voice::ytdlp::{FailureKind, ResolveFailure, TempFileError};

    /// An abort handle for a never-completing task, so a `Preparing` can be
    /// built in a synchronous test.
    fn pending_abort_handle() -> AbortHandle {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        runtime.spawn(std::future::pending::<()>()).abort_handle()
    }

    fn track(title: &str) -> QueuedTrack {
        QueuedTrack {
            identifier: title.to_string(),
            source_name: "youtube".to_string(),
            title: title.to_string(),
            author: "author".to_string(),
            duration_ms: 60_000,
            requester: None,
        }
    }

    /// A `Preparing` for `track`, with `current` saying whether it is a
    /// re-prepare of the queue's `now_playing`.
    fn preparing(state: &mut GuildState, title: &str, current: bool) -> Preparing {
        let generation = state.next_generation();
        Preparing {
            generation,
            track: track(title),
            spec: PlaybackSpec::default(),
            current,
            abort: pending_abort_handle(),
        }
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
        state.queue.start(track("a"));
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
    fn failed_tracks_note_lists_each_dropped_track() {
        assert_eq!(failed_tracks_note(&[]), "");
        assert_eq!(
            failed_tracks_note(&["A: boom".to_string()]),
            " (dropped 1 track that failed to start: A: boom)"
        );
        let two = vec!["A: boom".to_string(), "B: bang".to_string()];
        assert_eq!(
            failed_tracks_note(&two),
            " (dropped 2 tracks that failed to start: A: boom; B: bang)"
        );
    }

    #[test]
    fn systemic_start_errors_keep_the_track_queued() {
        // A missing/broken yt-dlp, a timeout, an HTTP failure, a failed or
        // truncated download, the size cap, and a temp-file failure say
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
            MediaError::SizeCap { mib: 200 },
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
            MediaError::SizeCap { mib: 200 }.to_string(),
            "The media stream exceeded the 200 MiB size cap"
        );
        assert_eq!(
            MediaError::TempFile(TempFileError::Create).to_string(),
            "Failed to create the media temp file."
        );
    }

    #[test]
    fn a_stale_prepare_result_is_discarded() {
        let mut state = GuildState::default();
        let generation = state.next_generation();
        state.preparing = Some(Preparing {
            generation,
            track: track("a"),
            spec: PlaybackSpec::default(),
            current: false,
            abort: pending_abort_handle(),
        });
        assert!(state.is_preparing());

        // Bumping the generation (a skip/stop/new track) invalidates the
        // in-flight prepare, so its result is no longer current.
        let stale = generation;
        let current = state.next_generation();
        assert!(!state.is_current_generation(stale));
        assert!(state.is_current_generation(current));
        assert!(
            state
                .preparing
                .as_ref()
                .is_some_and(|p| p.generation != current)
        );
    }

    #[test]
    fn cancel_prepare_returns_the_track_and_clears_the_slot() {
        let mut state = GuildState::default();
        let generation = state.next_generation();
        state.preparing = Some(Preparing {
            generation,
            track: track("a"),
            spec: PlaybackSpec::default(),
            current: false,
            abort: pending_abort_handle(),
        });

        let cancelled = state.cancel_prepare().expect("returns the track");
        assert_eq!(cancelled.track.title, "a");
        assert!(!cancelled.current);
        assert!(!state.is_preparing());
        assert!(state.cancel_prepare().is_none());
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
    fn queue_snapshot_is_now_playing_then_pending() {
        let mut state = GuildState::default();
        // An empty state has nothing to save.
        assert!(state.queue_snapshot().is_none());

        state.queue.start(track("now"));
        state.queue.push([track("next"), track("later")]);
        let snapshot = state.queue_snapshot().expect("a snapshot");
        let titles: Vec<&str> = snapshot.iter().map(|t| t.title.as_str()).collect();
        assert_eq!(titles, ["now", "next", "later"]);
    }

    #[test]
    fn queue_snapshot_falls_back_to_the_preparing_track() {
        let mut state = GuildState::default();
        let generation = state.next_generation();
        state.preparing = Some(Preparing {
            generation,
            track: track("fetching"),
            spec: PlaybackSpec::default(),
            current: false,
            abort: pending_abort_handle(),
        });
        state.queue.push([track("next")]);
        let snapshot = state.queue_snapshot().expect("a snapshot");
        let titles: Vec<&str> = snapshot.iter().map(|t| t.title.as_str()).collect();
        assert_eq!(titles, ["fetching", "next"]);
    }

    #[test]
    fn queue_snapshot_of_a_pending_only_queue_has_no_current() {
        let mut state = GuildState::default();
        state.queue.push([track("only")]);
        let snapshot = state.queue_snapshot().expect("a snapshot");
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].title, "only");
    }

    #[test]
    fn suspend_playback_requeues_the_current_track() {
        let mut state = GuildState::default();
        state.queue.start(track("playing"));
        state.queue.push([track("next")]);
        assert!(state.suspend_playback());
        assert!(state.queue.now_playing().is_none());
        let titles: Vec<&str> = state
            .queue
            .pending()
            .iter()
            .map(|t| t.title.as_str())
            .collect();
        assert_eq!(titles, ["playing", "next"]);

        // Nothing playing and nothing preparing: nothing to suspend.
        assert!(!state.suspend_playback());
    }

    #[test]
    fn a_re_preparing_current_track_is_requeued_once_on_suspend() {
        // `!resume`/`!restart`/`!volume` re-prepare the track that is still
        // `now_playing`: it is in both slots, and a channel move or room-side
        // disconnect must put it back exactly once.
        let mut state = GuildState::default();
        state.queue.start(track("playing"));
        state.queue.push([track("next")]);
        state.preparing = Some(preparing(&mut state, "playing", true));

        assert!(state.suspend_playback());
        assert!(state.queue.now_playing().is_none());
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn a_preparing_next_track_is_requeued_once_on_suspend() {
        // A fresh prepare (the track came out of `pending`, not `now_playing`)
        // while the previous track is still current: both are requeued once,
        // preparing first (it was next).
        let mut state = GuildState::default();
        state.queue.start(track("playing"));
        state.queue.push([track("next")]);
        state.preparing = Some(preparing(&mut state, "fetching", false));

        assert!(state.suspend_playback());
        assert_eq!(pending_titles(&state), ["fetching", "playing", "next"]);
    }

    #[test]
    fn displacing_a_re_prepared_track_for_prev_queues_it_once() {
        // `!prev` displaces whatever is playing/preparing: a re-prepare of the
        // current track must not be queued twice behind the replayed track.
        let mut state = GuildState::default();
        state.queue.start(track("playing"));
        state.queue.push([track("next")]);
        state.preparing = Some(preparing(&mut state, "playing", true));

        assert!(state.displace_playback());
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn displacing_a_fresh_prepare_for_prev_queues_both_once() {
        let mut state = GuildState::default();
        state.queue.start(track("playing"));
        state.queue.push([track("next")]);
        state.preparing = Some(preparing(&mut state, "fetching", false));

        assert!(state.displace_playback());
        assert_eq!(pending_titles(&state), ["fetching", "playing", "next"]);
    }

    #[test]
    fn a_finished_track_is_recorded_and_no_longer_current() {
        // The finished track goes to history and is cleared from
        // `now_playing`, so while the next track prepares the queue never
        // shows the finished one (and `!prev` cannot requeue it twice).
        let mut state = GuildState::default();
        state.queue.start(track("finished"));
        state.queue.push([track("next")]);

        let recorded = state.record_finished_track().expect("a finished track");
        assert_eq!(recorded.title, "finished");
        assert!(state.queue.now_playing().is_none());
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
        state.queue.start(track("playing"));
        assert!(!state.can_resume_queue());

        // An in-flight prepare is already a start.
        state.queue.clear_current();
        state.preparing = Some(preparing(&mut state, "kept", false));
        assert!(!state.can_resume_queue());

        // An empty queue has nothing to resume.
        state.preparing = None;
        state.queue = GuildQueue::new();
        assert!(!state.can_resume_queue());
    }

    #[test]
    fn a_systemic_failure_leaves_one_copy_of_a_re_prepared_track() {
        // The systemic-failure branch clears `now_playing` before requeueing
        // the track at the front: a re-prepare (track in both slots) must not
        // end up with two copies.
        let mut state = GuildState::default();
        state.queue.start(track("playing"));
        state.queue.push([track("next")]);
        state.preparing = Some(preparing(&mut state, "playing", true));
        let cancelled = state.cancel_prepare().expect("the prepare");
        state.queue.clear_current();
        state.queue.requeue_front(cancelled.track);
        assert_eq!(pending_titles(&state), ["playing", "next"]);
    }

    #[test]
    fn truncated_and_live_notes_are_silent_at_zero() {
        assert_eq!(truncated_note(0), "");
        assert!(truncated_note(5).contains("5 more"));
        assert_eq!(skipped_live_note(0), "");
        assert!(skipped_live_note(1).contains("1 live stream skipped"));
        assert!(skipped_live_note(2).contains("2 live streams skipped"));
    }

    #[test]
    fn guild_states_do_not_share_queue_or_generation() {
        let mut a = GuildState::default();
        let mut b = GuildState::default();
        a.queue.start(track("a"));
        b.queue.start(track("b"));
        assert_eq!(a.queue.now_playing().map(|t| t.title.as_str()), Some("a"));
        assert_eq!(b.queue.now_playing().map(|t| t.title.as_str()), Some("b"));
        assert_eq!(a.next_generation(), 1);
        assert_eq!(b.track_generation, 0);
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
    fn current_spec_tracks_guild_volume_and_offset() {
        let state = GuildState {
            volume: GuildVolume::clamped(150),
            ..GuildState::default()
        };
        let spec = state.current_spec(83_045);
        assert_eq!(spec.offset_ms, 83_045);
        assert_eq!(spec.volume_percent, 150);
    }

    #[test]
    fn resume_position_prefers_pause_then_live_progress() {
        let mut state = GuildState::default();
        // Nothing playing: the next decode starts at 0.
        assert_eq!(state.resume_position_ms(), 0);

        // A live pump's position is what a pause/volume change uses.
        let progress = PlaybackProgress::new(5_000);
        state.progress = Some(Arc::clone(&progress));
        assert_eq!(state.resume_position_ms(), 5_000);

        // A remembered pause position wins even when a stale progress handle
        // is still around.
        state.paused = Some(PausedTrack { position_ms: 7_500 });
        assert_eq!(state.resume_position_ms(), 7_500);
    }

    #[test]
    fn pause_leaves_the_queue_untouched_and_a_skip_clears_it() {
        let mut state = GuildState::default();
        state.queue.start(track("playing"));
        state.queue.push([track("next")]);
        state.paused = Some(PausedTrack {
            position_ms: 12_000,
        });
        // Pausing does not advance the queue: the current track stays current
        // and the pending track stays queued.
        assert_eq!(
            state.queue.now_playing().map(|t| t.title.as_str()),
            Some("playing")
        );
        assert_eq!(state.queue.pending().len(), 1);

        // A pause belongs to the old track: a room change drops it.
        state.suspend_playback();
        assert!(state.paused.is_none());
        assert!(state.progress.is_none());
    }

    #[test]
    fn leave_clears_pause_progress_history_and_volume_stays_per_guild() {
        let mut state = GuildState {
            volume: GuildVolume::clamped(80),
            ..GuildState::default()
        };
        state.queue.start(track("a"));
        state.history.record(track("old"));
        state.paused = Some(PausedTrack { position_ms: 1_000 });
        state.progress = Some(PlaybackProgress::new(0));
        state.clear_for_leave();
        assert!(state.paused.is_none());
        assert!(state.progress.is_none());
        assert!(state.history.is_empty());
        // The volume is a guild preference and survives a leave.
        assert_eq!(state.volume.percent(), 80);
    }

    #[test]
    fn history_records_a_finished_track_for_prev() {
        let mut state = GuildState::default();
        state.queue.start(track("finished"));
        state.history.record(
            state
                .queue
                .now_playing()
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
        state.queue.start(playing);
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
        state.queue.start(track("song"));
        state.queue.push([track("next"), track("later")]);
        state.paused = Some(PausedTrack { position_ms: 3_500 });
        let view = state.now_playing_view().expect("a view");
        assert!(view.paused);
        assert_eq!(view.paused_position_ms, Some(3_500));
        assert_eq!(view.queue_depth, 2);
        // While paused, the track stays current (the queue does not advance).
        assert!(state.queue.now_playing().is_some());
    }

    #[test]
    fn a_preparing_track_is_shown_as_loading() {
        let mut state = GuildState::default();
        let generation = state.next_generation();
        state.preparing = Some(Preparing {
            generation,
            track: track("fetching"),
            spec: PlaybackSpec::default(),
            current: false,
            abort: pending_abort_handle(),
        });
        let view = state.now_playing_view().expect("a view");
        assert_eq!(view.track.title, "fetching");
        assert!(view.loading);
        assert!(!view.paused);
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
        // No now-playing message at all: nothing to control.
        assert_eq!(control_action_for(None, message, channel, &skip), None);
    }
}
