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
        gateway::payload::{
            incoming::VoiceServerUpdate,
            outgoing::{OutgoingGatewayMessage, VoiceStateUpdateOutgoing},
        },
        id::{
            Id,
            marker::{ChannelMarker, GuildMarker, UserMarker},
        },
        misc::MissingOrNull,
    },
};
use livekit::{
    prelude::{LocalAudioTrack, LocalTrack, Room, RoomOptions, TrackPublishOptions, TrackSource},
    webrtc::{
        audio_frame::AudioFrame,
        audio_source::{AudioSourceOptions, RtcAudioSource, native::NativeAudioSource},
    },
};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

use crate::{
    error::{AppError, Result},
    voice::{
        ffmpeg::{self, NUM_CHANNELS, PumpOutcome, SAMPLE_RATE},
        lavalink::{LavalinkClient, normalize_identifier},
        livekit_connect::LiveKitConnectConfig,
        queue::{
            GuildQueue, QueuedTrack, decode_load_result, format_duration, is_supported_source,
        },
        ytdlp::{MediaFile, YtdlpResolver},
    },
};

/// How long a command handler waits for its guild actor to answer before
/// replying "timed out" (the actor may be waiting on a grant, a Lavalink
/// lookup, or a LiveKit connect).
const REPLY_TIMEOUT: Duration = Duration::from_secs(15);

/// How long one network step (a Lavalink lookup, a media-stream open, a
/// LiveKit connect, a gateway op 4) may take before it is abandoned. Each
/// guild has its own actor, so this bounds the actor's own latency without
/// affecting any other guild.
const NETWORK_TIMEOUT: Duration = Duration::from_secs(20);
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
    #[allow(dead_code)]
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

/// A music request from a command handler (`!play`).
#[derive(Debug)]
struct MusicRequest {
    /// The raw query or URL the user typed.
    query: String,
    /// The voice channel the requesting user is in, if any: used to
    /// auto-join when the bot is not connected.
    author_channel: Option<Id<ChannelMarker>>,
    /// The configured command prefix, interpolated into user-facing hints.
    prefix: String,
    /// Where to send the reply.
    reply: oneshot::Sender<String>,
}

/// A command from a text handler or a voice event to one guild's actor.
/// Every command is implicitly scoped to the guild whose actor receives it,
/// so no command can affect another guild's session.
#[derive(Debug)]
enum GuildCommand {
    /// A `!join` request.
    Join(Box<JoinRequest>),
    /// A `!leave` request.
    Leave(LeaveRequest),
    /// A `VOICE_SERVER_UPDATE` grant arrived for this guild.
    VoiceServerUpdate(Arc<VoiceServerUpdate>),
    /// `!play <query>`: resolve and queue, start if idle.
    Play(MusicRequest),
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
    /// The pump finished a track (stream EOF, or a retry could not recover an
    /// interruption); advance the queue. `generation` discards stale
    /// notifications from pumps that were already replaced (skip/stop/new
    /// track).
    TrackFinished {
        /// The generation of the track that ended.
        generation: u64,
    },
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
    /// `author_channel` is the voice channel the requesting user is in, if
    /// any: when the bot is not connected, the supervisor auto-joins it
    /// and then plays.
    pub async fn play(
        &self,
        guild_id: Id<GuildMarker>,
        author_channel: Option<Id<ChannelMarker>>,
        query: String,
        prefix: &str,
    ) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        let tx = self.sender_for(guild_id);
        if tx
            .send(GuildCommand::Play(MusicRequest {
                query,
                author_channel,
                prefix: prefix.to_string(),
                reply: reply_tx,
            }))
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        await_reply(reply_rx).await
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
    /// The gateway voice state's connection ID, needed to leave.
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
    /// The channel being joined.
    channel_id: Id<ChannelMarker>,
    /// The configured command prefix, interpolated into the join reply.
    prefix: String,
    /// Whether the grant has arrived and the connect has started (so a
    /// duplicate grant does not reconnect).
    connecting: bool,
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
    /// A `!play` request waiting on a pending join (auto-join): run as soon
    /// as the join completes, or answered with an error if it fails.
    pending_play: Option<MusicRequest>,
    /// The music queue for this guild.
    queue: GuildQueue,
    /// Incremented every time a track starts; pump tasks carry their
    /// generation so stale track-end notifications are discarded.
    track_generation: u64,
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

    /// Starts a new track generation, invalidating any completion
    /// notification from the previous pump.
    fn next_generation(&mut self) -> u64 {
        self.track_generation += 1;
        self.track_generation
    }

    /// Whether `generation` is the current track generation (a notification
    /// from an older pump is stale and must not advance the queue).
    fn is_current_generation(&self, generation: u64) -> bool {
        generation == self.track_generation
    }

    /// The `!leave` transition: drops the pending join and clears the queue,
    /// returning the pending join/play replies so the caller can signal that
    /// the join was cancelled. The live session (if any) is ended by the
    /// caller, because closing the LiveKit room is async.
    fn clear_for_leave(&mut self) -> (Option<oneshot::Sender<String>>, Option<MusicRequest>) {
        // Invalidate any in-flight track before the queue is dropped, so a
        // `TrackFinished` already queued behind this `!leave` is discarded
        // rather than advancing a session that no longer exists.
        self.next_generation();
        self.pending = None;
        self.queue = GuildQueue::new();
        (self.pending_reply.take(), self.pending_play.take())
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
                }
                GuildCommand::Play(req) => self.handle_play(req).await,
                GuildCommand::Skip { prefix, reply } => {
                    let outcome = self.handle_skip(&prefix).await;
                    let _ = reply.send(outcome);
                }
                GuildCommand::Stop { prefix, reply } => {
                    let _ = reply.send(self.handle_stop(&prefix));
                }
                GuildCommand::Queue { prefix, reply } => {
                    let _ = reply.send(self.handle_queue(&prefix));
                }
                GuildCommand::TrackFinished { generation } => {
                    self.handle_track_finished(generation).await;
                }
            }
        }
    }

    /// Handles a join: sends op 4 and waits for the grant. The reply goes out
    /// when the session is live, when the join fails, or when a newer join
    /// replaces this one.
    async fn handle_join(&mut self, req: JoinRequest) {
        let moved = self.state.is_live();
        match self.begin_join(req.channel_id, &req.prefix).await {
            Ok(()) if moved => {
                let _ = req.reply.send(format!("Moved to <#{}>.", req.channel_id));
            }
            Ok(()) => self.state.pending_reply = Some(req.reply),
            Err(msg) => {
                let _ = req.reply.send(msg);
            }
        }
    }

    /// Starts (or moves to) a voice join through the gateway op 4 path. On
    /// `Ok(())` either a new join is pending (in `state.pending`) — the caller
    /// owns its reply — or a live session in this guild was moved.
    async fn begin_join(
        &mut self,
        channel_id: Id<ChannelMarker>,
        prefix: &str,
    ) -> std::result::Result<(), String> {
        let ctx = self
            .ctx()
            .ok_or_else(|| "Voice is not ready yet — try again in a moment.".to_string())?;

        // If a session is already live in this guild, just move it.
        if self.state.is_live() {
            send_op4(&ctx, self.guild_id, Some(channel_id), None)
                .await
                .map_err(|err| format!("Failed to move to the voice channel: {err}"))?;
            if let Some(session) = self.state.session.as_mut() {
                session.channel_id = Some(channel_id);
            }
            return Ok(());
        }

        // A previous join may still be pending; drop its reply (it is replaced).
        if let Some(reply) = self.state.pending_reply.take() {
            let _ = reply.send("Superseded by a newer join request.".to_string());
        }
        if let Some(play) = self.state.pending_play.take() {
            let _ = play
                .reply
                .send("Superseded by a newer join request.".to_string());
        }

        // Send op 4: a channel with no connection ID opens a new connection.
        send_op4(&ctx, self.guild_id, Some(channel_id), None)
            .await
            .map_err(|err| format!("Failed to join the voice channel: {err}"))?;

        self.state.pending = Some(PendingJoin {
            channel_id,
            prefix: prefix.to_string(),
            connecting: false,
        });
        Ok(())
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
        let (reply, play) = self.state.clear_for_leave();
        if let Some(reply) = reply {
            let _ = reply.send("Join cancelled: left the voice channel.".to_string());
        }
        if let Some(play) = play {
            let _ = play
                .reply
                .send("Join cancelled: left the voice channel.".to_string());
        }
        let _ = req.reply.send("Left the voice channel.".to_string());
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
                let _ = play
                    .reply
                    .send("Voice is not ready yet — try again in a moment.".to_string());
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
                let reply = self.state.pending_reply.take();
                let play = self.state.pending_play.take();

                // The session is live but nothing is queued: publish silence
                // until `!play` replaces it with music.
                let pump = tokio::spawn(silence_pump(live.source.clone()));
                self.state.session = Some(ActiveSession {
                    connection_id: live.connection_id,
                    channel_id,
                    room: live.room,
                    source: live.source,
                    pump,
                });

                if let Some(reply) = reply {
                    let _ = reply.send(match channel_id {
                        Some(id) => format!(
                            "Joined <#{id}>. Use `{prefix}play <query>` to start music, `{prefix}leave` to disconnect."
                        ),
                        None => {
                            format!(
                                "Joined the voice channel. Use `{prefix}play <query>` to start music."
                            )
                        }
                    });
                }
                // A `!play` that triggered the auto-join runs now; its reply is
                // the one the user is waiting for.
                if let Some(play) = play {
                    self.handle_play(play).await;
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
                    let _ = play
                        .reply
                        .send(format!("Failed to connect to the voice server: {err}"));
                }
            }
        }
    }

    /// Handles `!play`: joins the author's voice channel if the bot is not
    /// connected there, then resolves the query through Lavalink, queues the
    /// tracks, and starts playback if nothing is playing.
    async fn handle_play(&mut self, req: MusicRequest) {
        if self.state.is_live() {
            self.do_play(req).await;
            return;
        }

        // Reuse a join that is already in flight for this guild: the play
        // request runs as soon as the grant arrives.
        if !self.state.is_joining() {
            let Some(channel_id) = req.author_channel else {
                let _ = req.reply.send(format!(
                    "Not connected to voice. Join a voice channel first, or name one: \
                     `{}join <#channel>`.",
                    req.prefix
                ));
                return;
            };
            if let Err(msg) = self.begin_join(channel_id, &req.prefix).await {
                let _ = req.reply.send(msg);
                return;
            }
        }
        if let Some(previous) = self.state.pending_play.replace(req) {
            let _ = previous.reply.send(format!(
                "Superseded by a newer play request; please run `{}play <query>` again in a moment.",
                previous.prefix
            ));
        }
    }

    /// Resolves `req.query` through Lavalink, queues the tracks, and starts
    /// playback if nothing is playing. Requires a live session in this guild.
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
            match tokio::time::timeout(NETWORK_TIMEOUT, lavalink.load_tracks(&identifier)).await {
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
        let tracks = match decode_load_result(body) {
            Ok(tracks) => tracks,
            Err(msg) => {
                let _ = req.reply.send(msg);
                return;
            }
        };
        if tracks.is_empty() {
            let _ = req.reply.send("No results found.".to_string());
            return;
        }

        // If nothing is playing, start the first track now; otherwise everything
        // queues behind the current track.
        let started = self.state.queue.now_playing().is_none();
        if started {
            let dropped = self.state.queue.push(tracks).dropped;
            let (started_track, failures) = self.start_next_pending().await;
            let reply_msg = match started_track {
                Some(track) => {
                    let extra = if self.state.queue.pending().is_empty() {
                        String::new()
                    } else {
                        format!(" (+{} more queued)", self.state.queue.pending().len())
                    };
                    format!(
                        "Now playing: **{}** by {} (`{}`){extra}{}{}",
                        track.title,
                        track.author,
                        format_duration(track.duration_ms),
                        failed_tracks_note(&failures),
                        full_queue_note(dropped)
                    )
                }
                None => {
                    self.play_idle_silence();
                    let reason = if failures.is_empty() {
                        "no playable tracks".to_string()
                    } else {
                        failures.join("; ")
                    };
                    format!(
                        "Failed to start playback: {reason}{}",
                        full_queue_note(dropped)
                    )
                }
            };
            let _ = req.reply.send(reply_msg);
        } else {
            let first = tracks[0].clone();
            let extra = tracks.len() - 1;
            let outcome = self.state.queue.push(tracks);
            let _ = req.reply.send(if outcome.accepted == 0 {
                format!(
                    "The queue is full ({} tracks); nothing was added.",
                    self.state.queue.pending().len()
                )
            } else {
                format!(
                    "{}{}",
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
            });
        }
    }

    /// Handles `!skip`: aborts the current track and advances the queue,
    /// starting the next track (or the silence when the queue empties). When
    /// nothing is marked as playing but tracks are pending (a failed start no
    /// longer pins a track as current), it starts the front of the queue.
    async fn handle_skip(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        let skipped_title = self.state.queue.now_playing().map(|now| now.title.clone());
        if skipped_title.is_none() && self.state.queue.pending().is_empty() {
            return format!(
                "Nothing is playing. Start something with `{prefix}play <query>`, or `{prefix}leave` to disconnect."
            );
        };

        let (started, failures) = self.start_next_pending().await;
        let note = failed_tracks_note(&failures);
        match (skipped_title, started) {
            (Some(skipped), Some(track)) => format!(
                "Skipped **{skipped}**. Now playing: **{}** by {}.{note}",
                track.title, track.author
            ),
            (Some(skipped), None) => {
                self.play_idle_silence();
                format!("Skipped **{skipped}**. The queue is empty.{note}")
            }
            (None, Some(track)) => format!(
                "Now playing: **{}** by {}.{note}",
                track.title, track.author
            ),
            (None, None) => {
                self.play_idle_silence();
                format!("Failed to start the next track: {}", failures.join("; "))
            }
        }
    }

    /// Handles `!stop`: stops playback and clears the queue; the session stays
    /// live (in the voice channel) until `!leave`.
    fn handle_stop(&mut self, prefix: &str) -> String {
        if !self.state.is_live() {
            return "Not connected to voice in this server.".to_string();
        }
        if !self.state.queue.is_active() {
            return format!(
                "Nothing is playing. Start something with `{prefix}play <query>`, or `{prefix}leave` to disconnect."
            );
        }

        let dropped = self.state.queue.clear();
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
        if self.state.queue.is_empty() {
            return format!("The queue is empty. Use `{prefix}play <query>` to add tracks.");
        }

        let mut lines = Vec::new();
        if let Some(now) = self.state.queue.now_playing() {
            lines.push(format!(
                "Now playing: **{}** by {} (`{}`)",
                now.title,
                now.author,
                format_duration(now.duration_ms)
            ));
        }
        for (index, track) in self.state.queue.pending().iter().enumerate() {
            lines.push(format!(
                "{}. {} by {} (`{}`)",
                index + 1,
                track.title,
                track.author,
                format_duration(track.duration_ms)
            ));
        }
        lines.join("\n")
    }

    /// Handles a track ending (stream EOF or an unrecoverable failure): advances
    /// the queue. If the queue is empty, the silence takes over (the session
    /// stays live). Stale generations (the pump was already replaced by a
    /// skip/stop/new track) are discarded.
    async fn handle_track_finished(&mut self, generation: u64) {
        if !self.state.is_current_generation(generation) {
            debug!(
                guild = %self.guild_id,
                "Discarding a stale track-end notification (generation {generation})."
            );
            return;
        }

        let (started, failures) = self.start_next_pending().await;
        match started {
            Some(track) => {
                info!(guild = %self.guild_id, title = %track.title, "Advancing to the next track");
                for failure in &failures {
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
    }

    /// Starts the next queued track, dropping any track that fails to start
    /// and continuing to the next one so the queue cannot stall on a track
    /// that can never be played. Gives up after `MAX_CONSECUTIVE_START_FAILURES`
    /// so a broken media path does not hammer yt-dlp, leaving the remaining
    /// tracks pending for a later `!skip`/track end to retry. Returns the
    /// started track and one user-facing message per dropped track.
    async fn start_next_pending(&mut self) -> (Option<QueuedTrack>, Vec<String>) {
        let mut failures = Vec::new();
        loop {
            let Some(track) = self.state.queue.take_next() else {
                self.state.queue.clear_current();
                return (None, failures);
            };
            match self.start_track(track.clone()).await {
                Ok(()) => {
                    self.state.queue.start(track.clone());
                    return (Some(track), failures);
                }
                Err(err) => {
                    self.state.queue.clear_current();
                    warn!(
                        %err,
                        guild = %self.guild_id,
                        title = %track.title,
                        "Failed to start a track; dropping it and trying the next one"
                    );
                    failures.push(format!("{}: {err}", track.title));
                    if failures.len() >= MAX_CONSECUTIVE_START_FAILURES {
                        return (None, failures);
                    }
                }
            }
        }
    }

    /// Starts a track by resolving its media stream URL with yt-dlp, opening
    /// it, and decoding it through FFmpeg. The active pump is cancelled before
    /// the replacement request so a previous track cannot continue after a
    /// skip or failed transition.
    async fn start_track(&mut self, track: QueuedTrack) -> Result<()> {
        let ytdlp = self.ytdlp.clone();
        let guild_id = self.guild_id;

        if self.state.session.is_none() {
            return Err(exn::Exn::new(crate::error::AppError::internal(
                "No voice session is live.",
            )));
        }
        if !is_supported_source(&track.source_name) {
            return Err(exn::Exn::new(crate::error::AppError::internal(format!(
                "The '{}' source is not supported by this playback adapter; only YouTube tracks can currently be streamed.",
                track.source_name
            ))));
        }

        // Cancel the current pump and invalidate its completion notification
        // before doing network I/O. A late notification from the previous track
        // must not advance the queue while this track is being prepared.
        let generation = self.state.next_generation();
        if let Some(active) = self.state.session.as_mut() {
            active.pump.abort();
            active.source.clear_buffer();
        } else {
            return Err(exn::Exn::new(crate::error::AppError::internal(
                "The voice session ended before playback could start.",
            )));
        }

        let title = track.title.clone();
        let identifier = track.identifier.clone();
        let media =
            match tokio::time::timeout(NETWORK_TIMEOUT, ytdlp.open_audio_stream(&identifier)).await
            {
                Ok(result) => result?,
                Err(_) => {
                    return Err(exn::Exn::new(crate::error::AppError::internal(
                        "Timed out while opening the media stream.",
                    )));
                }
            };

        let active = self.state.session.as_mut().ok_or_else(|| {
            exn::Exn::new(crate::error::AppError::internal(
                "The voice session ended before playback could start.",
            ))
        })?;
        active.pump = tokio::spawn(music_pump(
            guild_id,
            generation,
            active.source.clone(),
            media,
            ytdlp,
            track,
            self.tx.clone(),
        ));
        info!(guild = %guild_id, title = %title, identifier = %identifier, "Started YouTube track decoding");
        Ok(())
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
            info!(
                url = resolved.url,
                "Minting a LiveKit join token from LIVEKIT_API_KEY/SECRET"
            );
            livekit_token::AccessToken::with_api_key(&creds.api_key, &creds.api_secret)
                .with_identity("piebot")
                .with_grants(livekit_token::VideoGrants {
                    room_join: true,
                    room: "*".to_string(),
                    ..Default::default()
                })
                .to_jwt()
                .map_err(|err| {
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
    let (room, _events) = connected.map_err(|err| {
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
    room.local_participant()
        .publish_track(LocalTrack::Audio(track), publish_options)
        .await
        .map_err(|err| AppError::internal(format!("Failed to publish the audio track: {err}")))?;

    Ok(LiveRoom {
        connection_id: event.connection_id.clone(),
        room,
        source,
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

/// Decodes one compressed track through FFmpeg and notifies the guild's actor
/// when playback finishes. A mid-stream interruption (a truncated upstream
/// body, a download that failed partway, or a decoder stall) is retried once
/// from the start of the track; the media is resolved and fetched again with
/// yt-dlp because googlevideo URLs expire. Only a second failure advances the
/// queue, so the queue can never wedge. Cancellation by skip/stop/leave aborts
/// this task; the FFmpeg module also kills its child and cancels the feeder,
/// and the downloaded temp file is removed when its [`MediaFile`] is dropped.
async fn music_pump(
    guild_id: Id<GuildMarker>,
    generation: u64,
    source: NativeAudioSource,
    media: MediaFile,
    ytdlp: YtdlpResolver,
    track: QueuedTrack,
    tx: mpsc::UnboundedSender<GuildCommand>,
) {
    let mut pending_media = Some(media);
    let mut retried = false;
    let should_advance = loop {
        let current = match pending_media.take() {
            Some(current) => current,
            None => match ytdlp.open_audio_stream(&track.identifier).await {
                Ok(current) => current,
                Err(err) => {
                    warn!(
                        %err,
                        guild = %guild_id,
                        title = %track.title,
                        "Failed to reopen the media stream for a retry; advancing the queue"
                    );
                    break true;
                }
            },
        };

        match ffmpeg::pump_response(current, source.clone()).await {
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
                // not preceded by a stale fragment of the old position.
                source.clear_buffer();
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

    fn track(title: &str) -> QueuedTrack {
        QueuedTrack {
            identifier: title.to_string(),
            source_name: "youtube".to_string(),
            title: title.to_string(),
            author: "author".to_string(),
            duration_ms: 60_000,
        }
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
            channel_id: Id::new(10),
            prefix: "!".to_string(),
            connecting: false,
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
}
