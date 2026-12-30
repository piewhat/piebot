//! Per-guild voice session state machine with music playback.
//!
//! The supervisor connects to a Fluxer voice channel, receives a LiveKit
//! grant, publishes a microphone-source audio track, and owns the music queue.
//! Lavalink v4 resolves searches and playlists through `lavalink-rs`; the
//! official YouTube Source plugin supplies compressed media, which FFmpeg
//! decodes to 48 kHz stereo s16le PCM for LiveKit.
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

use std::sync::Arc;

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
        queue::{GuildQueue, QueuedTrack, decode_load_result, format_duration},
    },
};

/// A join request from a command handler: join `channel_id` (already
/// resolved) in `guild_id`, on behalf of `user_id`, and answer through
/// `reply` once the outcome is known.
#[derive(Debug)]
pub struct JoinRequest {
    /// The guild whose voice channel to join.
    pub guild_id: Id<GuildMarker>,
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

/// A leave request from a command handler.
#[derive(Debug)]
pub struct LeaveRequest {
    /// The guild to leave.
    pub guild_id: Id<GuildMarker>,
    /// Where to send the one-line command reply.
    pub reply: oneshot::Sender<String>,
}

/// A music request from a command handler (`!play`).
#[derive(Debug)]
struct MusicRequest {
    /// The guild the request came from, validated against the session.
    guild_id: Id<GuildMarker>,
    /// The raw query or URL the user typed.
    query: String,
    /// The voice channel the requesting user is in (in `guild_id`), if any:
    /// used to auto-join when the bot is not connected.
    author_channel: Option<Id<ChannelMarker>>,
    /// The configured command prefix, interpolated into user-facing hints.
    prefix: String,
    /// Where to send the reply.
    reply: oneshot::Sender<String>,
}

/// A command from a text handler to the supervisor.
#[derive(Debug)]
enum SupervisorCommand {
    /// Capture the gateway context (sent by the first event that sees it).
    CaptureContext(Context),
    Join(Box<JoinRequest>),
    Leave(LeaveRequest),
    /// A `VOICE_SERVER_UPDATE` arrived; relay it to the supervisor.
    VoiceServerUpdate(Arc<VoiceServerUpdate>),
    /// `!play <query>`: resolve and queue, start if idle.
    Play(MusicRequest),
    /// `!skip`: finish the current track, advance the queue.
    Skip {
        /// The guild to skip in.
        guild_id: Id<GuildMarker>,
        /// The configured command prefix, interpolated into user-facing hints.
        prefix: String,
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// `!stop`: clear the queue and stop playback.
    Stop {
        /// The guild to stop in.
        guild_id: Id<GuildMarker>,
        /// The configured command prefix, interpolated into user-facing hints.
        prefix: String,
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// `!queue`: list the current track and the queue.
    Queue {
        /// The guild to list.
        guild_id: Id<GuildMarker>,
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
        /// The guild whose track ended.
        guild_id: Id<GuildMarker>,
        /// The generation of the track that ended.
        generation: u64,
    },
}

/// Shared handle used by command handlers and the event handler to drive the
/// supervisor. Cloning is cheap (one `Arc`).
#[derive(Clone)]
pub struct VoiceSessionManager {
    tx: mpsc::UnboundedSender<SupervisorCommand>,
}

impl VoiceSessionManager {
    /// Creates the manager and spawns the supervisor task. The supervisor
    /// lives for the process; a panic in it only kills music, not the bot.
    ///
    /// `Lavalink` is `None` when music is not configured; the music
    /// commands then reply "Music is not configured on this bot."
    #[must_use]
    pub fn spawn(lavalink: Option<LavalinkClient>, livekit: LiveKitConnectConfig) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        // The loop keeps a clone of the sender so pump tasks can report
        // track-end back through the same channel.
        let loop_tx = tx.clone();
        tokio::spawn(async move {
            // A panic here only kills music, not the bot: the task boundary
            // catches it. The manager handle degrades gracefully (its sends
            // start failing).
            supervisor_loop(rx, lavalink, livekit, loop_tx).await;
        });
        Self { tx }
    }

    /// Captures the gateway context from any event handler. The supervisor
    /// needs it to send gateway messages; the first capture wins.
    pub fn capture_context(&self, ctx: Context) {
        if self
            .tx
            .send(SupervisorCommand::CaptureContext(ctx))
            .is_err()
        {
            warn!("Voice supervisor is gone; dropping a context capture.");
        }
    }

    /// Asks the supervisor to join `channel_id` in `guild_id` on behalf of
    /// `user_id`, and waits for the command reply (bounded by the caller's
    /// patience — the supervisor answers as soon as the outcome is known).
    pub async fn join(
        &self,
        guild_id: Id<GuildMarker>,
        channel_id: Id<ChannelMarker>,
        user_id: Id<UserMarker>,
        prefix: &str,
    ) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(SupervisorCommand::Join(Box::new(JoinRequest {
                guild_id,
                channel_id,
                user_id,
                prefix: prefix.to_string(),
                reply: reply_tx,
            })))
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        reply_rx
            .await
            .unwrap_or_else(|_| "The voice supervisor went away.".to_string())
    }

    /// Asks the supervisor to leave the current channel in `guild_id`, and
    /// waits for the command reply.
    pub async fn leave(&self, guild_id: Id<GuildMarker>) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(SupervisorCommand::Leave(LeaveRequest {
                guild_id,
                reply: reply_tx,
            }))
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        reply_rx
            .await
            .unwrap_or_else(|_| "The voice supervisor went away.".to_string())
    }

    /// Forwards a `VOICE_SERVER_UPDATE` event to the supervisor.
    pub fn voice_server_update(&self, event: Arc<VoiceServerUpdate>) {
        if self
            .tx
            .send(SupervisorCommand::VoiceServerUpdate(event))
            .is_err()
        {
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
        if self
            .tx
            .send(SupervisorCommand::Play(MusicRequest {
                guild_id,
                query,
                author_channel,
                prefix: prefix.to_string(),
                reply: reply_tx,
            }))
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        reply_rx
            .await
            .unwrap_or_else(|_| "The voice supervisor went away.".to_string())
    }

    /// Asks the supervisor to skip the current track in `guild_id`.
    pub async fn skip(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(SupervisorCommand::Skip {
                guild_id,
                prefix: prefix.to_string(),
                reply: reply_tx,
            })
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        reply_rx
            .await
            .unwrap_or_else(|_| "The voice supervisor went away.".to_string())
    }

    /// Asks the supervisor to stop playback and clear the queue.
    pub async fn stop(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(SupervisorCommand::Stop {
                guild_id,
                prefix: prefix.to_string(),
                reply: reply_tx,
            })
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        reply_rx
            .await
            .unwrap_or_else(|_| "The voice supervisor went away.".to_string())
    }

    /// Asks the supervisor for the current queue listing.
    pub async fn queue(&self, guild_id: Id<GuildMarker>, prefix: &str) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(SupervisorCommand::Queue {
                guild_id,
                prefix: prefix.to_string(),
                reply: reply_tx,
            })
            .is_err()
        {
            return "The voice supervisor is not running.".to_string();
        }
        reply_rx
            .await
            .unwrap_or_else(|_| "The voice supervisor went away.".to_string())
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
    /// The guild being joined.
    guild_id: Id<GuildMarker>,
    /// The channel being joined.
    channel_id: Id<ChannelMarker>,
    /// The configured command prefix, interpolated into the join reply.
    prefix: String,
    /// Whether the grant has arrived and the connect has started (so a
    /// duplicate grant does not reconnect).
    connecting: bool,
}

/// The supervisor's state.
struct Supervisor {
    /// The gateway context, captured from the first event that reaches the
    /// bot. `None` until then (the bot is still starting up).
    ctx: Option<Context>,
    /// The Lavalink client, if music is configured.
    lavalink: Option<LavalinkClient>,
    /// How to pick the LiveKit endpoint/credential (grant vs. `LIVEKIT_URL`
    /// override).
    livekit: LiveKitConnectConfig,
    /// The sender the pump tasks report track-end through.
    tx: mpsc::UnboundedSender<SupervisorCommand>,
    /// The live session, if any. This increment supports one guild at a time.
    session: Option<ActiveSession>,
    /// The guild the session belongs to (for leave and move).
    guild_id: Option<Id<GuildMarker>>,
    /// A pending join waiting for its `VOICE_SERVER_UPDATE` grant.
    pending: Option<PendingJoin>,
    /// The reply for the pending join, kept separate so the supervisor can
    /// take it while `pending` is still borrowed.
    pending_reply: Option<oneshot::Sender<String>>,
    /// A `!play` request waiting on a pending join (auto-join): run as soon
    /// as the join completes, or answered with an error if it fails.
    pending_play: Option<MusicRequest>,
    /// The music queue for the session's guild.
    queue: GuildQueue,
    /// Incremented every time a track starts; pump tasks carry their
    /// generation so stale track-end notifications are discarded.
    track_generation: u64,
}

/// The supervisor loop: owns the gateway context and the active session, and
/// reacts to commands and voice events. Runs until the process exits.
async fn supervisor_loop(
    mut rx: mpsc::UnboundedReceiver<SupervisorCommand>,
    lavalink: Option<LavalinkClient>,
    livekit: LiveKitConnectConfig,
    tx: mpsc::UnboundedSender<SupervisorCommand>,
) {
    let mut state = Supervisor {
        ctx: None,
        lavalink,
        livekit,
        tx,
        session: None,
        guild_id: None,
        pending: None,
        pending_reply: None,
        pending_play: None,
        queue: GuildQueue::new(),
        track_generation: 0,
    };

    while let Some(cmd) = rx.recv().await {
        match cmd {
            SupervisorCommand::CaptureContext(ctx) => {
                if state.ctx.is_none() {
                    state.ctx = Some(ctx);
                }
            }
            SupervisorCommand::Join(req) => handle_join(&mut state, *req).await,
            SupervisorCommand::Leave(req) => handle_leave(&mut state, req).await,
            SupervisorCommand::VoiceServerUpdate(event) => {
                handle_voice_server_update(&mut state, event).await;
            }
            SupervisorCommand::Play(req) => handle_play(&mut state, req).await,
            SupervisorCommand::Skip {
                guild_id,
                prefix,
                reply,
            } => {
                let outcome = handle_skip(&mut state, guild_id, &prefix).await;
                let _ = reply.send(outcome);
            }
            SupervisorCommand::Stop {
                guild_id,
                prefix,
                reply,
            } => {
                let _ = reply.send(handle_stop(&mut state, guild_id, &prefix));
            }
            SupervisorCommand::Queue {
                guild_id,
                prefix,
                reply,
            } => {
                let _ = reply.send(handle_queue(&mut state, guild_id, &prefix));
            }
            SupervisorCommand::TrackFinished {
                guild_id,
                generation,
            } => {
                handle_track_finished(&mut state, guild_id, generation).await;
            }
        }
    }
}

/// Handles a join: sends op 4 and waits for the grant. The reply goes out
/// when the session is live, when the join fails, or when a newer join
/// replaces this one.
async fn handle_join(state: &mut Supervisor, req: JoinRequest) {
    let moved = state.guild_id == Some(req.guild_id) && state.session.is_some();
    match begin_join(state, req.guild_id, req.channel_id, &req.prefix).await {
        Ok(()) if moved => {
            let _ = req.reply.send(format!("Moved to <#{}>.", req.channel_id));
        }
        Ok(()) => state.pending_reply = Some(req.reply),
        Err(msg) => {
            let _ = req.reply.send(msg);
        }
    }
}

/// Starts (or moves to) a voice join through the gateway op 4 path. On
/// `Ok(())` either a new join is pending (in `state.pending`) — the caller
/// owns its reply — or a live session in the same guild was moved.
async fn begin_join(
    state: &mut Supervisor,
    guild_id: Id<GuildMarker>,
    channel_id: Id<ChannelMarker>,
    prefix: &str,
) -> std::result::Result<(), String> {
    let ctx = state
        .ctx
        .clone()
        .ok_or_else(|| "Voice is not ready yet — try again in a moment.".to_string())?;

    // If a session is already live in this guild, just move it.
    if state.guild_id == Some(guild_id) && state.session.is_some() {
        return send_op4(&ctx, guild_id, Some(channel_id), None)
            .await
            .map_err(|err| format!("Failed to move to the voice channel: {err}"))
            .map(|()| {
                if let Some(session) = state.session.as_mut() {
                    session.channel_id = Some(channel_id);
                }
            });
    }

    // Another guild may hold a session; leave it first.
    if let Some(old) = state.guild_id.take() {
        let connection_id = state.session.as_ref().map(|s| s.connection_id.clone());
        if let Err(err) = send_op4(&ctx, old, None, connection_id.as_deref()).await {
            warn!(%err, guild = %old, "Failed to leave the old voice channel");
        }
        end_session(&mut state.session);
        state.queue = GuildQueue::new();
    }

    // A previous join may still be pending; drop its reply (it is replaced).
    if let Some(reply) = state.pending_reply.take() {
        let _ = reply.send("Superseded by a newer join request.".to_string());
    }
    if let Some(play) = state.pending_play.take() {
        let _ = play
            .reply
            .send("Superseded by a newer join request.".to_string());
    }

    // Send op 4: a channel with no connection ID opens a new connection.
    send_op4(&ctx, guild_id, Some(channel_id), None)
        .await
        .map_err(|err| format!("Failed to join the voice channel: {err}"))?;

    state.guild_id = Some(guild_id);
    state.pending = Some(PendingJoin {
        guild_id,
        channel_id,
        prefix: prefix.to_string(),
        connecting: false,
    });
    Ok(())
}

/// Handles a leave: stops playback, sends op 4 with the connection ID, and
/// closes the room.
async fn handle_leave(state: &mut Supervisor, req: LeaveRequest) {
    if state.guild_id != Some(req.guild_id) {
        let _ = req
            .reply
            .send("Not connected to voice in this server.".to_string());
        return;
    }

    let connection_id = state.session.as_ref().map(|s| s.connection_id.clone());
    if let Some(ctx) = state.ctx.clone()
        && let Err(err) = send_op4(&ctx, req.guild_id, None, connection_id.as_deref()).await
    {
        warn!(%err, "Failed to send the voice-state update when leaving");
    }

    end_session(&mut state.session);
    state.guild_id = None;
    state.pending = None;
    state.queue = GuildQueue::new();
    if let Some(reply) = state.pending_reply.take() {
        let _ = reply.send("Join cancelled: left the voice channel.".to_string());
    }
    if let Some(play) = state.pending_play.take() {
        let _ = play
            .reply
            .send("Join cancelled: left the voice channel.".to_string());
    }
    let _ = req.reply.send("Left the voice channel.".to_string());
}

/// Handles a `VOICE_SERVER_UPDATE`: if a join is pending for this guild,
/// connects to LiveKit, starts the silence, and replies to the join.
async fn handle_voice_server_update(state: &mut Supervisor, event: Arc<VoiceServerUpdate>) {
    let guild_id = match event.guild_id {
        Some(id) => id,
        None => {
            debug!("VOICE_SERVER_UPDATE without a guild id; ignoring (DM call?).");
            return;
        }
    };

    // Only act on grants for the guild we are joining.
    let Some(pending) = state.pending.as_ref() else {
        debug!("VOICE_SERVER_UPDATE for guild {guild_id} with no pending join; ignoring.");
        return;
    };
    if pending.guild_id != guild_id {
        debug!(
            "VOICE_SERVER_UPDATE for guild {guild_id} does not match the pending join; ignoring."
        );
        return;
    }
    if pending.connecting {
        return; // Already connecting.
    }

    // Mark connecting before the await so a duplicate grant is ignored.
    if let Some(pending) = state.pending.as_mut() {
        pending.connecting = true;
    }

    // A missing context here means the gateway connection is gone; the
    // LiveKit connect below does not need it (the grant carries everything).
    if state.ctx.is_none() {
        if let Some(reply) = state.pending_reply.take() {
            let _ = reply.send("Voice is not ready yet — try again in a moment.".to_string());
        }
        if let Some(play) = state.pending_play.take() {
            let _ = play
                .reply
                .send("Voice is not ready yet — try again in a moment.".to_string());
        }
        state.pending = None;
        return;
    }

    match connect_room(&event, &state.livekit).await {
        Ok(live) => {
            let pending = state.pending.take();
            let channel_id = pending.as_ref().map(|p| p.channel_id);
            let prefix = pending
                .as_ref()
                .map(|p| p.prefix.clone())
                .unwrap_or_default();
            let reply = state.pending_reply.take();
            let play = state.pending_play.take();

            // The session is live but nothing is queued: publish silence
            // until `!play` replaces it with music.
            let pump = tokio::spawn(silence_pump(live.source.clone()));
            state.session = Some(ActiveSession {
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
                handle_play(state, play).await;
            }
        }
        Err(err) => {
            warn!(%err, guild = %guild_id, "Failed to connect to the voice server");
            let reply = state.pending_reply.take();
            let play = state.pending_play.take();
            state.pending = None;
            end_session(&mut state.session);
            state.guild_id = None;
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
async fn handle_play(state: &mut Supervisor, req: MusicRequest) {
    let connected = state.guild_id == Some(req.guild_id) && state.session.is_some();
    if connected {
        do_play(state, req).await;
        return;
    }

    // Reuse a join that is already in flight for this guild: the play
    // request runs as soon as the grant arrives.
    let pending_here = state
        .pending
        .as_ref()
        .is_some_and(|p| p.guild_id == req.guild_id);
    if !pending_here {
        let Some(channel_id) = req.author_channel else {
            let _ = req.reply.send(format!(
                "Not connected to voice. Join a voice channel first, or name one: \
                 `{}join <#channel>`.",
                req.prefix
            ));
            return;
        };
        if let Err(msg) = begin_join(state, req.guild_id, channel_id, &req.prefix).await {
            let _ = req.reply.send(msg);
            return;
        }
    }
    if let Some(previous) = state.pending_play.replace(req) {
        let _ = previous.reply.send(format!(
            "Superseded by a newer play request; please run `{}play <query>` again in a moment.",
            previous.prefix
        ));
    }
}

/// Resolves `req.query` through Lavalink, queues the tracks, and starts
/// playback if nothing is playing. Requires a live session in `req.guild_id`.
async fn do_play(state: &mut Supervisor, req: MusicRequest) {
    let Some(lavalink) = state.lavalink.clone() else {
        let _ = req
            .reply
            .send("Music is not configured on this bot.".to_string());
        return;
    };

    if state.guild_id != Some(req.guild_id) || state.session.is_none() {
        let _ = req.reply.send(format!(
            "Not connected to voice. Join a voice channel first, or name one: \
             `{}join <#channel>`.",
            req.prefix
        ));
        return;
    }

    // Resolve the query into tracks (search prefix for non-URLs).
    let identifier = normalize_identifier(&req.query);
    let body = match lavalink.load_tracks(&identifier).await {
        Ok(body) => body,
        Err(err) => {
            let _ = req
                .reply
                .send(format!("Failed to reach the music server: {err}"));
            return;
        }
    };
    let mut tracks = match decode_load_result(body) {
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
    let started = state.queue.now_playing().is_none();
    if started {
        let first = tracks.remove(0);
        state.queue.start(first.clone());
        state.queue.push(tracks);
        let extra = if state.queue.pending().is_empty() {
            String::new()
        } else {
            format!(" (+{} more queued)", state.queue.pending().len())
        };
        let mut reply_msg = format!(
            "Now playing: **{}** by {} (`{}`){extra}",
            first.title,
            first.author,
            format_duration(first.duration_ms)
        );
        if let Err(err) = start_track(state, first.clone()).await {
            warn!(%err, "Failed to start the first track");
            // Retain the failed track for a later retry without claiming it
            // is currently playing.
            state.queue.retry_front(first);
            play_idle_silence(state);
            reply_msg = format!("Failed to start playback: {err}");
        }
        let _ = req.reply.send(reply_msg);
    } else {
        let first = tracks[0].clone();
        let extra = tracks.len() - 1;
        state.queue.push(tracks);
        let _ = req.reply.send(match extra {
            0 => format!("Queued: **{}** by {}.", first.title, first.author),
            n => format!(
                "Queued **{}** by {} and {n} more track{}.",
                first.title,
                first.author,
                if n == 1 { "" } else { "s" }
            ),
        });
    }
}

/// Handles `!skip`: aborts the current track and advances the queue,
/// starting the next track (or the silence when the queue empties).
async fn handle_skip(state: &mut Supervisor, guild_id: Id<GuildMarker>, prefix: &str) -> String {
    if state.guild_id != Some(guild_id) {
        return "Not connected to voice in this server.".to_string();
    }
    let Some(skipped) = state.queue.now_playing() else {
        return format!(
            "Nothing is playing. Start something with `{prefix}play <query>`, or `{prefix}leave` to disconnect."
        );
    };
    let skipped_title = skipped.title.clone();

    match state.queue.advance() {
        Some(track) => match start_track(state, track.clone()).await {
            Ok(()) => format!(
                "Skipped **{skipped_title}**. Now playing: **{}** by {}.",
                track.title, track.author
            ),
            Err(err) => {
                warn!(%err, "Failed to start the next track after a skip");
                state.queue.retry_front(track);
                play_idle_silence(state);
                format!("Skipped, but failed to start the next track: {err}")
            }
        },
        None => {
            play_idle_silence(state);
            format!("Skipped **{skipped_title}**. The queue is empty.")
        }
    }
}

/// Handles `!stop`: stops playback and clears the queue; the session stays
/// live (in the voice channel) until `!leave`.
fn handle_stop(state: &mut Supervisor, guild_id: Id<GuildMarker>, prefix: &str) -> String {
    if state.guild_id != Some(guild_id) {
        return "Not connected to voice in this server.".to_string();
    }
    if !state.queue.is_active() {
        return format!(
            "Nothing is playing. Start something with `{prefix}play <query>`, or `{prefix}leave` to disconnect."
        );
    }

    let dropped = state.queue.clear();
    play_idle_silence(state);
    let where_is_bot = state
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
fn handle_queue(state: &mut Supervisor, guild_id: Id<GuildMarker>, prefix: &str) -> String {
    if state.guild_id != Some(guild_id) {
        return "Not connected to voice in this server.".to_string();
    }
    if state.queue.is_empty() {
        return format!("The queue is empty. Use `{prefix}play <query>` to add tracks.");
    }

    let mut lines = Vec::new();
    if let Some(now) = state.queue.now_playing() {
        lines.push(format!(
            "Now playing: **{}** by {} (`{}`)",
            now.title,
            now.author,
            format_duration(now.duration_ms)
        ));
    }
    for (index, track) in state.queue.pending().iter().enumerate() {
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
async fn handle_track_finished(state: &mut Supervisor, guild_id: Id<GuildMarker>, generation: u64) {
    if state.guild_id != Some(guild_id) {
        return; // Session ended or moved; the notification is stale.
    }
    if generation != state.track_generation {
        debug!("Discarding a stale track-end notification (generation {generation}).");
        return;
    }

    match state.queue.advance() {
        Some(track) => {
            info!(title = %track.title, "Advancing to the next track");
            if let Err(err) = start_track(state, track.clone()).await {
                warn!(%err, "Failed to start the next track");
                state.queue.retry_front(track);
                play_idle_silence(state);
            }
        }
        None => {
            debug!("Queue empty after track end; playing the silence.");
            play_idle_silence(state);
        }
    }
}

/// Starts a track by opening its source-specific media stream and decoding it
/// through FFmpeg. The active pump is cancelled before the replacement request
/// so a previous track cannot continue after a skip or failed transition.
async fn start_track(state: &mut Supervisor, track: QueuedTrack) -> Result<()> {
    let lavalink = state.lavalink.clone().ok_or_else(|| {
        exn::Exn::new(crate::error::AppError::internal("Music is not configured."))
    })?;
    let guild_id = state.guild_id.ok_or_else(|| {
        exn::Exn::new(crate::error::AppError::internal(
            "No voice session is live.",
        ))
    })?;

    if state.session.is_none() {
        return Err(exn::Exn::new(crate::error::AppError::internal(
            "No voice session is live.",
        )));
    }
    if !track.source_name.eq_ignore_ascii_case("youtube") {
        return Err(exn::Exn::new(crate::error::AppError::internal(format!(
            "The '{}' source is not supported by this playback adapter; only YouTube tracks can currently be streamed.",
            track.source_name
        ))));
    }

    // Cancel the current pump and invalidate its completion notification
    // before doing network I/O. A late notification from the previous track
    // must not advance the queue while this track is being prepared.
    state.track_generation += 1;
    let generation = state.track_generation;
    if let Some(active) = state.session.as_mut() {
        active.pump.abort();
        active.source.clear_buffer();
    } else {
        return Err(exn::Exn::new(crate::error::AppError::internal(
            "The voice session ended before playback could start.",
        )));
    }

    let title = track.title.clone();
    let identifier = track.identifier.clone();
    let response = lavalink.load_youtube_stream(&identifier).await?;

    let active = state.session.as_mut().ok_or_else(|| {
        exn::Exn::new(crate::error::AppError::internal(
            "The voice session ended before playback could start.",
        ))
    })?;
    active.pump = tokio::spawn(music_pump(
        guild_id,
        generation,
        active.source.clone(),
        response,
        lavalink,
        track,
        state.tx.clone(),
    ));
    info!(title = %title, identifier = %identifier, "Started YouTube track decoding");
    Ok(())
}

/// Keeps the published microphone track alive with silence while the bot is
/// connected but has no active music. No audible tone is generated.
fn play_idle_silence(state: &mut Supervisor) {
    if let Some(active) = state.session.as_mut() {
        active.pump.abort();
        active.source.clear_buffer();
        active.pump = tokio::spawn(silence_pump(active.source.clone()));
    }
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
    crate::error::fluxer(ctx.send_any_gateway_message(msg).await)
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

    let (room, _events) = Room::connect(resolved.url, &token, room_options)
        .await
        .map_err(|err| {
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

/// Decodes one compressed track through FFmpeg and notifies the supervisor
/// when playback finishes. A mid-stream interruption (a truncated upstream
/// body, a read timeout, or a decoder stall) is retried once from the start of
/// the track, because the plugin has no Range support and a retry restarts the
/// track; only a second failure advances the queue, so the queue can never
/// wedge. Cancellation by skip/stop/leave aborts this task; the FFmpeg module
/// also kills its child and cancels the HTTP feeder.
async fn music_pump(
    guild_id: Id<GuildMarker>,
    generation: u64,
    source: NativeAudioSource,
    response: reqwest::Response,
    lavalink: LavalinkClient,
    track: QueuedTrack,
    tx: mpsc::UnboundedSender<SupervisorCommand>,
) {
    let mut pending_response = Some(response);
    let mut retried = false;
    let should_advance = loop {
        let current = match pending_response.take() {
            Some(current) => current,
            None => match lavalink.load_youtube_stream(&track.identifier).await {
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

    if should_advance
        && tx
            .send(SupervisorCommand::TrackFinished {
                guild_id,
                generation,
            })
            .is_err()
    {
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
