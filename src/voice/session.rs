//! Per-guild voice session state machine with music playback.
//!
//! Phase 2, increment 2: NodeLink PCM playback on top of the increment-1
//! handshake scaffolding. The supervisor connects to a voice channel
//! (gateway op 4), waits for the `VOICE_SERVER_UPDATE` LiveKit grant,
//! connects to LiveKit, and plays music by streaming raw PCM from a
//! NodeLink server into the published audio track.
//!
//! # Shape
//!
//! One supervisor task owns all voice and music state. Text handlers and
//! the gateway event handlers talk to it exclusively through
//! [`VoiceSessionManager`]:
//!
//! - The gateway `Context` is captured lazily by any event handler (the
//!   first capture wins); the supervisor needs it to send op 4.
//! - `!join` / `!leave` drive the connection lifecycle (op 4 → grant →
//!   LiveKit connect → close).
//! - `!play <query|url>` resolves the query through NodeLink's
//!   `loadtracks`, queues the tracks, and starts playback when idle.
//! - `!skip` finishes the current track and advances; `!stop` clears the
//!   queue; `!queue` lists what is playing and what is next.
//! - Playback is a raw PCM pump: NodeLink's `loadstream` endpoint streams
//!   s16le stereo 48 kHz bytes, and the pump feeds 20 ms frames into the
//!   LiveKit audio source. `capture_frame` blocks until webrtc consumes
//!   each chunk, so the pump is paced by the media pipeline for free —
//!   no ticker needed.
//! - Track end = stream EOF. The pump notifies the supervisor (with a
//!   generation counter to discard stale notifications), which advances
//!   the queue or falls back to the idle tone while the session is live.
//!
//! # NodeLink
//!
//! The music server is configured with `NODELINK_URL` (and optionally
//! `NODELINK_PASSWORD`). When the URL is absent, the music commands reply
//! "Music is not configured on this bot." The server must have
//! `enableLoadStreamEndpoint: true` for PCM streaming (documented in
//! `.env.example`).
//!
//! The client is deliberately REST-only: NodeLink's `/v4/loadstream` is
//! stateless (no WebSocket session needed), so playback and track-end
//! detection never touch the player endpoints — the queue is owned by
//! this bot, not by a NodeLink player.
//!
//! # E2EE spike note
//!
//! The design research mentions an optional `e2ee_key` on `VOICE_SERVER_UPDATE`.
//! neptunium's modeled `VoiceServerUpdate` does not include it, and it is
//! unverified whether Fluxer E2EE-wraps *bot* media (browsers may negotiate
//! per-user keys, but bots publish through the LiveKit grant path). This
//! assumes plain (non-E2EE) media and does not wire the livekit
//! `encryption` option. If audio comes out as unusable garbage, that is the
//! first thing to revisit: parse the raw gateway payload for the key and pass
//! it to `RoomOptions::encryption`. Leaving a hook here rather than guessing.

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
use futures_util::StreamExt;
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
        livekit_connect::LiveKitConnectConfig,
        nodelink::{NodeLinkClient, normalize_identifier},
        queue::{GuildQueue, QueuedTrack, decode_load_result, format_duration},
    },
};

/// Sample rate required by the LiveKit audio pipeline (and by NodeLink's
/// raw PCM output — verified in its `loadStream.ts`:
/// `PCM_SAMPLE_RATE = 48000`, `PCM_CHANNELS = 2`, `PCM_BITS_PER_SAMPLE = 16`).
const SAMPLE_RATE: u32 = 48_000;
/// Channel count of the published track: NodeLink streams stereo.
const NUM_CHANNELS: u32 = 2;
/// Samples per channel per frame: 20 ms at 48 kHz (the Opus frame size).
const FRAME_SAMPLES: usize = (SAMPLE_RATE as usize / 1000) * 20;
/// Bytes of one frame (stereo s16le, 20 ms): 960 samples × 2 ch × 2 B.
const FRAME_BYTES: usize = FRAME_SAMPLES * NUM_CHANNELS as usize * 2;
/// Bytes read from the HTTP stream per `next()` call before slicing frames
/// (10 frames — generous but bounded).
const READ_AHEAD: usize = FRAME_BYTES * 10;
/// Sine frequency in Hz — the classic tuning pitch (idle tone).
const TONE_FREQ_HZ: f64 = 440.0;
/// Tone amplitude as a fraction of full scale; low enough to be pleasant.
const TONE_AMPLITUDE: f32 = 0.2;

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
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// `!stop`: clear the queue and stop playback.
    Stop {
        /// The guild to stop in.
        guild_id: Id<GuildMarker>,
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// `!queue`: list the current track and the queue.
    Queue {
        /// The guild to list.
        guild_id: Id<GuildMarker>,
        /// Where to send the reply.
        reply: oneshot::Sender<String>,
    },
    /// The pump finished a track (stream EOF or mid-stream error); advance
    /// the queue. `generation` discards stale notifications from pumps
    /// that were already replaced (skip/stop/new track).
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
    /// `nodelink` is `None` when music is not configured; the music
    /// commands then reply "Music is not configured on this bot."
    #[must_use]
    pub fn spawn(nodelink: Option<NodeLinkClient>, livekit: LiveKitConnectConfig) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        // The loop keeps a clone of the sender so pump tasks can report
        // track-end back through the same channel.
        let loop_tx = tx.clone();
        tokio::spawn(async move {
            // A panic here only kills music, not the bot: the task boundary
            // catches it. The manager handle degrades gracefully (its sends
            // start failing).
            supervisor_loop(rx, nodelink, livekit, loop_tx).await;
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
    ) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(SupervisorCommand::Join(Box::new(JoinRequest {
                guild_id,
                channel_id,
                user_id,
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
    pub async fn play(&self, guild_id: Id<GuildMarker>, query: String) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(SupervisorCommand::Play(MusicRequest {
                guild_id,
                query,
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
    pub async fn skip(&self, guild_id: Id<GuildMarker>) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(SupervisorCommand::Skip {
                guild_id,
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
    pub async fn stop(&self, guild_id: Id<GuildMarker>) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(SupervisorCommand::Stop {
                guild_id,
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
    pub async fn queue(&self, guild_id: Id<GuildMarker>) -> String {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(SupervisorCommand::Queue {
                guild_id,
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
    /// The LiveKit room; closing it disconnects the media path.
    room: Room,
    /// The published native audio source; pumps capture frames into it.
    source: NativeAudioSource,
    /// Handle to the running pump (tone or music); aborted when replaced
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
    /// Whether the grant has arrived and the connect has started (so a
    /// duplicate grant does not reconnect).
    connecting: bool,
}

/// The supervisor's state.
struct Supervisor {
    /// The gateway context, captured from the first event that reaches the
    /// bot. `None` until then (the bot is still starting up).
    ctx: Option<Context>,
    /// The NodeLink client, if music is configured.
    nodelink: Option<NodeLinkClient>,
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
    nodelink: Option<NodeLinkClient>,
    livekit: LiveKitConnectConfig,
    tx: mpsc::UnboundedSender<SupervisorCommand>,
) {
    let mut state = Supervisor {
        ctx: None,
        nodelink,
        livekit,
        tx,
        session: None,
        guild_id: None,
        pending: None,
        pending_reply: None,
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
            SupervisorCommand::Skip { guild_id, reply } => {
                let outcome = handle_skip(&mut state, guild_id).await;
                let _ = reply.send(outcome);
            }
            SupervisorCommand::Stop { guild_id, reply } => {
                let _ = reply.send(handle_stop(&mut state, guild_id));
            }
            SupervisorCommand::Queue { guild_id, reply } => {
                let _ = reply.send(handle_queue(&mut state, guild_id));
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
    let ctx = match state.ctx.clone() {
        Some(ctx) => ctx,
        None => {
            let _ = req
                .reply
                .send("Voice is not ready yet — try again in a moment.".to_string());
            return;
        }
    };

    // If a session is already live in this guild, just move it.
    if state.guild_id == Some(req.guild_id) && state.session.is_some() {
        if let Err(err) = send_op4(&ctx, req.guild_id, Some(req.channel_id), None).await {
            let _ = req
                .reply
                .send(format!("Failed to move to the voice channel: {err}"));
            return;
        }
        let _ = req.reply.send(format!("Moved to <#{}>.", req.channel_id));
        return;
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

    // Send op 4: a channel with no connection ID opens a new connection.
    if let Err(err) = send_op4(&ctx, req.guild_id, Some(req.channel_id), None).await {
        let _ = req
            .reply
            .send(format!("Failed to join the voice channel: {err}"));
        return;
    }

    state.guild_id = Some(req.guild_id);
    state.pending = Some(PendingJoin {
        guild_id: req.guild_id,
        channel_id: req.channel_id,
        connecting: false,
    });
    state.pending_reply = Some(req.reply);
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
    let _ = req.reply.send("Left the voice channel.".to_string());
}

/// Handles a `VOICE_SERVER_UPDATE`: if a join is pending for this guild,
/// connects to LiveKit, starts the idle tone, and replies to the join.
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
        state.pending = None;
        return;
    }

    match connect_room(&event, &state.livekit).await {
        Ok(live) => {
            let channel_id = state.pending.as_ref().map(|p| p.channel_id);
            let reply = state.pending_reply.take();
            state.pending = None;

            // The session is live but nothing is queued: play the idle tone
            // until `!play` replaces it with music.
            let pump = tokio::spawn(tone_pump(live.source.clone()));
            state.session = Some(ActiveSession {
                connection_id: live.connection_id,
                room: live.room,
                source: live.source,
                pump,
            });

            if let Some(reply) = reply {
                let _ = reply.send(match channel_id {
                    Some(id) => format!(
                        "Joined <#{id}>. Use `!play <query>` to start music, `!leave` to disconnect."
                    ),
                    None => {
                        "Joined the voice channel. Use `!play <query>` to start music.".to_string()
                    }
                });
            }
        }
        Err(err) => {
            warn!(%err, guild = %guild_id, "Failed to connect to the voice server");
            let reply = state.pending_reply.take();
            state.pending = None;
            end_session(&mut state.session);
            state.guild_id = None;
            if let Some(reply) = reply {
                let _ = reply.send(format!("Failed to connect to the voice server: {err}"));
            }
        }
    }
}

/// Handles `!play`: resolves the query through NodeLink, queues the tracks,
/// and starts playback if nothing is playing.
async fn handle_play(state: &mut Supervisor, req: MusicRequest) {
    if state.guild_id != Some(req.guild_id) {
        let _ = req
            .reply
            .send("Not connected to voice in this server.".to_string());
        return;
    }

    let Some(nodelink) = state.nodelink.clone() else {
        let _ = req
            .reply
            .send("Music is not configured on this bot.".to_string());
        return;
    };

    if state.session.is_none() {
        let _ = req
            .reply
            .send("Join a voice channel first (`!join <#channel>`).".to_string());
        return;
    }

    // Resolve the query into tracks (search prefix for non-URLs).
    let identifier = normalize_identifier(&req.query);
    let body = match nodelink.load_tracks(&identifier).await {
        Ok(body) => body,
        Err(err) => {
            let _ = req
                .reply
                .send(format!("Failed to reach the music server: {err}"));
            return;
        }
    };
    let mut tracks = match decode_load_result(&body) {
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
            // Put the track back at the front and fall back to the tone.
            state.queue.requeue_front(first);
            play_idle_tone(state);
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
/// starting the next track (or the idle tone when the queue empties).
async fn handle_skip(state: &mut Supervisor, guild_id: Id<GuildMarker>) -> String {
    if state.guild_id != Some(guild_id) {
        return "Not connected to voice in this server.".to_string();
    }
    let Some(skipped) = state.queue.now_playing() else {
        return "Nothing is playing.".to_string();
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
                state.queue.requeue_front(track);
                play_idle_tone(state);
                format!("Skipped, but failed to start the next track: {err}")
            }
        },
        None => {
            play_idle_tone(state);
            format!("Skipped **{skipped_title}**. The queue is empty.")
        }
    }
}

/// Handles `!stop`: stops playback, clears the queue, and falls back to the
/// idle tone (the session stays live until `!leave`).
fn handle_stop(state: &mut Supervisor, guild_id: Id<GuildMarker>) -> String {
    if state.guild_id != Some(guild_id) {
        return "Not connected to voice in this server.".to_string();
    }
    if !state.queue.is_active() {
        return "Nothing is playing.".to_string();
    }

    let dropped = state.queue.clear();
    play_idle_tone(state);
    format!(
        "Stopped. Removed {dropped} track{} from the queue.",
        if dropped == 1 { "" } else { "s" }
    )
}

/// Handles `!queue`: lists the current track and the queue.
fn handle_queue(state: &mut Supervisor, guild_id: Id<GuildMarker>) -> String {
    if state.guild_id != Some(guild_id) {
        return "Not connected to voice in this server.".to_string();
    }
    if state.queue.is_empty() {
        return "The queue is empty. Use `!play <query>` to add tracks.".to_string();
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

/// Handles a track ending (stream EOF or mid-stream error): advances the
/// queue. If the queue is empty, the idle tone takes over (the session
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
                state.queue.requeue_front(track);
                play_idle_tone(state);
            }
        }
        None => {
            debug!("Queue empty after track end; playing the idle tone.");
            play_idle_tone(state);
        }
    }
}

/// Starts a track: opens the NodeLink PCM stream and spawns the pump,
/// replacing whatever pump is running (tone or previous track). The old
/// pump is aborted and the source buffer cleared so no stale audio leaks
/// into the new track.
async fn start_track(state: &mut Supervisor, track: QueuedTrack) -> Result<()> {
    let nodelink = state.nodelink.clone().ok_or_else(|| {
        exn::Exn::new(crate::error::AppError::internal("Music is not configured."))
    })?;
    let guild_id = state.guild_id.ok_or_else(|| {
        exn::Exn::new(crate::error::AppError::internal(
            "No voice session is live.",
        ))
    })?;
    let Some(active) = state.session.as_mut() else {
        return Err(exn::Exn::new(crate::error::AppError::internal(
            "No voice session is live.",
        )));
    };

    let response = nodelink.load_stream(&track.encoded).await?;

    // Replace the pump: abort the old one and clear any buffered frames.
    active.pump.abort();
    active.source.clear_buffer();

    state.track_generation += 1;
    let generation = state.track_generation;
    active.pump = tokio::spawn(music_pump(
        guild_id,
        generation,
        active.source.clone(),
        response,
        state.tx.clone(),
    ));
    Ok(())
}

/// Plays the idle tone on the live session (queue empty, session alive).
fn play_idle_tone(state: &mut Supervisor) {
    if let Some(active) = state.session.as_mut() {
        active.pump.abort();
        active.source.clear_buffer();
        active.pump = tokio::spawn(tone_pump(active.source.clone()));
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
/// pump is spawned (the caller decides: tone or music).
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

    // Create the audio source and publish it. Every pump (tone or music)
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

/// Pumps a 440 Hz sine wave into the audio source (the idle tone). Each
/// `capture_frame` blocks until webrtc consumes the frame, so the pump is
/// paced by the media pipeline. Runs until the task is aborted or the
/// source is gone.
async fn tone_pump(source: NativeAudioSource) {
    let mut phase = 0.0f64;
    let phase_step = 2.0 * std::f64::consts::PI * TONE_FREQ_HZ / SAMPLE_RATE as f64;
    let amplitude = i16::MAX as f64 * TONE_AMPLITUDE as f64;
    // One frame of interleaved stereo samples.
    let mut samples = vec![0i16; FRAME_SAMPLES * NUM_CHANNELS as usize];

    loop {
        for [pair0, pair1] in samples.as_chunks_mut::<2>().0 {
            let value = (phase.sin() * amplitude) as i16;
            *pair0 = value;
            *pair1 = value;
            phase += phase_step;
            if phase >= 2.0 * std::f64::consts::PI {
                phase -= 2.0 * std::f64::consts::PI;
            }
        }

        let frame = AudioFrame {
            data: samples.clone().into(),
            sample_rate: SAMPLE_RATE,
            num_channels: NUM_CHANNELS,
            samples_per_channel: FRAME_SAMPLES as u32,
        };
        if source.capture_frame(&frame).await.is_err() {
            debug!("Tone pump: capture failed; stopping.");
            break;
        }
    }
}

/// Pumps a track's raw PCM (s16le stereo 48 kHz) from the NodeLink stream
/// into the audio source, in 20 ms frames. `capture_frame` blocks until
/// webrtc consumes each chunk, so consumption paces the pump.
///
/// When the stream ends (EOF or mid-stream error), the supervisor is
/// notified through `tx` with the track's generation, and the task exits;
/// the supervisor advances the queue. A capture failure (session gone)
/// ends the pump silently — no notification, because the session that
/// would receive it is already torn down.
async fn music_pump(
    guild_id: Id<GuildMarker>,
    generation: u64,
    source: NativeAudioSource,
    response: reqwest::Response,
    tx: mpsc::UnboundedSender<SupervisorCommand>,
) {
    let mut stream = response.bytes_stream();
    // Leftover bytes from the last read that did not fill a whole frame.
    let mut leftover: Vec<u8> = Vec::with_capacity(READ_AHEAD);
    let mut finished = false;

    while !finished {
        match stream.next().await {
            Some(Ok(chunk)) => {
                leftover.extend_from_slice(&chunk);
                // Slice whole frames out of the buffer as they fill.
                while leftover.len() >= FRAME_BYTES {
                    let (frame_bytes, rest) = leftover.split_at(FRAME_BYTES);
                    if !capture_pcm(&source, frame_bytes).await {
                        return; // Session gone; exit silently.
                    }
                    leftover = rest.to_vec();
                }
            }
            Some(Err(err)) => {
                warn!(%err, guild = %guild_id, "Music stream failed mid-track");
                finished = true;
            }
            None => finished = true, // EOF: the track ended.
        }
    }

    // Flush a short tail (the last partial frame) so the very end of the
    // track is not clipped; webrtc/Opus tolerate the zero padding.
    if !leftover.is_empty() {
        let mut padded = vec![0u8; FRAME_BYTES];
        padded[..leftover.len()].copy_from_slice(&leftover);
        if !capture_pcm(&source, &padded).await {
            return;
        }
    }

    if tx
        .send(SupervisorCommand::TrackFinished {
            guild_id,
            generation,
        })
        .is_err()
    {
        warn!("Voice supervisor is gone; dropping a track-end notification.");
    }
}

/// Captures one frame of raw PCM bytes (s16le, stereo) into the source.
/// Returns `false` when the source rejected the frame (session gone), so
/// the caller can stop.
async fn capture_pcm(source: &NativeAudioSource, frame_bytes: &[u8]) -> bool {
    let samples: Vec<i16> = frame_bytes
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| i16::from_le_bytes([pair[0], pair[1]]))
        .collect();
    let frame = AudioFrame {
        data: samples.into(),
        sample_rate: SAMPLE_RATE,
        num_channels: NUM_CHANNELS,
        samples_per_channel: FRAME_SAMPLES as u32,
    };
    if source.capture_frame(&frame).await.is_err() {
        debug!("Music pump: capture failed; stopping.");
        return false;
    }
    true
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
