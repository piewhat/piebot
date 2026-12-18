//! Per-guild voice session state machine.
//!
//! Phase 2, increment 1: handshake + test tone. The supervisor connects to a
//! voice channel (gateway op 4), waits for the `VOICE_SERVER_UPDATE` LiveKit
//! grant, connects to LiveKit and publishes a generated sine-wave tone so the
//! media path can be verified end-to-end before any audio decoding exists.
//!
//! Later increments replace the tone with a NodeLink PCM pump and add queue
//! controls; the handshake, connection lifecycle, and `!join`/`!leave` command
//! surface stay as they are.
//!
//! # Shape
//!
//! One supervisor task owns all voice state. Text handlers and the
//! `VOICE_SERVER_UPDATE` event handler talk to it exclusively through
//! [`VoiceSessionManager`]:
//!
//! - The gateway `Context` is captured lazily by any event handler (the
//!   first capture wins); the supervisor needs it to send op 4.
//! - Joins resolve their target (explicit channel mention/ID, or the caller's
//!   current voice channel via `GET /guilds/{id}`), send op 4, and wait for
//!   the grant. `VOICE_SERVER_UPDATE` events drive the LiveKit connect.
//! - The LiveKit room publishes a 440 Hz test tone generated on a paced task
//!   until the session ends.
//! - `!leave` sends op 4 with `channel_id: None` plus the connection ID and
//!   closes the room.
//!
//! # E2EE spike note
//!
//! The design research mentions an optional `e2ee_key` on `VOICE_SERVER_UPDATE`.
//! neptunium's modeled `VoiceServerUpdate` does not include it, and it is
//! unverified whether Fluxer E2EE-wraps *bot* media (browsers may negotiate
//! per-user keys, but bots publish through the LiveKit grant path). This
//! increment assumes plain (non-E2EE) media and does not wire the livekit
//! `encryption` option. If audio comes out as unusable garbage, that is the
//! first thing to revisit: parse the raw gateway payload for the key and pass
//! it to `RoomOptions::encryption`. Leaving a hook here rather than guessing.

use std::sync::Arc;

use fluxer_neptunium::{
    events::context::Context,
    model::{
        gateway::payload::{
            incoming::VoiceServerUpdate, outgoing::{OutgoingGatewayMessage, VoiceStateUpdateOutgoing},
        },
        id::{
            Id,
            marker::{ChannelMarker, GuildMarker, UserMarker},
        },
        misc::MissingOrNull,
    },
};
use livekit::{
    prelude::{LocalAudioTrack, LocalTrack, Room, RoomOptions, TrackPublishOptions},
    webrtc::{
        audio_frame::AudioFrame,
        audio_source::{AudioSourceOptions, RtcAudioSource, native::NativeAudioSource},
    },
};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

use crate::error::{AppError, Result};
use crate::error::AppError::Internal;

/// Sample rate required by the LiveKit audio pipeline.
const SAMPLE_RATE: u32 = 48_000;
/// 20 ms frames, the LiveKit/Opus standard frame size.
const FRAME_MS: u32 = 20;
/// Samples per 20 ms frame at 48 kHz.
const FRAME_SAMPLES: usize = (SAMPLE_RATE as usize / 1000) * FRAME_MS as usize;
/// Sine frequency in Hz — the classic tuning pitch.
const TONE_FREQ_HZ: f64 = 440.0;
/// The tone is mono; music decoding (increment 2) may switch to stereo.
const TONE_CHANNELS: u32 = 1;
/// Tone amplitude as a fraction of full scale; low enough to be pleasant.
const TONE_AMPLITUDE: f32 = 0.2;

/// The state of a guild's voice connection, for command replies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)] // Kept for the increment-2 queue controls; unused in increment 1.
pub enum SessionState {
    /// No session in this guild.
    Idle,
    /// Op 4 sent, waiting for the `VOICE_SERVER_UPDATE` grant.
    Connecting,
    /// LiveKit connected and publishing the test tone.
    Playing,
}

/// A join request from a command handler: join `channel_id` (already
/// resolved) in `guild_id`, on behalf of `user_id`, and answer through
/// `reply` once the outcome is known.
#[derive(Debug)]
pub struct JoinRequest {
    /// The guild whose voice channel to join.
    pub guild_id: Id<GuildMarker>,
    /// The voice channel to join.
    pub channel_id: Id<ChannelMarker>,
    /// The user who asked (kept for future permission checks; unread in
    /// increment 1).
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

/// A command from a text handler to the supervisor.
#[derive(Debug)]
enum SupervisorCommand {
    /// Capture the gateway context (sent by the first event that sees it).
    CaptureContext(Context),
    Join(Box<JoinRequest>),
    Leave(LeaveRequest),
    /// A `VOICE_SERVER_UPDATE` arrived; relay it to the supervisor.
    VoiceServerUpdate(Arc<VoiceServerUpdate>),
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
    #[must_use]
    pub fn spawn() -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            // A panic here only kills music, not the bot: the task boundary
            // catches it. The manager handle degrades gracefully (its sends
            // start failing).
            supervisor_loop(rx).await;
        });
        Self { tx }
    }

    /// Captures the gateway context from any event handler. The supervisor
    /// needs it to send gateway messages; the first capture wins.
    pub fn capture_context(&self, ctx: Context) {
        if self.tx.send(SupervisorCommand::CaptureContext(ctx)).is_err() {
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
        reply_rx.await.unwrap_or_else(|_| "The voice supervisor went away.".to_string())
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
        reply_rx.await.unwrap_or_else(|_| "The voice supervisor went away.".to_string())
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
}

/// A live connection to a guild's voice channel.
struct ActiveSession {
    /// The gateway voice state's connection ID, needed to leave.
    connection_id: String,
    /// The LiveKit room; closing it disconnects the media path.
    room: Room,
    /// Handle to the tone pump task; aborted when the session ends.
    tone: tokio::task::JoinHandle<()>,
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
    /// The live session, if any. This increment supports one guild at a time.
    session: Option<ActiveSession>,
    /// The guild the session belongs to (for leave and move).
    guild_id: Option<Id<GuildMarker>>,
    /// A pending join waiting for its `VOICE_SERVER_UPDATE` grant.
    pending: Option<PendingJoin>,
    /// The reply for the pending join, kept separate so the supervisor can
    /// take it while `pending` is still borrowed.
    pending_reply: Option<oneshot::Sender<String>>,
}

/// The supervisor loop: owns the gateway context and the active session, and
/// reacts to commands and voice events. Runs until the process exits.
async fn supervisor_loop(mut rx: mpsc::UnboundedReceiver<SupervisorCommand>) {
    let mut state = Supervisor {
        ctx: None,
        session: None,
        guild_id: None,
        pending: None,
        pending_reply: None,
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
        }
    }
}

/// Handles a join: sends op 4 and waits for the grant. The reply goes out
/// when the tone is live, when the join fails, or when a newer join replaces
/// this one.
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
            let _ = req.reply.send(format!("Failed to move to the voice channel: {err}"));
            return;
        }
        let _ = req
            .reply
            .send(format!("Moved to <#{}>.", req.channel_id));
        return;
    }

    // Another guild may hold a session; leave it first.
    if let Some(old) = state.guild_id.take() {
        let connection_id = state.session.as_ref().map(|s| s.connection_id.clone());
        if let Err(err) = send_op4(&ctx, old, None, connection_id.as_deref()).await {
            warn!(%err, guild = %old, "Failed to leave the old voice channel");
        }
        end_session(&mut state.session);
    }

    // A previous join may still be pending; drop its reply (it is replaced).
    if let Some(reply) = state.pending_reply.take() {
        let _ = reply.send("Superseded by a newer join request.".to_string());
    }

    // Send op 4: a channel with no connection ID opens a new connection.
    if let Err(err) = send_op4(&ctx, req.guild_id, Some(req.channel_id), None).await {
        let _ = req.reply.send(format!("Failed to join the voice channel: {err}"));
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

/// Handles a leave: sends op 4 with the connection ID and closes the room.
async fn handle_leave(state: &mut Supervisor, req: LeaveRequest) {
    if state.guild_id != Some(req.guild_id) {
        let _ = req.reply.send("Not connected to voice in this server.".to_string());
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
    if let Some(reply) = state.pending_reply.take() {
        let _ = reply.send("Join cancelled: left the voice channel.".to_string());
    }
    let _ = req.reply.send("Left the voice channel.".to_string());
}

/// Handles a `VOICE_SERVER_UPDATE`: if a join is pending for this guild,
/// connects to LiveKit and publishes the tone, then replies to the join.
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
        debug!("VOICE_SERVER_UPDATE for guild {guild_id} does not match the pending join; ignoring.");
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
            let _ = reply
                .send("Voice is not ready yet — try again in a moment.".to_string());
        }
        state.pending = None;
        return;
    }

    match connect_and_publish(&event).await {
        Ok(session) => {
            let channel_id = state.pending.as_ref().map(|p| p.channel_id);
            let reply = state.pending_reply.take();
            state.pending = None;
            state.session = Some(session);
            if let Some(reply) = reply {
                let _ = reply.send(match channel_id {
                    Some(id) => format!(
                        "Joined <#{id}> and published the test tone. Use `!leave` to disconnect."
                    ),
                    None => "Joined the voice channel and published the test tone.".to_string(),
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

/// Connects to the LiveKit endpoint from the grant and publishes the test
/// tone, returning the live session.
async fn connect_and_publish(event: &VoiceServerUpdate) -> std::result::Result<ActiveSession, AppError> {
    info!(
        endpoint = %event.endpoint,
        "Connecting to LiveKit"
    );

    let (room, _events) = Room::connect(&event.endpoint, &event.token, RoomOptions::default())
        .await
        .map_err(|err| Internal(format!("LiveKit connect failed: {err}")))?;

    // Generate the tone and publish it.
    let source = NativeAudioSource::new(
        AudioSourceOptions {
            echo_cancellation: false,
            noise_suppression: false,
            auto_gain_control: false,
        },
        SAMPLE_RATE,
        TONE_CHANNELS,
        100, // 100 ms internal queue
    );
    let track =
        LocalAudioTrack::create_audio_track("piebot-tone", RtcAudioSource::Native(source.clone()));
    room.local_participant()
        .publish_track(LocalTrack::Audio(track), TrackPublishOptions::default())
        .await
        .map_err(|err| Internal(format!("Failed to publish the tone track: {err}")))?;

    // Pump the tone on a paced task until the session ends.
    let tone = tokio::spawn(tone_pump(source));

    info!("Test tone published");
    Ok(ActiveSession {
        connection_id: event.connection_id.clone(),
        room,
        tone,
    })
}

/// Pumps a 440 Hz sine wave into the audio source, one 20 ms frame at a time,
/// paced at real time. Runs until the source is dropped (session end).
async fn tone_pump(source: NativeAudioSource) {
    let mut phase = 0.0f64;
    let phase_step = 2.0 * std::f64::consts::PI * TONE_FREQ_HZ / SAMPLE_RATE as f64;
    let frame_duration = std::time::Duration::from_millis(FRAME_MS as u64);
    let mut ticker = tokio::time::interval(frame_duration);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    // One frame of samples, mono i16.
    let mut samples = vec![0i16; FRAME_SAMPLES];
    let amplitude = i16::MAX as f64 * TONE_AMPLITUDE as f64;

    loop {
        ticker.tick().await;

        for sample in samples.iter_mut() {
            *sample = (phase.sin() * amplitude) as i16;
            phase += phase_step;
            if phase >= 2.0 * std::f64::consts::PI {
                phase -= 2.0 * std::f64::consts::PI;
            }
        }

        let frame = AudioFrame {
            data: samples.clone().into(),
            sample_rate: SAMPLE_RATE,
            num_channels: TONE_CHANNELS,
            samples_per_channel: FRAME_SAMPLES as u32,
        };
        if source.capture_frame(&frame).await.is_err() {
            debug!("Tone pump: capture failed; stopping.");
            break;
        }
    }
}

/// Ends a session: aborts the tone pump and closes the LiveKit room.
fn end_session(session: &mut Option<ActiveSession>) {
    if let Some(active) = session.take() {
        active.tone.abort();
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