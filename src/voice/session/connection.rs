//! The gateway/LiveKit connection plumbing shared by the guild actors.
//!
//! [`ActiveSession`] is one guild's live voice connection (gateway connection
//! id, LiveKit room, published audio source, running pump) and
//! [`PendingJoin`] the join whose grant has not arrived yet. [`connect_room`]
//! turns a gateway grant into a [`LiveRoom`], [`send_op4`] sends the gateway
//! voice-state update, [`watch_room`] reports a room-side disconnect back to
//! the actor, and [`end_session`] tears a finished session down.

use fluxer_neptunium::{
    events::context::Context,
    model::{
        gateway::payload::{
            incoming::VoiceServerUpdate,
            outgoing::{OutgoingGatewayMessage, VoiceStateUpdateOutgoing},
        },
        id::{
            Id,
            marker::{ChannelMarker, GuildMarker},
        },
        misc::MissingOrNull,
    },
};
use livekit::{
    prelude::{
        LocalAudioTrack, LocalTrack, Room, RoomEvent, RoomOptions, TrackPublishOptions, TrackSource,
    },
    webrtc::audio_source::{AudioSourceOptions, RtcAudioSource, native::NativeAudioSource},
};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use super::commands::GuildCommand;
use super::queries::NETWORK_TIMEOUT;
use crate::{
    error::{AppError, Result},
    voice::{
        ffmpeg::{NUM_CHANNELS, SAMPLE_RATE},
        livekit_connect::{self, LiveKitConnectConfig},
    },
};

/// A live connection to a guild's voice channel: the gateway connection ID,
/// the LiveKit room, and the published audio source every pump feeds.
pub(super) struct ActiveSession {
    /// Identifies this session to the room-event watcher, so a disconnect from
    /// a room that has already been replaced cannot tear down its successor.
    pub(super) id: u64,
    /// The gateway voice state's connection ID, needed to leave. Refreshed
    /// whenever a new grant arrives (a channel move mints a new connection).
    pub(super) connection_id: String,
    /// The voice channel the session is in (for user-facing hints); `None`
    /// only if a grant arrived without a recorded join channel.
    pub(super) channel_id: Option<Id<ChannelMarker>>,
    /// The LiveKit room; closing it disconnects the media path.
    pub(super) room: Room,
    /// The published native audio source; pumps capture frames into it.
    pub(super) source: NativeAudioSource,
    /// Handle to the running pump (silence or music); aborted when replaced
    /// or when the session ends.
    pub(super) pump: tokio::task::JoinHandle<()>,
}

/// A join whose op 4 was sent and whose grant has not arrived (or whose
/// LiveKit connect is still running).
pub(super) struct PendingJoin {
    /// Identifies this join to its expiry timer, so a timer for an older join
    /// cannot expire a newer one.
    pub(super) id: u64,
    /// The channel being joined.
    pub(super) channel_id: Id<ChannelMarker>,
    /// The configured command prefix, interpolated into the join reply.
    pub(super) prefix: String,
    /// Whether the grant has arrived and the connect has started (so a
    /// duplicate grant does not reconnect).
    pub(super) connecting: bool,
    /// Whether this join is a move out of an existing session (changes the
    /// reply text and means the replaced room must be closed on arrival).
    pub(super) moving: bool,
}

/// How a `!join` attempt ended.
pub(super) enum JoinStart {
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

/// Watches a LiveKit room's event stream and tells the guild actor when the
/// room disconnects on its own. `session_id` lets the actor ignore a late event
/// from a room that has already been replaced.
pub(super) async fn watch_room(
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

/// Sends gateway op 4 (`VoiceStateUpdateOutgoing`).
pub(super) async fn send_op4(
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
pub(super) struct LiveRoom {
    /// The gateway voice state's connection ID.
    pub(super) connection_id: String,
    /// The connected room.
    pub(super) room: Room,
    /// The published native audio source.
    pub(super) source: NativeAudioSource,
    /// The room's own event stream, watched for a room-side disconnect.
    pub(super) events: mpsc::UnboundedReceiver<RoomEvent>,
}

/// Connects to the LiveKit endpoint from the grant (or the operator's
/// `LIVEKIT_URL` override — see [`LiveKitConnectConfig`]) and publishes the
/// audio track, returning the connected room (the caller spawns the pump).
///
/// The failures carry fixed messages: the resolved endpoint and its source
/// are an operator detail, so they are logged here (see the `warn!` calls) and
/// never become part of the error text a guild channel can see.
pub(super) async fn connect_room(
    event: &VoiceServerUpdate,
    config: &LiveKitConnectConfig,
) -> Result<LiveRoom> {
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
                warn!(
                    endpoint = resolved.url,
                    url_source = resolved.source.as_str(),
                    ?err,
                    "Failed to mint a LiveKit join token"
                );
                exn::Exn::new(err).raise(AppError::config("Failed to mint a LiveKit join token"))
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
        warn!(
            endpoint = resolved.url,
            url_source = resolved.source.as_str(),
            "LiveKit connect timed out"
        );
        exn::Exn::new(AppError::internal("LiveKit connect timed out"))
    })?;
    let (room, events) = connected.map_err(|err| {
        warn!(
            endpoint = resolved.url,
            url_source = resolved.source.as_str(),
            ?err,
            "LiveKit connect failed"
        );
        exn::Exn::new(err).raise(AppError::internal("LiveKit connect failed"))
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
    // speech: 160 kbps stereo, and no silence suppression (DTX would gate
    // quiet passages of the music).
    //
    // Same shape as the SDK's `MUSIC_HIGH_QUALITY_STEREO` preset, which tops
    // out at 128 kbps; `AudioEncoding` carries only `max_bitrate`, so we build
    // it directly to get headroom for music.
    let publish_options = TrackPublishOptions {
        source: TrackSource::Microphone,
        audio_encoding: Some(livekit::options::AudioEncoding {
            max_bitrate: 160_000,
        }),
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
            warn!(
                endpoint = resolved.url,
                url_source = resolved.source.as_str(),
                ?err,
                "Failed to publish the audio track"
            );
            return Err(
                exn::Exn::new(err).raise(AppError::internal("Failed to publish the audio track"))
            );
        }
        Err(_) => {
            warn!(
                endpoint = resolved.url,
                url_source = resolved.source.as_str(),
                "Publishing the audio track timed out"
            );
            return Err(exn::Exn::new(AppError::internal(
                "Publishing the audio track timed out",
            )));
        }
    }

    Ok(LiveRoom {
        connection_id: event.connection_id.clone(),
        room,
        source,
        events,
    })
}

/// Ends a session: aborts the pump and closes the LiveKit room.
pub(super) fn end_session(session: &mut Option<ActiveSession>) {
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
