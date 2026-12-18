//! Voice support for music playback (phase 2).
//!
//! Fluxer voice uses the Discord-style handshake, which neptunium models but
//! does not drive:
//!
//! 1. The bot sends gateway op 4 (`VoiceStateUpdateOutgoing`) with a guild ID
//!    and channel ID. A `channel_id` with no `connection_id` opens a new
//!    connection.
//! 2. Bot sessions never get peer-to-peer media. Instead the gateway sends a
//!    `VOICE_SERVER_UPDATE` event carrying `{token, endpoint, connection_id}`
//!    — a LiveKit grant valid for 600 seconds.
//! 3. The bot connects to the endpoint with that token via the `livekit`
//!    crate and publishes PCM audio (`NativeAudioSource`; the SDK encodes
//!    Opus internally). Raw Opus passthrough is not documented for the Rust
//!    SDK, so it is out of scope.
//! 4. Leaving sends op 4 again with `channel_id: None` plus the
//!    `connection_id`; the LiveKit room is closed independently.
//!
//! `!join <voice channel>` in this increment performs steps 1–3 and publishes
//! a generated test tone, then waits for `!leave` for step 4. Music playback
//! (NodeLink → PCM pump) builds on the same scaffolding.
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

mod session;
pub mod target;

pub use session::VoiceSessionManager;

/// The LiveKit grant lifetime announced by the design research. The grant is
/// refreshed on every (re)handshake, so the supervisor only needs a margin
/// for the case where no new event arrives.
#[allow(dead_code)]
pub(crate) const GRANT_TTL: std::time::Duration = std::time::Duration::from_secs(600);