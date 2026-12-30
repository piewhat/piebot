//! Fluxer voice support and music playback.
//!
//! Piebot owns the voice session and queue. `lavalink-rs` resolves tracks
//! through Lavalink v4; yt-dlp resolves the direct audio stream URL, which
//! Reqwest fetches; FFmpeg decodes it into PCM for the LiveKit audio source.
//! No Lavalink player or Discord voice-state integration is used.

pub mod ffmpeg;
pub mod lavalink;
pub mod livekit_connect;
pub mod queue;
mod session;
pub mod target;
pub mod voice_states;
pub mod ytdlp;

pub use session::VoiceSessionManager;

/// The LiveKit grant lifetime announced by the design research. The grant is
/// refreshed on every (re)handshake, so the supervisor only needs a margin
/// for the case where no new event arrives.
#[allow(dead_code)]
pub(crate) const GRANT_TTL: std::time::Duration = std::time::Duration::from_secs(600);
