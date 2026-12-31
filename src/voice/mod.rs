//! Fluxer voice support and music playback.
//!
//! Piebot owns the voice session and queue. `lavalink-rs` resolves tracks
//! through Lavalink v4; yt-dlp resolves the direct audio stream URL, which
//! Reqwest fetches; FFmpeg decodes it into PCM for the LiveKit audio source.
//! No Lavalink player or Discord voice-state integration is used.

pub mod cache;
pub mod ffmpeg;
pub mod lavalink;
pub mod livekit_connect;
pub mod now_playing;
pub mod prefetch;
pub mod queue;
pub mod resolve;
mod session;
pub mod target;
pub mod voice_states;
pub mod ytdlp;

pub use session::{
    ReactionOutcome, TrackPlayback, VoiceSessionManager, VolumeRequest, same_voice_channel,
};
