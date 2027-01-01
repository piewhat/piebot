//! Voice and music.
//!
//! Piebot owns the voice session and queue. yt-dlp and the Spotify API look
//! tracks up, yt-dlp resolves the audio stream, FFmpeg decodes it and LiveKit
//! publishes it.

pub mod cache;
pub mod ffmpeg;
pub mod livekit_connect;
pub mod now_playing;
pub mod queue;
pub mod quote;
pub mod resolve;
mod session;
pub mod spotify;
pub mod target;
pub mod voice_states;
pub mod youtube;
pub mod ytdlp;

pub use session::{
    ReactionOutcome, TrackPlayback, VoiceSessionManager, VolumeRequest, same_voice_channel,
};

/// The lowercase hex encoding of `bytes` (two characters per byte), used to
/// name content-addressed media objects and fetched quote clips.
#[must_use]
pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}
