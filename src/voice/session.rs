//! Per-guild voice session state machine with music playback.
//!
//! Every guild the bot is asked to voice in gets its own actor task
//! ([`actor::GuildActor`]), so the bot can play in several guilds at once and a slow
//! request in one guild (a track lookup, a LiveKit connect, a gateway
//! op 4) never blocks another guild. [`VoiceSessionManager`] routes each
//! command and each voice event to its guild's actor by guild id; the actor
//! is spawned lazily on the first `!join`/`!play` for that guild.
//!
//! This module is a facade over one submodule per concern:
//!
//! * [`manager`] — the shared [`VoiceSessionManager`] handle and its requests.
//! * [`actor`] — one guild's [`GuildActor`](actor::GuildActor) and its handlers.
//! * [`state`] — [`GuildState`](state::GuildState) and the pure rules over it.
//! * [`connection`] — the gateway/LiveKit plumbing (op 4, room connect, teardown).
//! * [`queries`] — track lookup, media preparation and the timeouts.
//! * [`pump`] — the silence and music audio pumps.
//! * [`commands`] — the command and request types exchanged with an actor.
//! * [`reply`] — the user-facing reply-text builders.
//!
//! The supervisor connects to a Fluxer voice channel, receives a LiveKit
//! grant, publishes a microphone-source audio track, and owns the music queue.
//! Searches and playlists are resolved through yt-dlp; the
//! direct audio stream URL is resolved with yt-dlp and fetched with Reqwest,
//! and FFmpeg decodes the compressed media to 48 kHz stereo s16le PCM for
//! LiveKit.
//!
//! Piebot owns queueing and playback lifecycle. It does not use a
//! separate player server. The LiveKit source
//! remains published while idle, but idle frames are silence rather than an
//! audible test tone.
//!
//! # E2EE spike note
//!
//! The design research mentions an optional `e2ee_key` on `VOICE_SERVER_UPDATE`.
//! neptunium's modeled `VoiceServerUpdate` does not include it, and it is
//! unverified whether Fluxer E2EE-wraps bot media. This assumes plain media
//! and does not wire the LiveKit `encryption` option.

mod actor;
mod commands;
mod connection;
mod manager;
mod pump;
mod queries;
mod reply;
mod state;

pub use commands::{ReactionOutcome, TrackPlayback, VolumeRequest};
pub use manager::VoiceSessionManager;
pub use state::same_voice_channel;
