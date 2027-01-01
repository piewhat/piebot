//! The audio pumps: the idle silence loop and the per-track decode tasks.
//!
//! Each pump owns one [`NativeAudioSource`] and reports what happened to the
//! guild actor as a [`GuildCommand::PumpReport`]; the actor decides what an
//! interruption means (retry from the current position, or advance the queue).
//! The pump itself only decodes and reports. A pump task is aborted when the
//! actor replaces it (skip/stop/leave/restart).

use std::sync::Arc;

use fluxer_neptunium::model::id::{Id, marker::GuildMarker};
use livekit::webrtc::{audio_frame::AudioFrame, audio_source::native::NativeAudioSource};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use tracing::warn;

use super::commands::GuildCommand;
use super::state::PumpReport;
use crate::voice::{
    ffmpeg::{self, NUM_CHANNELS, PlaybackControl, PlaybackSpec, PumpOutcome, SAMPLE_RATE},
    queue::QueuedTrack,
    ytdlp::ChunkedStream,
};

/// Captures silence frames while the session is idle. The same 20 ms frame
/// cadence is paced by LiveKit's `capture_frame` implementation.
pub(super) async fn silence_pump(source: NativeAudioSource) {
    let samples = vec![0i16; ffmpeg::FRAME_SAMPLES * NUM_CHANNELS as usize];
    let frame = AudioFrame {
        data: samples.into(),
        sample_rate: SAMPLE_RATE,
        num_channels: NUM_CHANNELS,
        samples_per_channel: ffmpeg::FRAME_SAMPLES as u32,
    };

    loop {
        if !ffmpeg::capture_with_retry(&source, &frame).await {
            warn!("Idle silence pump: capture failed; the audio source is closed, stopping.");
            break;
        }
    }
}

/// Spawns the decode task for a chunked stream: FFmpeg reads the body from
/// stdin while the feeder task pulls chunks, publishes through `source`, and
/// reports its outcome to the guild actor. The stream (and its temp file) is
/// owned by the actor's [`ActiveTrack`] through a shared `Arc`, not by this
/// task, so pause/resume/volume keep it alive and a skip/stop drops it.
///
/// [`ActiveTrack`]: super::state::ActiveTrack
#[expect(
    clippy::too_many_arguments,
    reason = "the pump's inputs are all distinct"
)]
pub(super) fn spawn_stream_pump(
    source: NativeAudioSource,
    guild_id: Id<GuildMarker>,
    generation: u64,
    track: QueuedTrack,
    stream: Arc<ChunkedStream>,
    spec: PlaybackSpec,
    control: Arc<PlaybackControl>,
    tx: mpsc::UnboundedSender<GuildCommand>,
) -> AbortHandle {
    let handle = tokio::spawn(music_stream_pump(
        source,
        StreamPump {
            guild_id,
            generation,
            track,
            spec,
            control,
            tx,
        },
        stream,
    ));
    handle.abort_handle()
}

/// Everything the stream pump needs to decode one track, bundled so the spawn
/// site stays readable.
pub(super) struct StreamPump {
    /// The guild this pump reports to (for log context).
    guild_id: Id<GuildMarker>,
    /// The generation this pump belongs to; reported with the outcome.
    generation: u64,
    /// The track being played (for logs).
    track: QueuedTrack,
    /// Where the decode starts.
    spec: PlaybackSpec,
    /// Pause flag, volume, and position shared with the actor.
    control: Arc<PlaybackControl>,
    /// Where the pump reports its outcome.
    tx: mpsc::UnboundedSender<GuildCommand>,
}

/// Decodes a chunked stream through FFmpeg (`-i pipe:0`) and reports the
/// outcome to the guild actor, mirroring [`music_pump`]. The actor decides
/// what an interruption means (a fresh stream from the current position, or
/// advance); this task only decodes and reports.
pub(super) async fn music_stream_pump(
    source: NativeAudioSource,
    args: StreamPump,
    stream: Arc<ChunkedStream>,
) {
    let StreamPump {
        guild_id,
        generation,
        track,
        spec,
        control,
        tx,
    } = args;
    let report = match ffmpeg::pump_stream(stream, source, spec, control).await {
        Ok(PumpOutcome::TrackFinished) => PumpReport::Finished,
        Ok(PumpOutcome::SourceClosed) => PumpReport::SourceClosed,
        Ok(PumpOutcome::Interrupted(reason)) => {
            warn!(
                %reason,
                guild = %guild_id,
                title = %track.title,
                "Streamed playback was interrupted"
            );
            PumpReport::Interrupted(reason)
        }
        Err(err) => {
            warn!(
                %err,
                guild = %guild_id,
                title = %track.title,
                "FFmpeg music playback failed"
            );
            PumpReport::Failed(err)
        }
    };
    if tx
        .send(GuildCommand::PumpReport { generation, report })
        .is_err()
    {
        warn!("Voice supervisor is gone; dropping a pump report.");
    }
}

/// Spawns the decode task for one track: FFmpeg reads `media_path` from
/// `spec.offset_ms`, publishes through `source`, and reports its outcome to
/// the guild actor as [`GuildCommand::PumpReport`]. The temp file is owned by
/// the actor's [`ActiveTrack`], not by this task, so pause/resume/volume and a
/// restart keep it alive.
///
/// [`ActiveTrack`]: super::state::ActiveTrack
#[expect(
    clippy::too_many_arguments,
    reason = "the pump's inputs are all distinct"
)]
pub(super) fn spawn_music_pump(
    source: NativeAudioSource,
    guild_id: Id<GuildMarker>,
    generation: u64,
    track: QueuedTrack,
    media_path: std::path::PathBuf,
    spec: PlaybackSpec,
    control: Arc<PlaybackControl>,
    tx: mpsc::UnboundedSender<GuildCommand>,
) -> AbortHandle {
    let handle = tokio::spawn(music_pump(
        source,
        MusicPump {
            guild_id,
            generation,
            track,
            media_path,
            spec,
            control,
            tx,
        },
    ));
    handle.abort_handle()
}

/// Everything the music pump needs to decode one track, bundled so the spawn
/// site stays readable.
pub(super) struct MusicPump {
    /// The guild this pump reports to (for log context).
    guild_id: Id<GuildMarker>,
    /// The generation this pump belongs to; reported with the outcome.
    generation: u64,
    /// The track being played (for logs).
    track: QueuedTrack,
    /// The downloaded temp file to decode (owned by the actor's playback
    /// state, not by this task).
    media_path: std::path::PathBuf,
    /// Where the decode starts.
    spec: PlaybackSpec,
    /// Pause flag, volume, and position shared with the actor.
    control: Arc<PlaybackControl>,
    /// Where the pump reports its outcome.
    tx: mpsc::UnboundedSender<GuildCommand>,
}

/// Decodes one track file through FFmpeg and reports the outcome to the guild
/// actor. The actor decides what an interruption means (retry from the current
/// position using the same file, or advance); the pump itself only decodes
/// and reports. Cancellation by skip/stop/leave/restart aborts this task; the
/// FFmpeg module kills its child, and the temp file is removed when the
/// actor's [`ActiveTrack`] is dropped.
///
/// [`ActiveTrack`]: super::state::ActiveTrack
pub(super) async fn music_pump(source: NativeAudioSource, args: MusicPump) {
    let MusicPump {
        guild_id,
        generation,
        track,
        media_path,
        spec,
        control,
        tx,
    } = args;
    let report = match ffmpeg::pump_response(&media_path, source, spec, control).await {
        Ok(PumpOutcome::TrackFinished) => PumpReport::Finished,
        Ok(PumpOutcome::SourceClosed) => PumpReport::SourceClosed,
        Ok(PumpOutcome::Interrupted(reason)) => {
            warn!(
                %reason,
                guild = %guild_id,
                title = %track.title,
                "Playback was interrupted"
            );
            PumpReport::Interrupted(reason)
        }
        Err(err) => {
            warn!(
                %err,
                guild = %guild_id,
                title = %track.title,
                "FFmpeg music playback failed"
            );
            PumpReport::Failed(err)
        }
    };
    if tx
        .send(GuildCommand::PumpReport { generation, report })
        .is_err()
    {
        warn!("Voice supervisor is gone; dropping a pump report.");
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use livekit::webrtc::audio_source::AudioSourceOptions;

    use super::*;

    /// Aborting a silence pump leaves a rejected-capture window behind: the
    /// next capture of a bare `capture_frame` fails while the aborted pump's
    /// completion callback is still pending, and `capture_with_retry` rides it
    /// out. Returns `(retry_failures, bare_failures)` over `ITERATIONS`.
    async fn capture_rejections_after_abort() -> (u32, u32) {
        const ITERATIONS: u32 = 100;
        let source = NativeAudioSource::new(
            AudioSourceOptions {
                echo_cancellation: false,
                noise_suppression: false,
                auto_gain_control: false,
            },
            SAMPLE_RATE,
            NUM_CHANNELS,
            200,
        );
        let frame = AudioFrame {
            data: vec![0i16; ffmpeg::FRAME_SAMPLES * NUM_CHANNELS as usize].into(),
            sample_rate: SAMPLE_RATE,
            num_channels: NUM_CHANNELS,
            samples_per_channel: ffmpeg::FRAME_SAMPLES as u32,
        };

        let mut retry_failures = 0;
        let mut bare_failures = 0;
        for _ in 0..ITERATIONS {
            let handle = tokio::spawn(silence_pump(source.clone()));
            tokio::time::sleep(Duration::from_millis(40)).await;
            handle.abort();
            let _ = handle.await;
            source.clear_buffer();

            if !ffmpeg::capture_with_retry(&source, &frame).await {
                retry_failures += 1;
            }
            source.clear_buffer();

            // The control: a bare capture right after the abort.
            let handle = tokio::spawn(silence_pump(source.clone()));
            tokio::time::sleep(Duration::from_millis(40)).await;
            handle.abort();
            let _ = handle.await;
            source.clear_buffer();

            if source.capture_frame(&frame).await.is_err() {
                bare_failures += 1;
            }
            source.clear_buffer();
        }
        (retry_failures, bare_failures)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn capture_with_retry_survives_an_aborted_pump() {
        let (retry_failures, bare_failures) = capture_rejections_after_abort().await;
        assert_eq!(retry_failures, 0, "the retry path must never give up");
        assert!(
            bare_failures > 0,
            "expected a bare capture to be rejected after an abort"
        );
    }
}
