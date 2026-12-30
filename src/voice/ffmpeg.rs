//! Streaming FFmpeg decoder for compressed media returned by Lavalink's
//! YouTube Source plugin.
//!
//! The response body is piped to FFmpeg stdin while decoded s16le PCM is read
//! concurrently from stdout. Complete 20 ms stereo frames are handed to the
//! LiveKit native source; neither the source stream nor decoded track is
//! buffered in full memory.

use std::{process::Stdio, time::Duration};

use futures_util::StreamExt;
use livekit::webrtc::{
    audio_frame::AudioFrame,
    audio_source::native::NativeAudioSource,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, Command},
    task::{JoinError, JoinHandle},
};
use tracing::{debug, warn};

pub(crate) const SAMPLE_RATE: u32 = 48_000;
pub(crate) const NUM_CHANNELS: u32 = 2;
pub(crate) const FRAME_SAMPLES: usize = 960;
pub(crate) const FRAME_BYTES: usize = FRAME_SAMPLES * NUM_CHANNELS as usize * 2;
const READ_BUFFER_BYTES: usize = FRAME_BYTES * 4;
const READ_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);

/// Why a PCM pump stopped. `SourceClosed` means the LiveKit source rejected
/// a frame and the session is already unusable; it must not advance the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PumpOutcome {
    TrackFinished,
    SourceClosed,
}

/// Aborts the HTTP-to-FFmpeg feeder if the parent playback task is cancelled.
/// Dropping the FFmpeg `Child` in that same task kills the subprocess because
/// `kill_on_drop(true)` is enabled below.
struct AbortOnDrop<T> {
    handle: Option<JoinHandle<T>>,
}

impl<T> AbortOnDrop<T> {
    fn new(handle: JoinHandle<T>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    async fn join(mut self) -> Result<T, JoinError> {
        self.handle
            .take()
            .expect("feeder join handle is present")
            .await
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

/// Decodes one compressed HTTP response to LiveKit PCM frames.
pub(crate) async fn pump_response(
    response: reqwest::Response,
    source: NativeAudioSource,
) -> Result<PumpOutcome, String> {
    let mut child = spawn_ffmpeg()?;
    let mut ffmpeg_stdin = child
        .stdin
        .take()
        .ok_or_else(|| "FFmpeg stdin pipe was not created".to_string())?;
    let mut ffmpeg_stdout = child
        .stdout
        .take()
        .ok_or_else(|| "FFmpeg stdout pipe was not created".to_string())?;

    // Feed compressed bytes independently so FFmpeg stdout is drained at the
    // same time. Awaiting the HTTP body first can deadlock when stdout fills.
    let feeder = tokio::spawn(async move {
        let mut body = response.bytes_stream();
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(|err| format!("HTTP media stream failed: {err}"))?;
            ffmpeg_stdin
                .write_all(&chunk)
                .await
                .map_err(|err| format!("Failed to feed media to FFmpeg: {err}"))?;
        }
        ffmpeg_stdin
            .shutdown()
            .await
            .map_err(|err| format!("Failed to close FFmpeg stdin: {err}"))?;
        Ok::<(), String>(())
    });
    let feeder = AbortOnDrop::new(feeder);

    let mut read_buffer = [0u8; READ_BUFFER_BYTES];
    let mut pending = Vec::with_capacity(FRAME_BYTES * 2);
    loop {
        let read = tokio::time::timeout(
            READ_INACTIVITY_TIMEOUT,
            ffmpeg_stdout.read(&mut read_buffer),
        )
        .await
        .map_err(|_| {
            format!(
                "FFmpeg produced no decoded audio for {} seconds",
                READ_INACTIVITY_TIMEOUT.as_secs()
            )
        })?
        .map_err(|err| format!("Failed to read decoded FFmpeg audio: {err}"))?;

        if read == 0 {
            break;
        }

        pending.extend_from_slice(&read_buffer[..read]);
        let mut consumed = 0;
        while pending.len() - consumed >= FRAME_BYTES {
            let frame = &pending[consumed..consumed + FRAME_BYTES];
            if !capture_pcm(&source, frame).await {
                return Ok(PumpOutcome::SourceClosed);
            }
            consumed += FRAME_BYTES;
        }
        if consumed > 0 {
            pending.drain(..consumed);
        }
    }

    // The final packet may not fill a complete 20 ms frame. Zero-pad it so
    // the final decoded samples are still sent to LiveKit.
    if !pending.is_empty() {
        let mut final_frame = vec![0u8; FRAME_BYTES];
        final_frame[..pending.len()].copy_from_slice(&pending);
        if !capture_pcm(&source, &final_frame).await {
            return Ok(PumpOutcome::SourceClosed);
        }
    }

    let feeder_result = feeder
        .join()
        .await
        .map_err(|err| format!("HTTP media feeder task failed: {err}"))?;

    // stdout has reached EOF, so FFmpeg has closed its output. Now collect
    // its exit status and surface either source-download or decode failures.
    let status = child
        .wait()
        .await
        .map_err(|err| format!("Failed to wait for FFmpeg: {err}"))?;

    feeder_result?;
    if !status.success() {
        return Err(format!("FFmpeg exited with status {status}"));
    }

    debug!("FFmpeg stream reached EOF");
    Ok(PumpOutcome::TrackFinished)
}

fn spawn_ffmpeg() -> Result<Child, String> {
    Command::new("ffmpeg")
        .args([
            "-hide_banner",
            "-nostats",
            "-loglevel",
            "warning",
            "-i",
            "pipe:0",
            "-map",
            "0:a:0",
            "-vn",
            "-ac",
            "2",
            "-ar",
            "48000",
            "-c:a",
            "pcm_s16le",
            "-f",
            "s16le",
            "pipe:1",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| format!("Failed to start FFmpeg (is it installed?): {err}"))
}

async fn capture_pcm(source: &NativeAudioSource, frame_bytes: &[u8]) -> bool {
    debug_assert_eq!(frame_bytes.len(), FRAME_BYTES);
    let samples: Vec<i16> = frame_bytes
        .chunks_exact(2)
        .map(|pair| i16::from_le_bytes([pair[0], pair[1]]))
        .collect();
    let frame = AudioFrame {
        data: samples.into(),
        sample_rate: SAMPLE_RATE,
        num_channels: NUM_CHANNELS,
        samples_per_channel: FRAME_SAMPLES as u32,
    };

    if source.capture_frame(&frame).await.is_err() {
        warn!("LiveKit rejected an audio frame; stopping the FFmpeg pump");
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::{FRAME_BYTES, FRAME_SAMPLES, NUM_CHANNELS, SAMPLE_RATE};

    #[test]
    fn frame_size_is_twenty_ms_of_stereo_s16le() {
        assert_eq!(FRAME_SAMPLES, 960);
        assert_eq!(SAMPLE_RATE, 48_000);
        assert_eq!(NUM_CHANNELS, 2);
        assert_eq!(FRAME_BYTES, 3_840);
    }
}
