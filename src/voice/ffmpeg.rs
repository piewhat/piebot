//! Streaming FFmpeg decoder for compressed media returned by Lavalink's
//! YouTube Source plugin.
//!
//! The response body is piped to FFmpeg stdin while decoded s16le PCM is read
//! concurrently from stdout. Complete 20 ms stereo frames are handed to the
//! LiveKit native source; neither the source stream nor decoded track is
//! buffered in full memory.

use std::{process::Stdio, time::Duration};

use futures_util::StreamExt;
use livekit::webrtc::{audio_frame::AudioFrame, audio_source::native::NativeAudioSource};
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
/// `Interrupted` carries the reason a stream stopped before the track ended
/// (an HTTP body that was cut short, a read timeout, or a decoder stall that
/// produced no audio): it is neither a finished track nor a permanent
/// failure, so the caller may retry the track from the start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PumpOutcome {
    TrackFinished,
    SourceClosed,
    Interrupted(String),
}

/// How the HTTP feeder ended. `Complete` means the whole body reached FFmpeg
/// and its stdin was closed; `Interrupted` means the upstream body was cut
/// short (a stream error, a read timeout, or fewer bytes than the declared
/// `Content-Length`).
enum FeedOutcome {
    Complete,
    Interrupted(String),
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

    // The plugin sets `Content-Length` from the format's claimed size, so a
    // body that ends before this many bytes was truncated upstream even when
    // reqwest reported a clean end of stream (an upstream short read aborts
    // the response and hyper surfaces it only sometimes as an error).
    let expected_len = known_content_length(&response);

    // Feed compressed bytes independently so FFmpeg stdout is drained at the
    // same time. Awaiting the HTTP body first can deadlock when stdout fills.
    let feeder = tokio::spawn(async move {
        let mut body = response.bytes_stream();
        let mut fed: u64 = 0;
        while let Some(chunk) = body.next().await {
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(err) => return Ok(FeedOutcome::Interrupted(stream_failure(&err))),
            };
            ffmpeg_stdin
                .write_all(&chunk)
                .await
                .map_err(|err| format!("Failed to feed media to FFmpeg: {err}"))?;
            fed += chunk.len() as u64;
        }
        if let Some(reason) = truncation_reason(expected_len, fed) {
            return Ok(FeedOutcome::Interrupted(reason));
        }
        ffmpeg_stdin
            .shutdown()
            .await
            .map_err(|err| format!("Failed to close FFmpeg stdin: {err}"))?;
        Ok::<FeedOutcome, String>(FeedOutcome::Complete)
    });
    let feeder = AbortOnDrop::new(feeder);

    let mut read_buffer = [0u8; READ_BUFFER_BYTES];
    let mut pending = Vec::with_capacity(FRAME_BYTES * 2);
    loop {
        let read = match tokio::time::timeout(
            READ_INACTIVITY_TIMEOUT,
            ffmpeg_stdout.read(&mut read_buffer),
        )
        .await
        {
            Ok(Ok(read)) => read,
            Ok(Err(err)) => return Err(format!("Failed to read decoded FFmpeg audio: {err}")),
            // A stalled decoder is an interruption, not the end of the track:
            // reporting a stall as a finished track would cut the track short.
            Err(_) => {
                return Ok(PumpOutcome::Interrupted(format!(
                    "FFmpeg produced no decoded audio for {} seconds",
                    READ_INACTIVITY_TIMEOUT.as_secs()
                )));
            }
        };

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

    // An interrupted download takes precedence over FFmpeg's exit status:
    // when stdin closes early FFmpeg logs "partial file" and still exits 0,
    // so the status alone cannot tell a truncated track from a finished one.
    if let FeedOutcome::Interrupted(reason) = feeder_result? {
        return Ok(PumpOutcome::Interrupted(reason));
    }
    if !status.success() {
        return Err(format!("FFmpeg exited with status {status}"));
    }

    debug!("FFmpeg stream reached EOF");
    Ok(PumpOutcome::TrackFinished)
}

/// A `Content-Length` at or above this is an "unknown length" sentinel rather
/// than a real body size. The youtube-source plugin reports `i64::MAX`
/// (`Long.MAX_VALUE`) for muxed itag 18 streams, so treating it as a real size
/// would classify every clean EOF as a truncation.
const UNKNOWN_LENGTH_THRESHOLD: u64 = 1 << 40;

/// Returns the response's declared body length when it is plausible. Sentinel
/// or absurdly large values are reported as unknown (`None`).
fn known_content_length(response: &reqwest::Response) -> Option<u64> {
    known_length(response.content_length())
}

/// Filters a declared length down to a plausible one, mapping sentinel values
/// to `None`.
fn known_length(expected_len: Option<u64>) -> Option<u64> {
    expected_len.filter(|&len| len < UNKNOWN_LENGTH_THRESHOLD)
}

/// Reports a body that ended before its declared length. Returns `None` when
/// the length was unknown or fully delivered.
fn truncation_reason(expected_len: Option<u64>, fed: u64) -> Option<String> {
    expected_len
        .filter(|expected| fed < *expected)
        .map(|expected| format!("HTTP media stream ended early: fed {fed} of {expected} bytes"))
}

/// Describes a failure reading the upstream body, flagging read timeouts.
fn stream_failure(err: &reqwest::Error) -> String {
    let described = describe_error(err);
    if err.is_timeout() {
        format!("HTTP media stream timed out: {described}")
    } else {
        format!("HTTP media stream failed: {described}")
    }
}

/// Formats an error together with its `source()` chain. `reqwest::Error`'s
/// `Display` prints only the outer kind (`error decoding response body`), so
/// the hyper/io cause behind it would otherwise be lost from the logs.
fn describe_error(err: &dyn std::error::Error) -> String {
    let mut described = err.to_string();
    let mut last = described.clone();
    let mut source = err.source();
    while let Some(cause) = source {
        let text = cause.to_string();
        if text != last {
            described.push_str(": ");
            described.push_str(&text);
            last = text;
        }
        source = cause.source();
    }
    described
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
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| i16::from_le_bytes(*pair))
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
    use std::{error::Error, fmt};

    use super::{
        FRAME_BYTES, FRAME_SAMPLES, NUM_CHANNELS, SAMPLE_RATE, describe_error, known_length,
        truncation_reason,
    };

    #[test]
    fn frame_size_is_twenty_ms_of_stereo_s16le() {
        assert_eq!(FRAME_SAMPLES, 960);
        assert_eq!(SAMPLE_RATE, 48_000);
        assert_eq!(NUM_CHANNELS, 2);
        assert_eq!(FRAME_BYTES, 3_840);
    }

    #[test]
    fn truncation_is_detected_when_fewer_bytes_arrive_than_declared() {
        assert_eq!(
            truncation_reason(Some(1_000), 999),
            Some("HTTP media stream ended early: fed 999 of 1000 bytes".to_string())
        );
    }

    #[test]
    fn complete_or_unknown_length_bodies_are_not_truncated() {
        assert_eq!(truncation_reason(Some(1_000), 1_000), None);
        assert_eq!(truncation_reason(Some(1_000), 1_001), None);
        assert_eq!(truncation_reason(None, 0), None);
    }

    #[test]
    fn sentinel_content_length_is_treated_as_unknown() {
        // The youtube-source plugin sends i64::MAX for muxed itag 18 bodies.
        assert_eq!(known_length(Some(i64::MAX as u64)), None);
        assert_eq!(
            truncation_reason(known_length(Some(i64::MAX as u64)), 7_872_264),
            None
        );
        assert_eq!(known_length(Some(1_000)), Some(1_000));
    }

    #[derive(Debug)]
    struct Cause;

    impl fmt::Display for Cause {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("IncompleteBody")
        }
    }

    impl Error for Cause {}

    #[derive(Debug)]
    struct Outer(Cause);

    impl fmt::Display for Outer {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("error decoding response body")
        }
    }

    impl Error for Outer {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            Some(&self.0)
        }
    }

    #[test]
    fn error_description_includes_the_source_chain() {
        assert_eq!(
            describe_error(&Outer(Cause)),
            "error decoding response body: IncompleteBody"
        );
    }
}
