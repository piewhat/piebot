//! Streaming FFmpeg decoder for the compressed media downloaded from the
//! googlevideo stream URL that yt-dlp resolves for a YouTube video.
//!
//! The fetched media file is piped to FFmpeg stdin while decoded s16le PCM is
//! read concurrently from stdout. Complete 20 ms stereo frames are handed to
//! the LiveKit native source; neither the media file nor the decoded track is
//! buffered in full memory.

use std::{collections::VecDeque, process::Stdio, time::Duration};

use livekit::webrtc::{audio_frame::AudioFrame, audio_source::native::NativeAudioSource};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, ChildStderr, Command},
    task::JoinHandle,
};
use tracing::{debug, warn};

use crate::voice::ytdlp::MediaFile;

pub(crate) const SAMPLE_RATE: u32 = 48_000;
pub(crate) const NUM_CHANNELS: u32 = 2;
pub(crate) const FRAME_SAMPLES: usize = 960;
pub(crate) const FRAME_BYTES: usize = FRAME_SAMPLES * NUM_CHANNELS as usize * 2;
const READ_BUFFER_BYTES: usize = FRAME_BYTES * 4;
const READ_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);
/// How long the file feeder and FFmpeg get to finish after FFmpeg closed its
/// stdout. Without this bound a decoder that never drains stdin keeps the pump
/// alive forever after stdout EOF, so the track never reports finished and the
/// queue freezes.
const SETTLE_TIMEOUT: Duration = Duration::from_secs(30);
/// How many trailing bytes of FFmpeg stderr are kept for error messages.
const STDERR_TAIL_BYTES: usize = 4096;
/// How long the stderr drain gets to finish after FFmpeg was reaped.
const STDERR_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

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

/// How the file feeder ended. `Complete` means the whole media file reached
/// FFmpeg and its stdin was closed; `Interrupted` means the download was cut
/// short (a read error partway through, or fewer bytes than the declared
/// `Content-Length` / `206` `Content-Range` total).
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

    /// The feeder's join handle for a bounded wait. The wrapper keeps owning
    /// the handle so a timed-out wait can still abort the task.
    fn handle(&mut self) -> &mut JoinHandle<T> {
        self.handle.as_mut().expect("feeder join handle is present")
    }

    /// Aborts the feeder task; its FFmpeg stdin pipe is dropped, so FFmpeg
    /// sees EOF on stdin.
    fn abort(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.abort();
    }
}

/// Why the stdout read loop stopped.
enum DecodeStop {
    /// FFmpeg closed its stdout (the normal end of the stream).
    Eof,
    /// The pump is already finished with this outcome (`SourceClosed`, or an
    /// interrupted stream from a decoder stall).
    Outcome(PumpOutcome),
    /// Reading the decoded audio pipe failed.
    Error(String),
}

/// Drains FFmpeg's stderr in the background so the pipe can never fill and
/// block the decoder, keeping only the trailing bytes for error messages.
struct StderrTail {
    handle: JoinHandle<Vec<u8>>,
}

impl StderrTail {
    fn spawn(mut stderr: ChildStderr) -> Self {
        let handle = tokio::spawn(async move {
            let mut tail: VecDeque<u8> = VecDeque::with_capacity(STDERR_TAIL_BYTES);
            let mut buffer = [0u8; 512];
            loop {
                match stderr.read(&mut buffer).await {
                    Ok(0) | Err(_) => break,
                    Ok(read) => push_tail(&mut tail, &buffer[..read]),
                }
            }
            tail.into_iter().collect()
        });
        Self { handle }
    }

    /// Returns the trimmed tail once FFmpeg exited. The pipe reaches EOF as
    /// soon as the child is reaped; the timeout only guards against a
    /// descendant holding the pipe open.
    async fn finish(mut self) -> String {
        let bytes = match tokio::time::timeout(STDERR_DRAIN_TIMEOUT, &mut self.handle).await {
            Ok(Ok(bytes)) => bytes,
            _ => return String::new(),
        };
        String::from_utf8_lossy(&bytes).trim().to_string()
    }
}

impl Drop for StderrTail {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// Appends `bytes` to a bounded stderr ring buffer, dropping the oldest bytes
/// beyond [`STDERR_TAIL_BYTES`].
fn push_tail(tail: &mut VecDeque<u8>, bytes: &[u8]) {
    tail.extend(bytes);
    while tail.len() > STDERR_TAIL_BYTES {
        tail.pop_front();
    }
}

/// Attaches the captured FFmpeg stderr tail to a failure message.
fn with_stderr_tail(err: String, tail: &str) -> String {
    if tail.is_empty() {
        err
    } else {
        format!("{err}; FFmpeg stderr: {tail}")
    }
}

/// Decodes one downloaded media file to LiveKit PCM frames.
///
/// The media was fetched up front by [`crate::voice::ytdlp`] to a temp file;
/// `media` owns that file and deletes it when this function returns.
///
/// Every wait on the FFmpeg side process is bounded: the stdout read loop by
/// `READ_INACTIVITY_TIMEOUT`, the post-EOF feeder/exit-status settlement by
/// `SETTLE_TIMEOUT`. The child is unconditionally killed and reaped when the
/// pump returns without having reaped it itself, so no `ffmpeg` outlives the
/// pump or lingers in tokio's orphan queue.
pub(crate) async fn pump_response(
    media: MediaFile,
    source: NativeAudioSource,
) -> Result<PumpOutcome, String> {
    let mut child = spawn_ffmpeg()?;
    let stderr = child
        .stderr
        .take()
        .map(StderrTail::spawn)
        .ok_or_else(|| "FFmpeg stderr pipe was not created".to_string())?;

    let result = run_pump(&mut child, media, &source).await;

    // Deterministic teardown on every path: the happy path already reaped the
    // child in `run_pump`, everything else (a timeout, an error, a closed
    // LiveKit source) kills and waits here instead of relying on
    // `kill_on_drop` alone.
    if !matches!(child.try_wait(), Ok(Some(_))) {
        let _ = child.kill().await;
    }

    // The stderr pipe reaches EOF now that the child is gone; use the tail to
    // explain a failure.
    let tail = stderr.finish().await;
    match result {
        Ok(outcome) => Ok(outcome),
        Err(err) => Err(with_stderr_tail(err, &tail)),
    }
}

/// The pump proper; [`pump_response`] owns FFmpeg's lifetime around it.
async fn run_pump(
    child: &mut Child,
    mut media: MediaFile,
    source: &NativeAudioSource,
) -> Result<PumpOutcome, String> {
    let mut ffmpeg_stdin = child
        .stdin
        .take()
        .ok_or_else(|| "FFmpeg stdin pipe was not created".to_string())?;
    let mut ffmpeg_stdout = child
        .stdout
        .take()
        .ok_or_else(|| "FFmpeg stdout pipe was not created".to_string())?;

    // The download announced a full size (`Content-Length`, or the total from
    // a `206` `Content-Range`); a file shorter than that was truncated upstream
    // and is treated as an interrupted stream rather than a finished track.
    let expected_len = media.expected_len();
    // A read failure during the download (a reset after a partial body) makes
    // the file incomplete even when no length was announced.
    let download_failure = media.take_interrupted();

    // Open the downloaded file for feeding. Opened before the task so a
    // missing file is a plain error rather than a silently empty track.
    let mut file = File::open(media.path())
        .await
        .map_err(|err| format!("Failed to open the downloaded media file: {err}"))?;

    // Feed compressed bytes independently so FFmpeg stdout is drained at the
    // same time. Awaiting the whole file first can deadlock when stdout fills.
    let feeder = tokio::spawn(async move {
        let mut buffer = [0u8; READ_BUFFER_BYTES];
        let mut fed: u64 = 0;
        loop {
            let read = match file.read(&mut buffer).await {
                Ok(0) => break,
                Ok(read) => read,
                Err(err) => {
                    return Ok(FeedOutcome::Interrupted(format!(
                        "Failed to read the downloaded media file: {err}"
                    )));
                }
            };
            ffmpeg_stdin
                .write_all(&buffer[..read])
                .await
                .map_err(|err| format!("Failed to feed media to FFmpeg: {err}"))?;
            fed += read as u64;
        }
        if let Some(reason) = download_failure {
            return Ok(FeedOutcome::Interrupted(reason));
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
    let mut feeder = AbortOnDrop::new(feeder);

    let mut read_buffer = [0u8; READ_BUFFER_BYTES];
    let mut pending = Vec::with_capacity(FRAME_BYTES * 2);
    let stop = loop {
        let read = match tokio::time::timeout(
            READ_INACTIVITY_TIMEOUT,
            ffmpeg_stdout.read(&mut read_buffer),
        )
        .await
        {
            Ok(Ok(read)) => read,
            Ok(Err(err)) => {
                break DecodeStop::Error(format!("Failed to read decoded FFmpeg audio: {err}"));
            }
            // A stalled decoder is an interruption, not the end of the track:
            // reporting a stall as a finished track would cut the track short.
            Err(_) => {
                break DecodeStop::Outcome(PumpOutcome::Interrupted(format!(
                    "FFmpeg produced no decoded audio for {} seconds",
                    READ_INACTIVITY_TIMEOUT.as_secs()
                )));
            }
        };

        if read == 0 {
            break DecodeStop::Eof;
        }

        pending.extend_from_slice(&read_buffer[..read]);
        let mut consumed = 0;
        let mut source_closed = false;
        while pending.len() - consumed >= FRAME_BYTES {
            let frame = &pending[consumed..consumed + FRAME_BYTES];
            if !capture_pcm(source, frame).await {
                source_closed = true;
                break;
            }
            consumed += FRAME_BYTES;
        }
        if consumed > 0 {
            pending.drain(..consumed);
        }
        if source_closed {
            break DecodeStop::Outcome(PumpOutcome::SourceClosed);
        }
    };

    // The final packet may not fill a complete 20 ms frame; hold it back and
    // zero-pad it only once the feeder and exit status settled, so a failed
    // or interrupted stream is not followed by a fragment of audio.
    let tail_frame = match stop {
        DecodeStop::Eof => {
            if pending.is_empty() {
                None
            } else {
                let mut final_frame = vec![0u8; FRAME_BYTES];
                final_frame[..pending.len()].copy_from_slice(&pending);
                Some(final_frame)
            }
        }
        DecodeStop::Outcome(outcome) => return Ok(outcome),
        DecodeStop::Error(err) => return Err(err),
    };

    // stdout has reached EOF, so FFmpeg has closed its output. The HTTP body
    // (or the process) may still be unfinished: a slowly trickling body with
    // no total timeout would otherwise keep this wait unbounded, so the pump
    // would never report the track as finished and the queue would freeze.
    let feeder_result = match tokio::time::timeout(SETTLE_TIMEOUT, feeder.handle()).await {
        Ok(joined) => joined.map_err(|err| format!("HTTP media feeder task failed: {err}"))?,
        Err(_) => {
            feeder.abort();
            return Ok(PumpOutcome::Interrupted(format!(
                "HTTP media stream did not finish within {} seconds of FFmpeg closing its output",
                SETTLE_TIMEOUT.as_secs()
            )));
        }
    };

    // Now collect FFmpeg's exit status and surface either source-download or
    // decode failures.
    let status = match tokio::time::timeout(SETTLE_TIMEOUT, child.wait()).await {
        Ok(Ok(status)) => status,
        Ok(Err(err)) => return Err(format!("Failed to wait for FFmpeg: {err}")),
        Err(_) => {
            let _ = child.kill().await;
            return Err(format!(
                "FFmpeg did not exit within {} seconds of closing its output",
                SETTLE_TIMEOUT.as_secs()
            ));
        }
    };

    // An interrupted download takes precedence over FFmpeg's exit status:
    // when stdin closes early FFmpeg logs "partial file" and still exits 0,
    // so the status alone cannot tell a truncated track from a finished one.
    if let FeedOutcome::Interrupted(reason) = feeder_result? {
        return Ok(PumpOutcome::Interrupted(reason));
    }
    if !status.success() {
        return Err(format!("FFmpeg exited with status {status}"));
    }

    // The stream finished cleanly: flush the zero-padded final frame so the
    // final decoded samples still reach LiveKit.
    if let Some(final_frame) = tail_frame
        && !capture_pcm(source, &final_frame).await
    {
        return Ok(PumpOutcome::SourceClosed);
    }

    debug!("FFmpeg stream reached EOF");
    Ok(PumpOutcome::TrackFinished)
}

/// Reports a media file that ended before its declared length. Returns `None`
/// when the length was unknown or fully delivered.
fn truncation_reason(expected_len: Option<u64>, fed: u64) -> Option<String> {
    expected_len
        .filter(|expected| fed < *expected)
        .map(|expected| format!("HTTP media stream ended early: fed {fed} of {expected} bytes"))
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
        .stderr(Stdio::piped())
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
    use super::{
        FRAME_BYTES, FRAME_SAMPLES, NUM_CHANNELS, SAMPLE_RATE, STDERR_TAIL_BYTES, push_tail,
        truncation_reason, with_stderr_tail,
    };
    use std::collections::VecDeque;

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
    fn stderr_tail_keeps_only_the_last_bytes() {
        let mut tail = VecDeque::new();
        push_tail(&mut tail, b"first");
        push_tail(&mut tail, &vec![b'x'; STDERR_TAIL_BYTES]);
        push_tail(&mut tail, b"last");
        assert_eq!(tail.len(), STDERR_TAIL_BYTES);
        let text: Vec<u8> = tail.into_iter().collect();
        assert!(text.ends_with(b"last"));
        assert!(!text.starts_with(b"first"));
    }

    #[test]
    fn stderr_tail_is_attached_to_failures_only_when_present() {
        assert_eq!(with_stderr_tail("boom".to_string(), ""), "boom");
        assert_eq!(
            with_stderr_tail("boom".to_string(), "Invalid data"),
            "boom; FFmpeg stderr: Invalid data"
        );
    }
}
