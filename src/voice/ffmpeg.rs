//! Streaming FFmpeg decoder for the compressed media downloaded from the
//! googlevideo stream URL that yt-dlp resolves for a YouTube video.
//!
//! The fetched media file is piped to FFmpeg stdin while decoded s16le PCM is
//! read concurrently from stdout. Complete 20 ms stereo frames are handed to
//! the LiveKit native source; neither the media file nor the decoded track is
//! buffered in full memory.

use std::{
    collections::VecDeque,
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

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
/// Duration of one published PCM frame (960 samples at 48 kHz) in
/// milliseconds. A pump's published-frame count times this is how far into
/// the track the listener has heard.
pub(crate) const FRAME_MS: u64 = 20;
/// The default per-guild playback volume, in percent.
pub(crate) const DEFAULT_VOLUME_PERCENT: u8 = 100;
/// The loudest per-guild playback volume the decoder is allowed to apply. The
/// gain is applied to already-decoded samples, so higher values would clip.
pub(crate) const MAX_VOLUME_PERCENT: u8 = 200;

/// Where in a track a decode should start, and how loud it should be.
///
/// Position is tracked as "milliseconds of audio published to LiveKit": the
/// pump counts the frames it captured into the source. Pausing aborts the
/// decoder (which owns and deletes the downloaded temp file) and remembers
/// that position; resuming fetches the media again and starts a new decode
/// from the same offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PlaybackSpec {
    /// Milliseconds into the track the decode starts at (0 = the beginning).
    pub offset_ms: u64,
    /// Output volume in percent (`0..=MAX_VOLUME_PERCENT`, 100 = unchanged).
    pub volume_percent: u8,
}

impl Default for PlaybackSpec {
    fn default() -> Self {
        Self {
            offset_ms: 0,
            volume_percent: DEFAULT_VOLUME_PERCENT,
        }
    }
}

impl PlaybackSpec {
    /// The `-ss` value for `offset_ms`, in seconds with millisecond precision.
    fn seek_arg(&self) -> String {
        format!("{}.{:03}", self.offset_ms / 1000, self.offset_ms % 1000)
    }

    /// The `-af` value for the volume, or `None` for the unity gain (no
    /// filter needed when the volume is untouched).
    fn volume_filter(&self) -> Option<String> {
        if self.volume_percent == DEFAULT_VOLUME_PERCENT {
            None
        } else {
            Some(format!(
                "volume={:.2}",
                f64::from(self.volume_percent) / 100.0
            ))
        }
    }
}

/// Tracks the absolute position inside the track a pump has published to the
/// LiveKit source, so the guild actor can turn "pause now" into "resume at
/// this offset" and "change the volume" into "reopen at this offset".
///
/// Shared between the pump task (which advances it once per published 20 ms
/// frame) and the guild actor (which reads it when it aborts the pump). A
/// pump that retries from the start of the track resets it to zero.
#[derive(Debug)]
pub(crate) struct PlaybackProgress {
    position_ms: AtomicU64,
}

impl PlaybackProgress {
    /// A counter for one pump that starts at `start_ms` into the track.
    pub(crate) fn new(start_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            position_ms: AtomicU64::new(start_ms),
        })
    }

    /// Records one published 20 ms frame, advancing the position.
    fn record_frame(&self) {
        self.position_ms.fetch_add(FRAME_MS, Ordering::Relaxed);
    }

    /// How far into the track this pump has published, in milliseconds (the
    /// starting offset plus every frame it captured since).
    pub(crate) fn position_ms(&self) -> u64 {
        self.position_ms.load(Ordering::Relaxed)
    }

    /// Resets the position to the start of the track, after the pump has
    /// restarted its decode from the beginning.
    pub(crate) fn restart(&self) {
        self.position_ms.store(0, Ordering::Relaxed);
    }
}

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
    spec: PlaybackSpec,
    progress: Arc<PlaybackProgress>,
) -> Result<PumpOutcome, String> {
    let mut child = spawn_ffmpeg(spec)?;
    let stderr = child
        .stderr
        .take()
        .map(StderrTail::spawn)
        .ok_or_else(|| "FFmpeg stderr pipe was not created".to_string())?;

    let result = run_pump(&mut child, media, &source, &progress).await;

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
    progress: &PlaybackProgress,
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
            if !capture_pcm(source, frame, progress).await {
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
        && !capture_pcm(source, &final_frame, progress).await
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

/// Builds the FFmpeg argument list for `spec`.
///
/// The media arrives on stdin (`pipe:0`), so both the seek and the volume
/// filter are output-side options: `-ss` before `-i` would seek in the pipe,
/// which has no index, and an input-side `volume` filter has the same problem.
/// `-ss` placed between the input and the output (an output option) discards
/// decoded audio up to that offset, which works for a piped input; `-af` is
/// inherently an output filter, applied to the decoded 48 kHz stereo samples
/// just before the `pcm_s16le` encoder.
fn ffmpeg_args(spec: PlaybackSpec) -> Vec<String> {
    let mut args: Vec<String> = [
        "-hide_banner",
        "-nostats",
        "-loglevel",
        "warning",
        "-i",
        "pipe:0",
        "-map",
        "0:a:0",
        "-vn",
    ]
    .iter()
    .map(|arg| (*arg).to_string())
    .collect();
    // Seek to the resume offset (output-side, after the input). A zero offset
    // is omitted so a fresh track uses the plain argument list.
    if spec.offset_ms > 0 {
        args.push("-ss".to_string());
        args.push(spec.seek_arg());
    }
    if let Some(filter) = spec.volume_filter() {
        args.push("-af".to_string());
        args.push(filter);
    }
    args.extend(
        [
            "-ac",
            "2",
            "-ar",
            "48000",
            "-c:a",
            "pcm_s16le",
            "-f",
            "s16le",
            "pipe:1",
        ]
        .iter()
        .map(|arg| (*arg).to_string()),
    );
    args
}

fn spawn_ffmpeg(spec: PlaybackSpec) -> Result<Child, String> {
    Command::new("ffmpeg")
        .args(ffmpeg_args(spec))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| format!("Failed to start FFmpeg (is it installed?): {err}"))
}

async fn capture_pcm(
    source: &NativeAudioSource,
    frame_bytes: &[u8],
    progress: &PlaybackProgress,
) -> bool {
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
    progress.record_frame();
    true
}

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_VOLUME_PERCENT, FRAME_BYTES, FRAME_MS, FRAME_SAMPLES, MAX_VOLUME_PERCENT,
        NUM_CHANNELS, PlaybackProgress, PlaybackSpec, SAMPLE_RATE, STDERR_TAIL_BYTES, ffmpeg_args,
        push_tail, truncation_reason, with_stderr_tail,
    };
    use std::collections::VecDeque;

    #[test]
    fn frame_size_is_twenty_ms_of_stereo_s16le() {
        assert_eq!(FRAME_SAMPLES, 960);
        assert_eq!(SAMPLE_RATE, 48_000);
        assert_eq!(NUM_CHANNELS, 2);
        assert_eq!(FRAME_BYTES, 3_840);
        // 960 samples at 48 kHz is exactly 20 ms.
        assert_eq!(
            FRAME_SAMPLES as u64 * 1000 / u64::from(SAMPLE_RATE),
            FRAME_MS
        );
    }

    #[test]
    fn default_spec_starts_at_zero_and_unity_volume() {
        let spec = PlaybackSpec::default();
        assert_eq!(spec.offset_ms, 0);
        assert_eq!(spec.volume_percent, DEFAULT_VOLUME_PERCENT);
        assert_eq!(spec.volume_filter(), None);
        // No offset and no volume: the argument list has neither -ss nor -af.
        let args = ffmpeg_args(spec);
        assert!(!args.iter().any(|a| a == "-ss"));
        assert!(!args.iter().any(|a| a == "-af"));
        assert_eq!(args.last().map(String::as_str), Some("pipe:1"));
    }

    #[test]
    fn seek_offset_is_formatted_in_seconds_after_the_input() {
        let spec = PlaybackSpec {
            offset_ms: 83_045,
            volume_percent: 100,
        };
        assert_eq!(spec.seek_arg(), "83.045");
        let args = ffmpeg_args(spec);
        let input = args.iter().position(|a| a == "pipe:0").expect("input");
        let seek = args.iter().position(|a| a == "-ss").expect("seek");
        // Output-side seek: after the input, before the output encoder args.
        assert!(seek > input);
        assert_eq!(args.get(seek + 1).map(String::as_str), Some("83.045"));
        assert!(seek < args.iter().position(|a| a == "-c:a").expect("encoder"));
    }

    #[test]
    fn volume_filter_is_applied_output_side_and_omitted_at_100() {
        let loud = PlaybackSpec {
            offset_ms: 0,
            volume_percent: 150,
        };
        assert_eq!(loud.volume_filter().as_deref(), Some("volume=1.50"));
        let args = ffmpeg_args(loud);
        let filter = args.iter().position(|a| a == "-af").expect("-af");
        assert_eq!(
            args.get(filter + 1).map(String::as_str),
            Some("volume=1.50")
        );
        assert!(filter < args.iter().position(|a| a == "-c:a").expect("encoder"));

        // 200% and 0% are expressible (mute is `volume=0.00`).
        assert_eq!(
            PlaybackSpec {
                offset_ms: 0,
                volume_percent: MAX_VOLUME_PERCENT
            }
            .volume_filter()
            .as_deref(),
            Some("volume=2.00")
        );
        assert_eq!(
            PlaybackSpec {
                offset_ms: 0,
                volume_percent: 0
            }
            .volume_filter()
            .as_deref(),
            Some("volume=0.00")
        );
    }

    #[test]
    fn playback_progress_counts_published_frames_in_milliseconds() {
        let progress = PlaybackProgress::new(0);
        assert_eq!(progress.position_ms(), 0);
        progress.record_frame();
        assert_eq!(progress.position_ms(), FRAME_MS);
        for _ in 0..49 {
            progress.record_frame();
        }
        assert_eq!(progress.position_ms(), 1_000);

        // A pump that resumed at an offset starts from that offset.
        let resumed = PlaybackProgress::new(83_045);
        assert_eq!(resumed.position_ms(), 83_045);
        resumed.record_frame();
        assert_eq!(resumed.position_ms(), 83_045 + FRAME_MS);

        // A retry from the start of the track resets the position.
        resumed.restart();
        assert_eq!(resumed.position_ms(), 0);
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
