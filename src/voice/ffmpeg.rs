//! FFmpeg decoder for the compressed media downloaded from the googlevideo
//! stream URL that yt-dlp resolves for a YouTube video.
//!
//! A complete media file (a cache hit, a short track, or a full download) is
//! handed to FFmpeg directly with `-i <path>`. A long track is a
//! [`ChunkedStream`]: FFmpeg reads it with `-i pipe:0` while a feeder task
//! pulls bounded `Range` chunks and writes them to FFmpeg's stdin. The stdin
//! pipe's backpressure is what keeps the stream seamless: as long as chunks
//! arrive faster than realtime the pipe never runs dry and there is no gap,
//! and a paused pump that stops reading stdout makes FFmpeg block, which stops
//! the feeder from prefetching too far ahead.
//!
//! Decoded s16le PCM is read from stdout and complete 20 ms stereo frames are
//! handed to the LiveKit native source; neither the media file nor the decoded
//! track is buffered in full memory.
//!
//! Pause and volume are runtime controls, not decode-time options: a paused
//! pump stops publishing (and stops reading, so FFmpeg blocks on its full
//! stdout pipe) until resumed, and the volume scales the decoded samples just
//! before they are published. Pause/resume/volume therefore never restart
//! FFmpeg, and the temp file stays owned by the guild's playback state so it is
//! not re-downloaded. Only a seek (restart, or a retry from an offset) needs a
//! new decoder process, still reading the same file.

use std::{
    collections::VecDeque,
    path::Path,
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering},
    },
    time::Duration,
};

use livekit::webrtc::{audio_frame::AudioFrame, audio_source::native::NativeAudioSource};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, ChildStderr, ChildStdin, Command},
    task::JoinHandle,
};
use tracing::{debug, warn};

use super::ytdlp::ChunkedStream;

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
/// The loudest per-guild playback volume the `!volume` command is allowed to
/// set. The gain is applied to already-decoded samples, so higher values would
/// clip. `GuildVolume` clamps to this; the 💥 easter egg deliberately goes
/// above it (see [`BLAST_VOLUME_PERCENT`]).
pub(crate) const MAX_VOLUME_PERCENT: u8 = 200;
/// The gain applied while a 💥 reaction sits on the now-playing message: 1000%
/// (+20 dB), far above the `!volume` cap, so the s16 samples saturate and the
/// audio audibly distorts. The pump clamps its gain to this (not to
/// [`MAX_VOLUME_PERCENT`]) so the easter egg can reach it.
pub(crate) const BLAST_VOLUME_PERCENT: u16 = 1_000;

/// Where in a track a decode should start.
///
/// Position is tracked as "milliseconds of audio published to LiveKit": the
/// pump counts the frames it captured into the source, starting at this
/// offset. Pause and volume are not part of the spec: they are applied at
/// publish time through [`PlaybackControl`], so they never restart the
/// decoder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct PlaybackSpec {
    /// Milliseconds into the track the decode starts at (0 = the beginning).
    pub offset_ms: u64,
}

impl PlaybackSpec {
    /// The `-ss` value for `offset_ms`, in seconds with millisecond precision.
    fn seek_arg(&self) -> String {
        format!("{}.{:03}", self.offset_ms / 1000, self.offset_ms % 1000)
    }
}

/// Tracks the absolute position inside the track a pump has published to the
/// LiveKit source.
///
/// Shared between the pump task (which advances it once per published 20 ms
/// frame) and the guild actor (which reads it to report positions and to
/// retry an interrupted decode from where it stopped).
#[derive(Debug)]
pub(crate) struct PlaybackProgress {
    position_ms: AtomicU64,
}

impl PlaybackProgress {
    /// A counter for one pump that starts at `start_ms` into the track.
    #[cfg(test)]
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

    /// Resets the position to the start of the track (used when a restart
    /// re-decodes the file from 0:00).
    pub(crate) fn restart(&self) {
        self.position_ms.store(0, Ordering::Relaxed);
    }

    /// Moves the position to `offset_ms` (used when a retry re-decodes the
    /// same file from the position it had reached).
    pub(crate) fn seek(&self, offset_ms: u64) {
        self.position_ms.store(offset_ms, Ordering::Relaxed);
    }
}

/// The runtime controls of one playing track, shared between the pump task and
/// the guild actor.
///
/// The actor flips the pause flag and sets the volume in place while the same
/// decoder keeps running; the pump reads both once per published 20 ms frame
/// and records the position it has reached. Nothing here touches FFmpeg or the
/// temp file, so pause/resume/volume never re-download or re-decode.
#[derive(Debug)]
pub(crate) struct PlaybackControl {
    progress: PlaybackProgress,
    paused: AtomicBool,
    /// How many 20 ms audio frames this pump has published. Unlike the
    /// position (`progress`), which a seek/restart also moves, this counter
    /// only advances when a real decoded frame reaches LiveKit, so the stall
    /// watchdog ([`StallWatch`]) can tell "still decoding" from "stuck".
    frames_published: AtomicU64,
    /// The effective gain in percent: the guild's `!volume` setting, or
    /// [`BLAST_VOLUME_PERCENT`] while a 💥 reaction is active. Wider than the
    /// command's `u8` percent so the easter egg can exceed [`MAX_VOLUME_PERCENT`].
    volume_percent: AtomicU16,
}

impl PlaybackControl {
    /// Controls for a decode starting at `offset_ms` at `volume_percent`.
    pub(crate) fn new(offset_ms: u64, volume_percent: u16) -> Arc<Self> {
        Arc::new(Self {
            progress: PlaybackProgress {
                position_ms: AtomicU64::new(offset_ms),
            },
            paused: AtomicBool::new(false),
            frames_published: AtomicU64::new(0),
            volume_percent: AtomicU16::new(volume_percent.min(BLAST_VOLUME_PERCENT)),
        })
    }

    /// How many 20 ms frames this pump has published to LiveKit so far. The
    /// stall watchdog compares it between ticks: it only moves when a decoded
    /// frame actually reached the source.
    pub(crate) fn frames_published(&self) -> u64 {
        self.frames_published.load(Ordering::Relaxed)
    }

    /// How far into the track playback has reached, in milliseconds.
    pub(crate) fn position_ms(&self) -> u64 {
        self.progress.position_ms()
    }

    /// Pauses or resumes publishing frames.
    pub(crate) fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::Relaxed);
    }

    /// Whether playback is currently paused.
    pub(crate) fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Relaxed)
    }

    /// Sets the playback volume, clamped to the loudest gain the pump supports
    /// (the 💥 blast gain, which is above the `!volume` cap).
    pub(crate) fn set_volume_percent(&self, percent: u16) {
        self.volume_percent
            .store(percent.min(BLAST_VOLUME_PERCENT), Ordering::Relaxed);
    }

    /// The current playback volume in percent.
    pub(crate) fn volume_percent(&self) -> u16 {
        self.volume_percent.load(Ordering::Relaxed)
    }

    /// Records one published 20 ms frame, advancing the position.
    fn record_frame(&self) {
        self.progress.record_frame();
        self.frames_published.fetch_add(1, Ordering::Relaxed);
    }

    /// Moves the position back to 0 (the decoder will be restarted from the
    /// beginning of the same file).
    pub(crate) fn restart(&self) {
        self.progress.restart();
    }

    /// Moves the position to `offset_ms` (the decoder will retry the same file
    /// from this offset).
    pub(crate) fn seek(&self, offset_ms: u64) {
        self.progress.seek(offset_ms);
    }
}

const READ_BUFFER_BYTES: usize = FRAME_BYTES * 4;
/// How long the decoder may produce no output before it is treated as stalled.
/// A paused pump does not read at all and is exempt from this bound.
const READ_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a playing track may publish no frames before the stall watchdog
/// warns about it. Well below [`READ_INACTIVITY_TIMEOUT`], which is where the
/// pump finally gives up: the warning is the diagnostic that explains a
/// playback that went quiet.
pub(crate) const STALL_WARN_AFTER: Duration = Duration::from_secs(5);

/// What the stall watchdog decided at one tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StallEvent {
    /// Frames are still being published, the pump is paused, or a stall was
    /// already reported and has not ended yet.
    None,
    /// A stall just started: no frame has been published for this long.
    Warn { silent_for: Duration },
}

/// The pure timing logic of the no-frames watchdog: the pump reports how many
/// frames it has published and whether it is paused, once per tick, and this
/// decides whether to warn.
///
/// A stall is reported **once**, when the frame count has not moved for
/// [`STALL_WARN_AFTER`]; the stall ends (and a later one can be reported
/// again) as soon as a frame is published. A paused pump is exempt: while
/// paused no frames are expected, and the clock is reset so the paused
/// interval is never counted as a stall.
#[derive(Debug, Default)]
pub(crate) struct StallWatch {
    /// The frame count at the last tick, if any tick happened yet.
    last_frames: Option<u64>,
    /// How long the frame count has been unchanged (since the last frame, or
    /// since the last tick that observed a change).
    silent_for: Duration,
    /// Whether the current stall has already been reported.
    warned: bool,
}

impl StallWatch {
    /// Observes one tick. `frames` is the pump's published-frame count,
    /// `paused` its pause flag, and `elapsed` the time since the previous tick
    /// (zero for the baseline tick).
    pub(crate) fn tick(&mut self, frames: u64, paused: bool, elapsed: Duration) -> StallEvent {
        let changed = match self.last_frames {
            None => true, // the first tick only establishes the baseline
            Some(previous) => previous != frames,
        };
        self.last_frames = Some(frames);
        if paused || changed {
            self.silent_for = Duration::ZERO;
            self.warned = false;
            return StallEvent::None;
        }
        self.silent_for += elapsed;
        if self.silent_for >= STALL_WARN_AFTER && !self.warned {
            self.warned = true;
            return StallEvent::Warn {
                silent_for: self.silent_for,
            };
        }
        StallEvent::None
    }
}
/// How long FFmpeg gets to exit after it closed its stdout. Without this bound
/// a decoder that never exits keeps the pump alive forever after stdout EOF,
/// so the track never reports finished and the queue freezes.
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

/// Decodes `path` (a downloaded media temp file owned by the guild's playback
/// state) to LiveKit PCM frames, starting at `spec.offset_ms`.
///
/// The file is not owned by this call: pause, resume, volume changes, a
/// restart, and a retry-at-offset all re-use the same file, and the guild's
/// playback state deletes it when the track ends or is skipped/stopped.
///
/// `control` carries the pause flag and the volume between the actor and this
/// task; it is read once per 20 ms frame, so flipping it never restarts FFmpeg.
///
/// Every wait on the FFmpeg side process is bounded: the stdout read loop by
/// `READ_INACTIVITY_TIMEOUT` (not applied while paused), the post-EOF
/// exit-status settlement by `SETTLE_TIMEOUT`. The child is unconditionally
/// killed and reaped when the pump returns without having reaped it itself, so
/// no `ffmpeg` outlives the pump or lingers in tokio's orphan queue.
pub(crate) async fn pump_response(
    path: &Path,
    source: NativeAudioSource,
    spec: PlaybackSpec,
    control: Arc<PlaybackControl>,
) -> Result<PumpOutcome, String> {
    let mut child = spawn_ffmpeg(path, spec)?;
    let stderr = child
        .stderr
        .take()
        .map(StderrTail::spawn)
        .ok_or_else(|| "FFmpeg stderr pipe was not created".to_string())?;

    let result = run_pump(&mut child, &source, &control).await;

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

/// How the chunk feeder ended. `Complete` means the whole streamed body
/// reached FFmpeg and its stdin was closed; `Interrupted` means the stream
/// stopped early (a chunk request failed, the URL could not be refreshed, or
/// the byte backstop was crossed), which is an interruption rather than a
/// finished track.
enum FeedOutcome {
    Complete,
    Interrupted(String),
}

/// Aborts the chunk feeder when the pump returns or is cancelled (skip/stop/
/// leave/restart), so the feeder's FFmpeg stdin handle drops and FFmpeg sees
/// EOF; the child is killed by its `kill_on_drop` and the pump's teardown.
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

/// Decodes a chunked stream (`-i pipe:0`) to LiveKit PCM frames while a
/// feeder task writes the body's chunks to FFmpeg's stdin.
///
/// The stream is shared (`Arc`) with the guild's playback state, which owns
/// the temp file: this call only reads from it. The feeder pulls one chunk at
/// a time and blocks on the stdin write, so chunks arrive as fast as FFmpeg
/// consumes them and the pipe never runs dry while chunks arrive faster than
/// realtime — the track plays seamlessly across chunk boundaries. The seek for
/// a non-zero `spec.offset_ms` is output-side (after `-i`), since a pipe cannot
/// be seeked.
///
/// Every wait is bounded and the child is torn down deterministically exactly
/// as in [`pump_response`]. A feeder failure or interruption takes precedence
/// over FFmpeg's exit status: FFmpeg exits `0` with a "partial file" warning
/// when its stdin closes early, so the status alone cannot tell a truncated
/// stream from a finished one.
pub(crate) async fn pump_stream(
    stream: Arc<ChunkedStream>,
    source: NativeAudioSource,
    spec: PlaybackSpec,
    control: Arc<PlaybackControl>,
) -> Result<PumpOutcome, String> {
    let mut child = spawn_ffmpeg_stream(spec)?;
    let stderr = child
        .stderr
        .take()
        .map(StderrTail::spawn)
        .ok_or_else(|| "FFmpeg stderr pipe was not created".to_string())?;
    let ffmpeg_stdin = child
        .stdin
        .take()
        .ok_or_else(|| "FFmpeg stdin pipe was not created".to_string())?;

    // Feed the stream in the background so FFmpeg's stdout is drained at the
    // same time (awaiting the whole body first would deadlock once stdout
    // fills). Writing each chunk keeps the previous one applied before the
    // next request, so at most one chunk is buffered in memory.
    let feeder = tokio::spawn(feed_chunks(stream, ffmpeg_stdin));
    let mut feeder = AbortOnDrop::new(feeder);

    let result = run_pump_with_feeder(&mut child, &source, &control, &mut feeder).await;

    // Deterministic teardown on every path: the happy path already reaped the
    // child in `run_pump_with_feeder`, everything else (a timeout, an error, a
    // closed LiveKit source) kills and waits here instead of relying on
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

/// The chunk feeder: pulls chunks from `stream` and writes each to FFmpeg's
/// stdin, closing stdin once the body is complete so FFmpeg sees EOF and
/// finishes the track.
async fn feed_chunks(stream: Arc<ChunkedStream>, mut stdin: ChildStdin) -> FeedOutcome {
    loop {
        match stream.next_chunk().await {
            Ok(Some(chunk)) => {
                if let Err(err) = stdin.write_all(&chunk).await {
                    // FFmpeg closed its stdin (it stopped consuming): the pump
                    // will report whatever the decode did.
                    return FeedOutcome::Interrupted(format!(
                        "Failed to feed media to FFmpeg: {err}"
                    ));
                }
            }
            Ok(None) => break,
            Err(err) => {
                // A chunk failure interrupts the track (the session retries
                // once) rather than failing it outright.
                return FeedOutcome::Interrupted(format!("{err}"));
            }
        }
    }
    if let Err(err) = stdin.shutdown().await {
        return FeedOutcome::Interrupted(format!("Failed to close FFmpeg stdin: {err}"));
    }
    FeedOutcome::Complete
}

/// The pump proper for a streamed body: identical stdout/frame handling to
/// [`run_pump`], plus the feeder outcome which takes precedence over FFmpeg's
/// exit status.
async fn run_pump_with_feeder(
    child: &mut Child,
    source: &NativeAudioSource,
    control: &PlaybackControl,
    feeder: &mut AbortOnDrop<FeedOutcome>,
) -> Result<PumpOutcome, String> {
    let mut ffmpeg_stdout = child
        .stdout
        .take()
        .ok_or_else(|| "FFmpeg stdout pipe was not created".to_string())?;

    let mut read_buffer = [0u8; READ_BUFFER_BYTES];
    let mut pending = Vec::with_capacity(FRAME_BYTES * 2);
    let stop = loop {
        // While paused, publish silence from the same source instead of
        // reading: FFmpeg's stdout pipe fills and blocks, which stops it
        // consuming stdin, which stops the feeder prefetching ahead.
        while control.is_paused() {
            if !publish_pause_frame(source).await {
                return Ok(PumpOutcome::SourceClosed);
            }
        }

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
            while control.is_paused() {
                if !publish_pause_frame(source).await {
                    source_closed = true;
                    break;
                }
            }
            if source_closed {
                break;
            }
            let frame = &pending[consumed..consumed + FRAME_BYTES];
            if !capture_pcm(source, frame, control).await {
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

    // The final packet may not fill a complete 20 ms frame; hold it back until
    // the feeder and exit status settled, so an interrupted stream is not
    // followed by a fragment of audio.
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

    // stdout has reached EOF, so FFmpeg has closed its output. The feeder may
    // still be finishing: bound that wait so a stream that never ends cannot
    // keep the pump alive forever (the track would never report finished).
    let feed_outcome = match tokio::time::timeout(SETTLE_TIMEOUT, feeder.handle()).await {
        Ok(joined) => joined.map_err(|err| format!("Media chunk feeder task failed: {err}"))?,
        Err(_) => {
            feeder.abort();
            return Ok(PumpOutcome::Interrupted(format!(
                "The media stream did not finish within {} seconds of FFmpeg closing its output",
                SETTLE_TIMEOUT.as_secs()
            )));
        }
    };

    // Collect the exit status within a bound, so a decoder that never exits
    // cannot keep the pump alive forever.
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

    // An interrupted stream takes precedence over FFmpeg's exit status: when
    // stdin closes early FFmpeg logs "partial file" and still exits 0, so the
    // status alone cannot tell a truncated track from a finished one.
    if let FeedOutcome::Interrupted(reason) = feed_outcome {
        return Ok(PumpOutcome::Interrupted(reason));
    }
    if !status.success() {
        return Err(format!("FFmpeg exited with status {status}"));
    }

    // The stream finished cleanly: flush the zero-padded final frame so the
    // final decoded samples still reach LiveKit.
    if let Some(final_frame) = tail_frame
        && !capture_pcm(source, &final_frame, control).await
    {
        return Ok(PumpOutcome::SourceClosed);
    }

    debug!("FFmpeg stream reached EOF");
    Ok(PumpOutcome::TrackFinished)
}

/// The pump proper; [`pump_response`] owns FFmpeg's lifetime around it.
async fn run_pump(
    child: &mut Child,
    source: &NativeAudioSource,
    control: &PlaybackControl,
) -> Result<PumpOutcome, String> {
    let mut ffmpeg_stdout = child
        .stdout
        .take()
        .ok_or_else(|| "FFmpeg stdout pipe was not created".to_string())?;

    let mut read_buffer = [0u8; READ_BUFFER_BYTES];
    let mut pending = Vec::with_capacity(FRAME_BYTES * 2);
    let stop = loop {
        // While paused, publish silence from the same source instead of
        // reading: FFmpeg's stdout pipe fills and blocks, so no audio is
        // decoded and discarded ahead of the resume point, and the published
        // microphone stays alive. The inactivity bound does not apply while
        // paused, since a paused pump is expected to produce no audio.
        while control.is_paused() {
            if !publish_pause_frame(source).await {
                return Ok(PumpOutcome::SourceClosed);
            }
        }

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
            // A pause that lands mid-buffer stops publishing here; the rest
            // of the buffered bytes stay in `pending` and are published after
            // the resume, so no frame is lost or skipped across a pause.
            while control.is_paused() {
                if !publish_pause_frame(source).await {
                    source_closed = true;
                    break;
                }
            }
            if source_closed {
                break;
            }
            let frame = &pending[consumed..consumed + FRAME_BYTES];
            if !capture_pcm(source, frame, control).await {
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

    // The final packet may not fill a complete 20 ms frame; hold it back until
    // FFmpeg's exit status settled, so a failed decode is not followed by a
    // fragment of audio.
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

    // stdout has reached EOF, so FFmpeg has closed its output. Collect the
    // exit status within a bound, so a decoder that never exits cannot keep
    // the pump alive forever (the track would never report finished).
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
    if !status.success() {
        return Err(format!("FFmpeg exited with status {status}"));
    }

    // The stream finished cleanly: flush the zero-padded final frame so the
    // final decoded samples still reach LiveKit.
    if let Some(final_frame) = tail_frame
        && !capture_pcm(source, &final_frame, control).await
    {
        return Ok(PumpOutcome::SourceClosed);
    }

    debug!("FFmpeg stream reached EOF");
    Ok(PumpOutcome::TrackFinished)
}

/// Builds the FFmpeg argument list for reading `path` from `spec`.
///
/// The downloaded file is complete and verified, so it is passed as a normal
/// input (`-i <path>`). Volume is applied to the decoded samples at publish
/// time ([`scale_samples`]), not with `-af volume=`, so a volume change never
/// restarts the decoder. The only remaining decode-time option is `-ss`, used
/// for a restart (offset 0 is omitted) or a retry-at-offset: an input-side
/// seek in a seekable file is fast and exact for decoding from that point,
/// and it is the one thing that genuinely needs a new decoder position.
fn ffmpeg_args(path: &Path, spec: PlaybackSpec) -> Vec<String> {
    let mut args: Vec<String> = ["-hide_banner", "-nostats", "-loglevel", "warning"]
        .iter()
        .map(|arg| (*arg).to_string())
        .collect();
    // Seek before the input: the temp file is seekable, so FFmpeg can jump
    // straight to the offset without decoding-and-discarding the prefix.
    if spec.offset_ms > 0 {
        args.push("-ss".to_string());
        args.push(spec.seek_arg());
    }
    args.push("-i".to_string());
    args.push(path.to_string_lossy().into_owned());
    args.extend(
        [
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
        ]
        .iter()
        .map(|arg| (*arg).to_string()),
    );
    args
}

fn spawn_ffmpeg(path: &Path, spec: PlaybackSpec) -> Result<Child, String> {
    Command::new("ffmpeg")
        .args(ffmpeg_args(path, spec))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| format!("Failed to start FFmpeg (is it installed?): {err}"))
}

/// Builds the FFmpeg argument list for a streamed body read from stdin.
///
/// The media arrives on `pipe:0`, which cannot be seeked, so `-ss` (a
/// non-zero resume offset) is an OUTPUT option placed after `-i`: it discards
/// decoded audio up to the offset instead of seeking in the pipe. Volume
/// stays a per-sample publish-time gain ([`scale_samples`]) here too.
fn ffmpeg_stream_args(spec: PlaybackSpec) -> Vec<String> {
    let mut args: Vec<String> = [
        "-hide_banner",
        "-nostats",
        "-loglevel",
        "warning",
        "-i",
        "pipe:0",
    ]
    .iter()
    .map(|arg| (*arg).to_string())
    .collect();
    if spec.offset_ms > 0 {
        args.push("-ss".to_string());
        args.push(spec.seek_arg());
    }
    args.extend(
        [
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
        ]
        .iter()
        .map(|arg| (*arg).to_string()),
    );
    args
}

fn spawn_ffmpeg_stream(spec: PlaybackSpec) -> Result<Child, String> {
    Command::new("ffmpeg")
        .args(ffmpeg_stream_args(spec))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| format!("Failed to start FFmpeg (is it installed?): {err}"))
}

/// Scales one s16 sample by `volume_percent` (percent), saturating at the i16
/// range so loud gain cannot wrap around. The percent is a `u16` so the 💥
/// blast gain ([`BLAST_VOLUME_PERCENT`]) can exceed the `!volume` cap; the
/// product still fits an i32 for any `u16` percent (`32767 * 65535 < i32::MAX`).
fn scale_sample(sample: i16, volume_percent: u16) -> i16 {
    if volume_percent == u16::from(DEFAULT_VOLUME_PERCENT) {
        return sample;
    }
    let scaled = i32::from(sample) * i32::from(volume_percent) / 100;
    scaled.clamp(i32::from(i16::MIN), i32::from(i16::MAX)) as i16
}

/// Applies the current volume to one frame of s16le samples (LE, interleaved),
/// returning the scaled samples. Unity volume copies the samples unchanged.
fn scale_samples(frame_bytes: &[u8], volume_percent: u16) -> Vec<i16> {
    frame_bytes
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| scale_sample(i16::from_le_bytes(*pair), volume_percent))
        .collect()
}

/// How often, and how long, a rejected frame is retried. LiveKit rejects a
/// capture while an aborted pump's completion callback is still pending, which
/// clears on the next 10 ms audio tick.
const CAPTURE_ATTEMPTS: u32 = 20;
const CAPTURE_RETRY_DELAY: Duration = Duration::from_millis(5);

/// Capture one frame, riding out that short window before giving up.
pub(crate) async fn capture_with_retry(source: &NativeAudioSource, frame: &AudioFrame<'_>) -> bool {
    for _ in 1..CAPTURE_ATTEMPTS {
        if source.capture_frame(frame).await.is_ok() {
            return true;
        }
        tokio::time::sleep(CAPTURE_RETRY_DELAY).await;
    }
    source.capture_frame(frame).await.is_ok()
}

async fn capture_pcm(
    source: &NativeAudioSource,
    frame_bytes: &[u8],
    control: &PlaybackControl,
) -> bool {
    debug_assert_eq!(frame_bytes.len(), FRAME_BYTES);
    let samples = scale_samples(frame_bytes, control.volume_percent());
    let frame = AudioFrame {
        data: samples.into(),
        sample_rate: SAMPLE_RATE,
        num_channels: NUM_CHANNELS,
        samples_per_channel: FRAME_SAMPLES as u32,
    };

    if !capture_with_retry(source, &frame).await {
        warn!("LiveKit rejected an audio frame; stopping the FFmpeg pump");
        return false;
    }
    control.record_frame();
    true
}

/// One 20 ms silence frame, published while paused so the microphone track
/// stays alive without advancing the track position.
async fn publish_pause_frame(source: &NativeAudioSource) -> bool {
    let frame = AudioFrame {
        data: vec![0i16; FRAME_SAMPLES * NUM_CHANNELS as usize].into(),
        sample_rate: SAMPLE_RATE,
        num_channels: NUM_CHANNELS,
        samples_per_channel: FRAME_SAMPLES as u32,
    };
    if !capture_with_retry(source, &frame).await {
        warn!("LiveKit rejected an audio frame while paused; stopping the FFmpeg pump");
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::{
        BLAST_VOLUME_PERCENT, DEFAULT_VOLUME_PERCENT, FRAME_BYTES, FRAME_MS, FRAME_SAMPLES,
        MAX_VOLUME_PERCENT, NUM_CHANNELS, PlaybackControl, PlaybackProgress, PlaybackSpec,
        SAMPLE_RATE, STALL_WARN_AFTER, STDERR_TAIL_BYTES, StallEvent, StallWatch, ffmpeg_args,
        ffmpeg_stream_args, push_tail, scale_sample, scale_samples, with_stderr_tail,
    };
    use std::{collections::VecDeque, path::Path, time::Duration};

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
    fn ffmpeg_reads_the_downloaded_file_directly() {
        // No offset: no seek, and the input is the file itself (never pipe:0).
        let args = ffmpeg_args(
            Path::new("/tmp/piebot-media-x.bin"),
            PlaybackSpec::default(),
        );
        let input = args.iter().position(|a| a == "-i").expect("-i");
        assert_eq!(
            args.get(input + 1).map(String::as_str),
            Some("/tmp/piebot-media-x.bin")
        );
        assert!(!args.iter().any(|a| a == "pipe:0"));
        // Volume is no longer an FFmpeg filter: it is applied to samples.
        assert!(!args.iter().any(|a| a == "-af"));
        assert!(!args.iter().any(|a| a == "-ss"));
        assert_eq!(args.last().map(String::as_str), Some("pipe:1"));
    }

    #[test]
    fn seek_offset_is_formatted_and_placed_before_the_input() {
        let spec = PlaybackSpec { offset_ms: 83_045 };
        assert_eq!(spec.seek_arg(), "83.045");
        let args = ffmpeg_args(Path::new("/tmp/media.bin"), spec);
        let input = args.iter().position(|a| a == "-i").expect("input");
        let seek = args.iter().position(|a| a == "-ss").expect("seek");
        // Input-side seek on the seekable temp file: before `-i <path>`.
        assert!(seek < input);
        assert_eq!(args.get(seek + 1).map(String::as_str), Some("83.045"));
        assert!(input + 1 < args.len());
    }

    #[test]
    fn volume_scales_samples_and_clamps_at_the_i16_range() {
        assert_eq!(
            scale_sample(1_000, u16::from(DEFAULT_VOLUME_PERCENT)),
            1_000
        );
        assert_eq!(scale_sample(1_000, 150), 1_500);
        assert_eq!(scale_sample(1_000, 50), 500);
        assert_eq!(scale_sample(1_000, 0), 0);
        // Negative samples scale symmetrically.
        assert_eq!(scale_sample(-1_000, 200), -2_000);
        // Loud gain saturates instead of wrapping around.
        assert_eq!(scale_sample(30_000, 200), i16::MAX);
        assert_eq!(scale_sample(-30_000, 200), i16::MIN);
        assert_eq!(scale_sample(i16::MAX, 200), i16::MAX);
    }

    #[test]
    fn blast_gain_is_above_the_volume_cap_and_distorts() {
        // The 💥 blast is louder than the `!volume` command can ever set.
        assert!(BLAST_VOLUME_PERCENT > u16::from(MAX_VOLUME_PERCENT));
        // Even a modest sample is driven past the s16 range at the blast gain:
        // the output clips (distorts) instead of playing cleanly.
        assert_eq!(scale_sample(1_000, BLAST_VOLUME_PERCENT), 10_000);
        assert_eq!(scale_sample(5_000, BLAST_VOLUME_PERCENT), i16::MAX);
        assert_eq!(scale_sample(-5_000, BLAST_VOLUME_PERCENT), i16::MIN);
        assert_eq!(scale_sample(20_000, BLAST_VOLUME_PERCENT), i16::MAX);
        // A whole frame saturates too.
        let mut loud = Vec::new();
        for sample in [10_000i16, -10_000] {
            loud.extend_from_slice(&sample.to_le_bytes());
        }
        assert_eq!(
            scale_samples(&loud, BLAST_VOLUME_PERCENT),
            vec![i16::MAX, i16::MIN]
        );
    }

    #[test]
    fn volume_scales_a_whole_le_frame() {
        // 500, -500, 32767, -32768 as little-endian s16.
        let mut bytes = Vec::new();
        for sample in [500i16, -500, 32_767, -32_768] {
            bytes.extend_from_slice(&sample.to_le_bytes());
        }
        assert_eq!(scale_samples(&bytes, 100), vec![500, -500, 32_767, -32_768]);
        assert_eq!(scale_samples(&bytes, 50), vec![250, -250, 16_383, -16_384]);
        assert_eq!(
            scale_samples(&bytes, 200),
            vec![1_000, -1_000, i16::MAX, i16::MIN]
        );
    }

    #[test]
    fn playback_control_tracks_position_under_pause_and_volume() {
        let control = PlaybackControl::new(0, u16::from(DEFAULT_VOLUME_PERCENT));
        assert_eq!(control.position_ms(), 0);
        assert!(!control.is_paused());
        assert_eq!(control.volume_percent(), u16::from(DEFAULT_VOLUME_PERCENT));

        // Pausing does not move the position: the frame loop simply stops
        // publishing.
        control.record_frame();
        assert_eq!(control.position_ms(), FRAME_MS);
        control.set_paused(true);
        assert!(control.is_paused());
        assert_eq!(control.position_ms(), FRAME_MS);
        control.set_paused(false);
        assert!(!control.is_paused());

        // Volume takes effect without touching the decoder, up to the blast
        // gain (above the `!volume` cap); anything above it is clamped.
        control.set_volume_percent(150);
        assert_eq!(control.volume_percent(), 150);
        control.set_volume_percent(u16::from(MAX_VOLUME_PERCENT));
        assert_eq!(control.volume_percent(), u16::from(MAX_VOLUME_PERCENT));
        control.set_volume_percent(BLAST_VOLUME_PERCENT);
        assert_eq!(control.volume_percent(), BLAST_VOLUME_PERCENT);
        control.set_volume_percent(u16::MAX);
        assert_eq!(control.volume_percent(), BLAST_VOLUME_PERCENT);
        control.set_volume_percent(0);
        assert_eq!(control.volume_percent(), 0);

        // A decode that starts at an offset reports from that offset.
        let resumed = PlaybackControl::new(83_045, 100);
        assert_eq!(resumed.position_ms(), 83_045);
        resumed.record_frame();
        assert_eq!(resumed.position_ms(), 83_045 + FRAME_MS);

        // A retry re-seeks the same file in place; a restart resets to 0.
        resumed.seek(10_000);
        assert_eq!(resumed.position_ms(), 10_000);
        resumed.restart();
        assert_eq!(resumed.position_ms(), 0);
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

    #[test]
    fn stream_args_read_stdin_and_place_the_seek_after_the_input() {
        // No offset: media comes from stdin, no seek, volume stays a
        // publish-time gain.
        let args = ffmpeg_stream_args(PlaybackSpec::default());
        let input = args.iter().position(|a| a == "-i").expect("-i");
        assert_eq!(args.get(input + 1).map(String::as_str), Some("pipe:0"));
        assert!(!args.iter().any(|a| a == "-ss"));
        assert!(!args.iter().any(|a| a == "-af"));
        assert_eq!(args.last().map(String::as_str), Some("pipe:1"));

        // A resume offset on a pipe cannot be sought before `-i`: `-ss` is an
        // output-side option placed after the input.
        let spec = PlaybackSpec { offset_ms: 83_045 };
        let args = ffmpeg_stream_args(spec);
        let input = args.iter().position(|a| a == "-i").expect("input");
        assert_eq!(args.get(input + 1).map(String::as_str), Some("pipe:0"));
        let seek = args.iter().position(|a| a == "-ss").expect("seek");
        assert!(seek > input, "the stream seek must be output-side");
        assert_eq!(args.get(seek + 1).map(String::as_str), Some("83.045"));
    }

    #[test]
    fn the_stall_watch_warns_once_when_no_frames_are_published() {
        let mut watch = StallWatch::default();
        let tick = Duration::from_secs(1);
        // A publishing pump never warns: every tick sees a new frame count.
        for frame in 0..20 {
            assert_eq!(watch.tick(frame, false, tick), StallEvent::None);
        }
        // The pump stalls at frame 19: nothing published for 4 ticks.
        for _ in 0..4 {
            assert_eq!(watch.tick(19, false, tick), StallEvent::None);
        }
        // The fifth silent tick crosses STALL_WARN_AFTER and warns once.
        assert_eq!(
            watch.tick(19, false, tick),
            StallEvent::Warn {
                silent_for: STALL_WARN_AFTER
            }
        );
        // Further silent ticks do not repeat the warning for the same stall.
        for _ in 0..10 {
            assert_eq!(watch.tick(19, false, tick), StallEvent::None);
        }
        // Frames resume, then a *second* stall warns again.
        assert_eq!(watch.tick(20, false, tick), StallEvent::None);
        for _ in 0..4 {
            assert_eq!(watch.tick(20, false, tick), StallEvent::None);
        }
        assert!(matches!(
            watch.tick(20, false, tick),
            StallEvent::Warn { .. }
        ));
    }

    #[test]
    fn the_stall_watch_is_silent_while_paused() {
        let mut watch = StallWatch::default();
        let tick = Duration::from_secs(1);
        assert_eq!(watch.tick(7, false, tick), StallEvent::None);
        // Paused for far longer than the threshold: no frames are expected.
        for _ in 0..30 {
            assert_eq!(watch.tick(7, true, tick), StallEvent::None);
        }
        // Resuming restarts the clock: the paused interval is not a stall, so
        // the warning still needs the full STALL_WARN_AFTER of silence after it.
        for _ in 0..4 {
            assert_eq!(watch.tick(7, false, tick), StallEvent::None);
        }
        assert!(matches!(
            watch.tick(7, false, tick),
            StallEvent::Warn { .. }
        ));
    }

    #[test]
    fn the_stall_watch_needs_a_full_silent_window() {
        // The baseline tick never warns, however long the gap was.
        let mut watch = StallWatch::default();
        assert_eq!(
            watch.tick(0, false, Duration::from_secs(60)),
            StallEvent::None
        );
        // A single silent tick shorter than the threshold does not warn either.
        assert_eq!(
            watch.tick(0, false, Duration::from_secs(1)),
            StallEvent::None
        );
    }

    #[test]
    fn published_frames_count_only_captured_frames() {
        let control = PlaybackControl::new(0, 100);
        assert_eq!(control.frames_published(), 0);
        control.record_frame();
        control.record_frame();
        assert_eq!(control.frames_published(), 2);
        // A seek moves the position without pretending a frame was published.
        control.seek(30_000);
        assert_eq!(control.frames_published(), 2);
        assert_eq!(control.position_ms(), 30_000);
    }
}
