//! yt-dlp-based media stream resolution.
//!
//! Searches and playlists are resolved to YouTube
//! tracks, but the compressed media is resolved separately with the `yt-dlp`
//! binary. yt-dlp returns a direct `googlevideo.com` URL for an audio-only
//! format with a real `Content-Length` and byte-range support. Reqwest fetches
//! the track to a temporary file, and FFmpeg decodes it — either the whole
//! body up front for a short track, or chunk by chunk as it plays for a long
//! one. This replaces the YouTube Source plugin's `/youtube/stream` proxy,
//! which could not serve SABR-only formats and cut long bodies short.
//!
//! Every media GET carries a bounded `Range: bytes=a-b` (always starting at
//! byte 0 for the first chunk): googlevideo throttles an un-ranged request
//! (`200`) to a flat trickle and resets it after a few minutes, while a ranged
//! request is served at full speed as `206`. The total from the `206`
//! `Content-Range` picks the path: a body within [`STREAM_THRESHOLD_BYTES`] is
//! downloaded in full before decoding (the simple, seekable File path), and a
//! longer one is decoded while it downloads ([`ChunkedStream`]), so a long
//! track starts playing after the first [`STREAM_CHUNK_BYTES`] chunk instead of
//! after the whole body.
//!
//! The binary is run with a literal argument list (never through a shell),
//! bounded by [`RESOLVE_TIMEOUT`], and spawned in its own process group. The
//! standalone `yt-dlp_linux` binary is a PyInstaller onefile bootloader that
//! forks an inner python process (which may spawn `deno`): killing only the
//! bootloader leaves the inner processes running, so a timeout or cancellation
//! sends `SIGKILL` to the whole group. Each invocation also gets a private
//! `TMPDIR` (PyInstaller extracts ~85 MB to `_MEI*` there) that is removed
//! afterwards even if the run was killed.
//!
//! Error messages returned onward (and shown to users) never carry the
//! resolved googlevideo URL — it embeds the bot's public egress IP in `ip=` —
//! nor raw yt-dlp stderr or response body tails. Those stay in `tracing` logs.

use std::{
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use reqwest::{
    Client, StatusCode, Url,
    header::{self, HeaderMap},
    redirect::Policy,
};
use tokio::{
    fs::{File, OpenOptions},
    io::AsyncWriteExt,
    process::Command,
};
use tracing::{info, warn};

use crate::error::{AppError, Result};

use super::cache::env_u64;

pub use super::cache::{MediaCache, evict_media_cache};

/// Whether a media failure is about the track or about the media path.
///
/// The distinction decides what the voice session does when a prepare fails:
/// a [`Track`](Self::Track) failure is the track's own fault (it can never
/// play), so the track is dropped and the queue advances; a
/// [`Systemic`](Self::Systemic) failure (a missing/broken yt-dlp, a network or
/// HTTP failure, a full disk) says nothing about the track, so it stays queued
/// and the queue stops instead of burning through every track behind it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// The media path is broken; the track itself is fine.
    Systemic,
    /// The track itself cannot be played.
    Track,
}

/// A failure resolving or fetching a track's media, typed so the session can
/// classify it without matching on error text.
///
/// The display strings are shown to users (through
/// [`AppError::Media`](crate::error::AppError::Media)), so they never carry the
/// resolved googlevideo URL, raw yt-dlp stderr, or a filesystem path; those
/// stay in `tracing` logs.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MediaError {
    /// yt-dlp could not be started at all (missing or not executable).
    #[error("yt-dlp could not be started; check that the binary exists and is executable.")]
    YtdlpNotStarted,
    /// yt-dlp ran but exited non-zero while resolving the track.
    #[error("yt-dlp failed to resolve the track ({})", exit_code_label(*.code))]
    YtdlpExit {
        /// The process exit code, or `None` when it was killed by a signal.
        code: Option<i32>,
    },
    /// yt-dlp ran past its timeout and was killed.
    #[error("yt-dlp timed out after {seconds} seconds resolving the track")]
    YtdlpTimeout {
        /// The timeout that expired.
        seconds: u64,
    },
    /// The resolved media stream answered with a non-success HTTP status.
    #[error("The media stream was unavailable (HTTP {status}) after {attempts} attempt(s)")]
    HttpStatus {
        /// The HTTP status the media endpoint returned.
        status: u16,
        /// How many GET attempts were made before giving up.
        attempts: u32,
    },
    /// The media download failed partway through (a read error mid-body).
    #[error("The media download failed before the track was complete.")]
    DownloadFailed,
    /// The media download ended before its announced length.
    #[error("The media download was truncated before the track was complete.")]
    DownloadTruncated,
    /// The media download grew past the configured byte backstop
    /// (`MEDIA_MAX_DOWNLOAD_BYTES`).
    #[error("The media download exceeded the {mib} MiB download limit.")]
    DownloadTooLarge {
        /// The backstop that was crossed, in MiB.
        mib: u64,
    },
    /// A temp file for the download could not be created, written, or flushed.
    #[error("{0}")]
    TempFile(TempFileError),
    /// The track's identifier is not a valid YouTube video id.
    #[error("The YouTube track has an invalid video identifier `{identifier}`.")]
    UrlInvalid {
        /// The rejected identifier (truncated, never a full URL).
        identifier: String,
    },
    /// yt-dlp exited cleanly but its output was not a usable stream URL.
    #[error("{0}")]
    ResolveFailed(ResolveFailure),
    /// The network request for the media stream failed (connection, DNS,
    /// timeout, redirect rejection).
    #[error("The media stream could not be fetched: {0}")]
    Network(String),
    /// The prepare ran past the session's overall open timeout.
    #[error("Timed out while opening the media stream.")]
    OpenTimeout,
}

/// Which temp-file operation failed. Kept separate from [`MediaError`] so the
/// classification (all temp-file failures are systemic) is exhaustive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TempFileError {
    /// The temp directory could not be created.
    #[error("Failed to create the media temp directory.")]
    Directory,
    /// The temp file could not be created.
    #[error("Failed to create the media temp file.")]
    Create,
    /// A downloaded chunk could not be written.
    #[error("Failed to write the media temp file.")]
    Write,
    /// The temp file could not be flushed.
    #[error("Failed to flush the media temp file.")]
    Flush,
}

/// Why yt-dlp's output was not a usable stream URL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ResolveFailure {
    /// yt-dlp printed no URL at all.
    #[error("yt-dlp returned no stream URL.")]
    Empty,
    /// The printed URL could not be parsed.
    #[error("yt-dlp returned an invalid URL.")]
    Unparseable,
    /// The printed URL failed the https/googlevideo-host checks. The specific
    /// reason is logged, never shown (the URL carries the bot's egress IP).
    #[error("yt-dlp returned an unacceptable stream URL.")]
    Rejected,
}

impl MediaError {
    /// Whether this failure is about the track or the media path. See
    /// [`FailureKind`].
    #[must_use]
    pub fn kind(&self) -> FailureKind {
        match self {
            // A track-level failure is one the track itself explains: a bad
            // video id, yt-dlp exiting non-zero for it (a removed, private, or
            // region-locked video is the usual cause — an extractor failure
            // has already been retried once after a self-update in `run`), or
            // yt-dlp resolving it to nothing usable. The session bounds a run
            // of these with `MAX_CONSECUTIVE_START_FAILURES`, so a genuinely
            // broken yt-dlp cannot drain the whole queue either.
            //
            // A download that crossed the byte backstop is also about the
            // track: the backstop is generous (2 GiB by default, far beyond
            // any track the session's duration gate admits), so a body that
            // big is a pathological or deliberately huge track, and dropping
            // it lets the queue move on instead of stalling on it forever.
            Self::YtdlpExit { .. }
            | Self::UrlInvalid { .. }
            | Self::ResolveFailed(_)
            | Self::DownloadTooLarge { .. } => FailureKind::Track,
            // Everything else is about the media path (the binary, the
            // network, the disk): the track may well play once that is fixed.
            Self::YtdlpNotStarted
            | Self::YtdlpTimeout { .. }
            | Self::HttpStatus { .. }
            | Self::DownloadFailed
            | Self::DownloadTruncated
            | Self::TempFile(_)
            | Self::Network(_)
            | Self::OpenTimeout => FailureKind::Systemic,
        }
    }

    /// Whether this failure is systemic (the media path is broken, not the
    /// track).
    #[must_use]
    pub fn is_systemic(&self) -> bool {
        self.kind() == FailureKind::Systemic
    }
}

/// Maximum time one yt-dlp invocation may take before it is killed.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(20);
/// Maximum time a self-update invocation (`yt-dlp -U`) may take.
const SELF_UPDATE_TIMEOUT: Duration = Duration::from_secs(60);
/// Maximum time to establish the googlevideo HTTP connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum silence allowed between body reads during the fetch. The read
/// timeout applies per read, not to the whole response, so a large track on a
/// slow edge still completes; a stalled upstream fails fast so playback can
/// retry.
const READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Size of one bounded `Range` chunk on the streaming path: 2 MiB, roughly
/// 2.1 minutes of 128 kbps audio. Small enough that the first chunk arrives
/// quickly (the pre-chunked wait-up-front delay is gone); large enough that
/// the chunk loop is a handful of GETs per hour of audio.
pub const STREAM_CHUNK_BYTES: u64 = 2 << 20;
/// Bodies up to this size (24 MiB, roughly 25 minutes of 128 kbps audio) are
/// downloaded in full to the temp file before decoding; a longer body is
/// streamed. The gate is on bytes rather than duration because the response's
/// `Content-Range` total is what actually decides whether a full download
/// finishes quickly.
pub const STREAM_THRESHOLD_BYTES: u64 = 24 * 1024 * 1024;
/// Maximum number of redirects a media GET may follow. Every hop is
/// re-validated with [`stream_url_violation`]; a ranged GET of a resolved URL
/// is answered `206` directly in practice, so this only bounds a misbehaving
/// edge.
const MAX_REDIRECTS: usize = 10;
/// Environment variable overriding the yt-dlp binary location.
const YTDLP_PATH_ENV: &str = "YTDLP_PATH";
/// Default binary name, resolved through `PATH`.
const DEFAULT_YTDLP_PATH: &str = "yt-dlp";
/// Host that served googlevideo media URLs are allowed to use, plus the
/// suffix covering its numbered/CDN subdomains (`rr3---sn-....googlevideo.com`).
const STREAM_HOST: &str = "googlevideo.com";
const STREAM_HOST_SUFFIX: &str = ".googlevideo.com";
/// How much yt-dlp stderr to include in a diagnostic log line.
const STDERR_TAIL_CHARS: usize = 400;
/// How much of a non-success response body to include in a diagnostic log line.
const BODY_TAIL_CHARS: usize = 240;
/// Delays before the successive `403` retries of the resolved media URL. A
/// freshly minted `n=`-signed googlevideo URL can be rejected by the edge with
/// an empty `403` for a few seconds before it settles. The schedule is dense
/// early — attempts at 0, 1, 2, 3, 5 and 8 s — so a URL that becomes usable at
/// ~5 s is fetched then instead of at 10.5 s as a doubling backoff would. The
/// sleeps total 8 s, which leaves room for [`RESOLVE_TIMEOUT`], the
/// [`AVAILABLE_AT_MAX_WAIT`] wait and the GETs inside the session layer's
/// 120 s media-open budget (`MEDIA_OPEN_TIMEOUT`).
const STREAM_RETRY_DELAYS: [Duration; 5] = [
    Duration::from_secs(1),
    Duration::from_secs(1),
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(3),
];
/// Total GET attempts for the resolved media URL: the first request plus one
/// per entry of [`STREAM_RETRY_DELAYS`].
const STREAM_ATTEMPTS: u32 = STREAM_RETRY_DELAYS.len() as u32 + 1;
/// Longest `available_at` wait honoured before the first stream GET. A format
/// yt-dlp says becomes available further out than this is treated as unknown
/// (the fetch goes ahead and relies on the `403` retry schedule) rather than
/// stalling a prepare.
const AVAILABLE_AT_MAX_WAIT: Duration = Duration::from_secs(60);
/// Margin added to an `available_at` wait so the first GET lands strictly
/// after the advertised second.
const AVAILABLE_AT_MARGIN: Duration = Duration::from_millis(250);
/// Dedicated directory under [`std::env::temp_dir`] for downloaded media, so
/// a startup sweep can tell stray media files apart from everything else.
const MEDIA_DIR_NAME: &str = "piebot-media";
/// Prefix and suffix of a downloaded media file name inside [`MEDIA_DIR_NAME`].
const MEDIA_FILE_PREFIX: &str = "piebot-media-";
const MEDIA_FILE_SUFFIX: &str = ".bin";
/// Media files older than this are swept at startup. A live download is
/// removed by its [`MediaFile`] when decoding ends, and one fetch is bounded
/// well below an hour (a generous [`MEDIA_MAX_DOWNLOAD_BYTES`] byte backstop
/// and a 30 s read timeout), so an hour-old file can only be a leftover from a
/// process that died without running its destructors (SIGKILL, OOM).
const STALE_MEDIA_AGE: Duration = Duration::from_secs(60 * 60);
/// Parent directory for the per-invocation yt-dlp `TMPDIR`s.
const YTDLP_TMP_DIR_NAME: &str = "piebot-ytdlp";
/// Environment variable capping how many bytes one media download may write.
const MEDIA_MAX_DOWNLOAD_BYTES_ENV: &str = "MEDIA_MAX_DOWNLOAD_BYTES";
/// Default byte backstop for a single media download: 2 GiB. This is not a
/// duration limit — the session's duration gate decides what is too long
/// (at 128 kbps audio 2 GiB is roughly 37 hours) — but a sanity bound so a
/// pathological response can never fill the disk.
const DEFAULT_MEDIA_MAX_DOWNLOAD_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// yt-dlp `--print` template for one resolve: the selected format's id, its
/// `available_at` (unix seconds, or `NA`), and its stream URL, on one line.
/// `available_at` has to be printed per format: the top-level (merged) format
/// reports `NA`, while the selected audio format carries the real timestamp.
/// The URL is printed last so a `|` in its query could not shift fields.
const YTDLP_PRINT_TEMPLATE: &str = "%(format_id)s|%(available_at)s|%(url)s";

/// Literal yt-dlp arguments used for every resolution. `--ignore-config`
/// stops a user/global yt-dlp config from changing behaviour; `--js-runtimes
/// deno` names the JS runtime yt-dlp needs to solve YouTube's player
/// challenges (deno is the default-enabled runtime, but naming it keeps the
/// requirement explicit); `--print` replaces `-g` so the format's
/// `available_at` comes back alongside the URL (see [`YTDLP_PRINT_TEMPLATE`]).
/// The watch URL is appended as the final argument.
const YTDLP_BASE_ARGS: [&str; 9] = [
    "--ignore-config",
    "-q",
    "--no-warnings",
    "--no-playlist",
    "--js-runtimes",
    "deno",
    "-f",
    "bestaudio[ext=m4a]/bestaudio",
    "--print",
];

/// Arguments for a self-update run: `--ignore-config` for the same reason as
/// a resolve, and `-U` which replaces the standalone binary in place when a
/// newer release exists.
const YTDLP_UPDATE_ARGS: [&str; 2] = ["--ignore-config", "-U"];

/// Resolves audio stream URLs through yt-dlp and opens them with Reqwest.
#[derive(Clone)]
pub struct YtdlpResolver {
    /// The yt-dlp binary (name on `PATH` or an explicit path).
    path: PathBuf,
    /// Streaming HTTP client for the googlevideo URL.
    client: Client,
    /// The on-disk media cache (`MEDIA_CACHE_DIR` / `MEDIA_CACHE_MAX_BYTES` /
    /// `MEDIA_CACHE_MAX_AGE_DAYS`).
    cache: MediaCache,
    /// Byte backstop for one media download (`MEDIA_MAX_DOWNLOAD_BYTES`; `0`
    /// disables it).
    max_download_bytes: u64,
}

impl YtdlpResolver {
    /// Builds a resolver from the environment: `YTDLP_PATH` when set and
    /// non-empty, otherwise `yt-dlp` from `PATH`. The media cache is
    /// configured from `MEDIA_CACHE_DIR`, `MEDIA_CACHE_MAX_BYTES`, and
    /// `MEDIA_CACHE_MAX_AGE_DAYS` (see [`MediaCache::from_env`]); the download
    /// backstop comes from `MEDIA_MAX_DOWNLOAD_BYTES`.
    pub fn from_env() -> Result<Self> {
        let path = std::env::var(YTDLP_PATH_ENV)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_YTDLP_PATH.to_string());
        let max_download_bytes =
            env_u64(MEDIA_MAX_DOWNLOAD_BYTES_ENV).unwrap_or(DEFAULT_MEDIA_MAX_DOWNLOAD_BYTES);
        Ok(Self::new(path)?
            .with_cache(MediaCache::from_env())
            .with_max_download_bytes(max_download_bytes))
    }

    /// Replaces the cache configuration (used by [`Self::from_env`] and by
    /// tests that need an isolated cache directory).
    #[must_use]
    pub fn with_cache(mut self, cache: MediaCache) -> Self {
        self.cache = cache;
        self
    }

    /// Replaces the per-download byte backstop (`0` disables it).
    #[must_use]
    pub fn with_max_download_bytes(mut self, max_bytes: u64) -> Self {
        self.max_download_bytes = max_bytes;
        self
    }

    /// The on-disk media cache, so the voice session can pin the media file of
    /// the track it is playing (and unpin it or invalidate it when the track
    /// ends or FFmpeg fails on a cached file).
    #[must_use]
    pub fn cache(&self) -> &MediaCache {
        &self.cache
    }

    /// Builds a resolver for a specific yt-dlp binary with the default
    /// (environment-independent) cache configuration.
    pub fn new(path: impl Into<PathBuf>) -> Result<Self> {
        let client = Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(READ_TIMEOUT)
            // Only follow redirects that stay on an https googlevideo host;
            // `validate_stream_url` only checked the first hop.
            .redirect(redirect_policy())
            // Deliberately no total timeout: a media response lives for the
            // duration of the track.
            .build()
            .map_err(|err| exn::Exn::new(AppError::Http(err.without_url())))?;
        Ok(Self {
            path: path.into(),
            client,
            cache: MediaCache::default(),
            max_download_bytes: DEFAULT_MEDIA_MAX_DOWNLOAD_BYTES,
        })
    }

    /// The yt-dlp binary this resolver runs.
    #[must_use]
    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// Resolves the direct audio-only stream URL for a YouTube video id.
    pub async fn resolve_audio_url(&self, video_id: &str) -> Result<Url> {
        Ok(self.resolve_stream(video_id).await?.url)
    }

    /// Resolves the stream URL together with the selected format's
    /// `available_at` (when yt-dlp reported one).
    async fn resolve_stream(&self, video_id: &str) -> Result<ResolvedStream> {
        let stdout = self.run(video_id).await?;
        parse_stream(&stdout)
            .map_err(|err| exn::Exn::new(AppError::Media(MediaError::ResolveFailed(err))))
    }

    /// Resolves the stream URL for `video_id` and opens its compressed media as
    /// a [`MediaSource`]: a complete [`MediaFile`] for a short track, or a
    /// [`ChunkedStream`] that downloads the body in bounded chunks while FFmpeg
    /// decodes it for a long one.
    ///
    /// The media cache is checked first: a complete cached file for the video
    /// id is returned as a non-deleting [`MediaFile`] without running yt-dlp
    /// or fetching anything.
    ///
    /// Otherwise the URL is resolved and the FIRST chunk is requested with a
    /// bounded `Range: bytes=0-<STREAM_CHUNK_BYTES-1>` (a ranged GET is served
    /// at full speed as `206`, unlike an un-ranged `200` which googlevideo
    /// throttles to a trickle, and the response announces the body's total
    /// size in `Content-Range`). Both `206 Partial Content` and `200 OK` are
    /// accepted as success. The `Content-Range` total and the `206` decide the
    /// path (see [`should_stream`]):
    ///
    /// * a `206` whose total is over [`STREAM_THRESHOLD_BYTES`] (or unknown):
    ///   the first chunk is kept and returned as a [`ChunkedStream`]; the
    ///   decoder drains the rest while it plays. The caller bounds the wait
    ///   with [`MEDIA_OPEN_TIMEOUT`], which therefore still bounds
    ///   time-to-first-audio.
    /// * a short body, or a `200` that ignores the range: the body is
    ///   downloaded to the temp file in full and returned as a [`MediaFile`]
    ///   (the File path — truncation check, cache promote). A body that ends
    ///   early, or a read/write error, is a fetch failure exactly as before:
    ///   the partial temp file is deleted and the caller re-resolves and
    ///   re-fetches instead of playing a truncated file.
    ///
    /// The returned [`MediaFile`] deletes its temporary file when dropped
    /// unless it is a cached file (which outlives the playback); a
    /// [`ChunkedStream`] always owns a temp file that is deleted on drop (or
    /// promoted into the cache once the whole body arrived).
    pub async fn open_audio_stream(&self, video_id: &str) -> Result<MediaSource> {
        if let Some(media) = self.cached_media(video_id) {
            info!(
                video_id = %video_id,
                "Reusing the cached media file; skipping yt-dlp and the download"
            );
            return Ok(MediaSource::File(media));
        }
        let resolved = self.resolve_stream(video_id).await?;
        let url = resolved.url;
        info!(
            video_id = %video_id,
            host = url.host_str().unwrap_or("<missing>"),
            available_at = ?resolved.available_at,
            "Resolved the media stream URL with yt-dlp"
        );
        // yt-dlp's `available_at` says when the selected format's URL starts
        // working, so wait for it here instead of discovering the `403` and
        // backing off blindly. An `available_at` in the past (the common case)
        // means no wait; one further out than `AVAILABLE_AT_MAX_WAIT` is
        // treated as unknown and the `403` retry schedule below handles it.
        if let Some(wait) = available_at_wait(resolved.available_at, unix_now()) {
            info!(
                video_id = %video_id,
                available_at = ?resolved.available_at,
                wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
                "Waiting for the format's available_at before fetching the stream"
            );
            tokio::time::sleep(wait).await;
        }
        let response = self
            .send_range_request(&url, video_id, &chunk_range_header(0, None))
            .await?;
        let status = response.status();
        if !is_success_status(status) {
            return Err(self.status_error(response, &url, video_id).await);
        }

        let total = response_total(status, response.headers());
        if total.is_some_and(|total| exceeds_download_limit(0, total, self.max_download_bytes)) {
            // Fail before writing anything when the announced length already
            // crosses the backstop (an honest server announcing a huge body).
            warn!(
                video_id = %video_id,
                expected = ?total,
                max_bytes = self.max_download_bytes,
                "The announced media length crosses the byte backstop; not downloading"
            );
            return Err(exn::Exn::new(AppError::Media(
                MediaError::DownloadTooLarge {
                    mib: limit_mib(self.max_download_bytes),
                },
            )));
        }

        let (media, mut handle) = MediaFile::create(video_id).await?;
        let mut written: u64 = 0;
        if should_stream(status, total) {
            let first = read_bounded_body(
                response,
                chunk_len(0, total),
                video_id,
                0,
                self.max_download_bytes,
            )
            .await?;
            if first.is_empty() {
                return Err(exn::Exn::new(AppError::Media(
                    MediaError::DownloadTruncated,
                )));
            }
            write_chunk_checked(
                &mut handle,
                video_id,
                &mut written,
                &first,
                self.max_download_bytes,
            )
            .await?;
            let stream = Arc::new(ChunkedStream {
                video_id: video_id.to_string(),
                resolver: self.clone(),
                url: Mutex::new(url),
                total: Mutex::new(total),
                written: AtomicU64::new(written),
                first: Mutex::new(Some(first)),
                finished: AtomicBool::new(false),
                promoted: AtomicBool::new(false),
                media,
                max_download_bytes: self.max_download_bytes,
            });
            info!(
                video_id = %video_id,
                bytes = written,
                total,
                chunk_bytes = STREAM_CHUNK_BYTES,
                "Streaming the long media track in chunks"
            );
            return Ok(MediaSource::Stream(stream));
        }

        // The File path: drain the first slice, then fetch any remaining
        // slices from the byte already on disk. A `200` carries the whole body
        // in this response, so the loop below does not run for it.
        drain_into_file(
            response,
            &mut handle,
            video_id,
            &mut written,
            self.max_download_bytes,
        )
        .await?;
        while is_truncated_download(total, written) {
            let range = format!("bytes={written}-");
            let response = self.send_range_request(&url, video_id, &range).await?;
            let status = response.status();
            if !is_success_status(status) {
                return Err(self.status_error(response, &url, video_id).await);
            }
            let before = written;
            drain_into_file(
                response,
                &mut handle,
                video_id,
                &mut written,
                self.max_download_bytes,
            )
            .await?;
            if written == before {
                // No progress: the body ended early; the truncation check
                // below fails the fetch instead of looping forever.
                break;
            }
        }
        handle.flush().await.map_err(|err| {
            warn!(video_id = %video_id, written, error = %err, "Failed to flush the media temp file");
            exn::Exn::new(AppError::Media(MediaError::TempFile(TempFileError::Flush)))
        })?;
        // A body that ended before the announced length is a failed download,
        // not a finished track. Handing the partial file to the decoder would
        // play the beginning of the track and then restart it, so fail the
        // fetch instead; dropping `media` removes the partial file and the
        // caller re-resolves and re-fetches.
        if is_truncated_download(total, written) {
            warn!(
                video_id = %video_id,
                written,
                expected = ?total,
                "The media download ended early; discarding the truncated file"
            );
            return Err(exn::Exn::new(AppError::Media(
                MediaError::DownloadTruncated,
            )));
        }
        info!(
            video_id = %video_id,
            bytes = written,
            expected = ?total,
            host = url.host_str().unwrap_or("<missing>"),
            "Fetched the media stream to a temp file"
        );
        Ok(MediaSource::File(self.cache_or_temp(media, video_id).await))
    }

    /// Sends the media GET for `url` with `range`, retrying a `403` (a freshly
    /// minted `n=`-signed URL is rejected by the edge for a few seconds) on the
    /// dense [`STREAM_RETRY_DELAYS`] schedule. Callers first honour
    /// `available_at` when yt-dlp reported one, so this only handles a URL that
    /// is rejected even though its `available_at` has passed (or was unknown).
    async fn send_range_request(
        &self,
        url: &Url,
        video_id: &str,
        range: &str,
    ) -> Result<reqwest::Response> {
        let mut attempt: u32 = 1;
        loop {
            let response = self
                .client
                .get(url.clone())
                .header(header::RANGE, range)
                .send()
                .await
                .map_err(|err| {
                    // `without_url` keeps the googlevideo URL (which carries
                    // the egress IP in `ip=`) out of the user-facing error.
                    let err = err.without_url();
                    let described = describe_error(&err);
                    warn!(
                        video_id = %video_id,
                        error = %described,
                        "The media request failed"
                    );
                    exn::Exn::new(AppError::Media(MediaError::Network(described)))
                })?;
            if is_retryable_status(response.status()) && attempt < STREAM_ATTEMPTS {
                let delay = retry_delay(attempt);
                info!(
                    video_id = %video_id,
                    attempt,
                    delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                    "The media stream was rejected while the signed URL settles; retrying"
                );
                tokio::time::sleep(delay).await;
                attempt += 1;
                continue;
            }
            return Ok(response);
        }
    }

    /// Builds the user-facing error for a non-success media response, logging
    /// the status and body tail.
    async fn status_error(
        &self,
        response: reqwest::Response,
        url: &Url,
        video_id: &str,
    ) -> exn::Exn<AppError> {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        warn!(
            video_id = %video_id,
            status = status.as_u16(),
            has_n_param = has_n_param(url),
            body_tail = %tail(&body, BODY_TAIL_CHARS),
            "The resolved media stream returned an error status"
        );
        exn::Exn::new(AppError::Media(MediaError::HttpStatus {
            status: status.as_u16(),
            attempts: STREAM_ATTEMPTS,
        }))
    }

    /// A non-deleting [`MediaFile`] for a complete cached file of `video_id`,
    /// or `None` when the cache has nothing usable (a miss, an empty file, or
    /// a read error). A hit refreshes the file's mtime so eviction keeps the
    /// most recently played tracks.
    fn cached_media(&self, video_id: &str) -> Option<MediaFile> {
        let path = self.cache.probe(video_id)?;
        Some(MediaFile::cached(path))
    }

    /// [`Self::store_in_cache`] on a blocking thread: hashing, moving and
    /// evicting must not hold up an async worker that is feeding audio.
    async fn cache_or_temp(&self, media: MediaFile, video_id: &str) -> MediaFile {
        let cache = self.cache.clone();
        let video_id = video_id.to_string();
        let task =
            tokio::task::spawn_blocking(move || Self::store_in_cache(&cache, media, &video_id));
        match task.await {
            Ok(media) => media,
            // The task is never aborted, so a join error is a panic.
            Err(err) => std::panic::resume_unwind(err.into_panic()),
        }
    }

    /// Moves a finished download into the cache, returning a non-deleting
    /// [`MediaFile`] for the cached copy. On any cache write failure the
    /// original temp file is returned unchanged (it still plays, and is
    /// deleted when dropped).
    fn store_in_cache(cache: &MediaCache, media: MediaFile, video_id: &str) -> MediaFile {
        // The cache path is only built for a valid video id, which a download
        // that reached this point already had.
        let Some(dest) = cache.path_for(video_id) else {
            return media;
        };
        if !cache.insert(media.path(), &dest) {
            return media;
        }
        // The temp file was renamed (or copied) into the cache: disarm its
        // drop guard so dropping the returned handle never removes a file in
        // the cache. `probe` refreshes the mtime (a fresh insert is already
        // inside the eviction grace window).
        media.disarm();
        let cached = cache.probe(video_id).unwrap_or(dest);
        let evicted = cache.evict();
        if evicted > 0 {
            info!(
                files = evicted,
                "Evicted old media cache files after a cache insert"
            );
        }
        MediaFile::cached(cached)
    }

    /// Runs yt-dlp for `video_id` and returns its stdout.
    ///
    /// A non-zero exit that looks like an extractor/YouTube change (see
    /// [`extractor_failure`]) triggers one self-update and one retry: a stale
    /// yt-dlp is the usual cause, and the update takes effect on the next
    /// process. A missing, private, or unsupported video is not retried.
    async fn run(&self, video_id: &str) -> Result<String> {
        if !is_valid_video_id(video_id) {
            return Err(exn::Exn::new(AppError::Media(MediaError::UrlInvalid {
                identifier: tail(video_id, 64),
            })));
        }

        let args = resolve_args(video_id);
        let mut updated = false;
        loop {
            let output = match run_bounded(&self.path, &args, RESOLVE_TIMEOUT).await {
                Ok(output) => output,
                Err(RunError::Timeout) => {
                    warn!(
                        video_id = %video_id,
                        timeout_secs = RESOLVE_TIMEOUT.as_secs(),
                        "yt-dlp timed out; its process group was killed"
                    );
                    return Err(exn::Exn::new(AppError::Media(MediaError::YtdlpTimeout {
                        seconds: RESOLVE_TIMEOUT.as_secs(),
                    })));
                }
                Err(RunError::Io(err)) => {
                    let hint = if err.kind() == std::io::ErrorKind::NotFound {
                        "is it installed and on PATH, or is YTDLP_PATH set?"
                    } else {
                        "check that the binary is executable"
                    };
                    warn!(
                        %err,
                        binary = %self.path.display(),
                        hint,
                        "Failed to run yt-dlp"
                    );
                    return Err(exn::Exn::new(AppError::Media(MediaError::YtdlpNotStarted)));
                }
            };

            if output.status.success() {
                return Ok(String::from_utf8_lossy(&output.stdout).into_owned());
            }

            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            // The raw stderr tail stays in the logs: it can contain URLs,
            // network details, and upstream HTML, none of which belongs in a
            // chat channel.
            warn!(
                video_id = %video_id,
                status = %output.status,
                stderr_tail = %tail(stderr.trim(), STDERR_TAIL_CHARS),
                stdout_tail = %tail(stdout.trim(), STDERR_TAIL_CHARS),
                "yt-dlp failed to resolve the track"
            );

            // Update once and retry only when the failure looks like a changed
            // extractor rather than a missing video. `try_self_update` logs its
            // own outcome; a failed update leaves the binary as-is and the
            // retry simply fails the same way.
            if !updated && extractor_failure(&stderr) {
                updated = true;
                if let Some(binary) = self.path.to_str() {
                    let _ = try_self_update(binary).await;
                    continue;
                }
            }

            return Err(exn::Exn::new(AppError::Media(MediaError::YtdlpExit {
                code: output.status.code(),
            })));
        }
    }
}

/// The outcome of a [`run_bounded`] call that could not produce a status.
#[derive(Debug)]
enum RunError {
    /// The command ran past its timeout and was killed.
    Timeout,
    /// The command could not be prepared or spawned, or waiting failed.
    Io(std::io::Error),
}

/// The captured result of a bounded command run.
struct BoundedOutput {
    status: ExitStatus,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

/// Runs `path` with `args` (never through a shell), in its own process group
/// with a private `TMPDIR`, and waits at most `timeout`.
///
/// The process group matters because `yt-dlp_linux` is a PyInstaller onefile
/// bootloader: killing only the bootloader (`kill_on_drop`) leaves the inner
/// python process and any `deno` it spawned running. On timeout or drop the
/// whole group receives `SIGKILL`. The private `TMPDIR` holds PyInstaller's
/// ~85 MB `_MEI*` extraction and is removed after the run, even when killed.
/// Runs `yt-dlp -J` on `target` (a search or a YouTube URL built by the
/// caller) and returns the JSON. The error is a short message for chat: stderr
/// is only logged.
pub async fn dump_json(
    path: &Path,
    target: &str,
    timeout: Duration,
) -> std::result::Result<Vec<u8>, String> {
    let args: Vec<String> = [
        "--ignore-config",
        "-q",
        "--no-warnings",
        "--js-runtimes",
        "deno",
        "--flat-playlist",
        "--playlist-end",
        "10000",
        "--ignore-no-formats-error",
        "-J",
        "--",
        target,
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    let output = run_bounded(path, &args, timeout)
        .await
        .map_err(|err| match err {
            RunError::Timeout => "the lookup timed out".to_string(),
            RunError::Io(err) => {
                warn!("Could not run yt-dlp for a lookup: {err}");
                "yt-dlp could not be run".to_string()
            }
        })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        warn!(%target, stderr = %stderr.trim(), "yt-dlp lookup failed");
        return Err("yt-dlp could not load that".to_string());
    }
    Ok(output.stdout)
}

async fn run_bounded(
    path: &Path,
    args: &[String],
    timeout: Duration,
) -> std::result::Result<BoundedOutput, RunError> {
    let tmp = TempDirGuard::create().map_err(RunError::Io)?;
    let mut command = Command::new(path);
    command
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // Also covered by the process-group kill; this is the backstop for the
        // direct child if the group kill is unavailable.
        .kill_on_drop(true)
        .env("TMPDIR", tmp.path());
    // Put the child in its own process group (PGID = child PID) so a kill can
    // target every process it spawns.
    #[cfg(unix)]
    command.process_group(0);
    let child = command.spawn().map_err(RunError::Io)?;
    // Kills the whole group when this function returns early (timeout, wait
    // error) or the future is dropped (cancellation); disarmed once the
    // leader has exited and been reaped normally.
    let mut guard = child.id().map(GroupKillGuard::new);

    let result = tokio::time::timeout(timeout, child.wait_with_output()).await;
    match result {
        Ok(Ok(output)) => {
            if let Some(guard) = guard.take() {
                guard.disarm();
            }
            Ok(BoundedOutput {
                status: output.status,
                stdout: output.stdout,
                stderr: output.stderr,
            })
        }
        // On a timeout the `wait_with_output` future (and the `Child` inside
        // it, whose `kill_on_drop` kills the leader) was dropped by the
        // timeout; returning drops the still-armed guard, which sends SIGKILL
        // to the rest of the process group (inner python, deno).
        Ok(Err(err)) => Err(RunError::Io(err)),
        Err(_) => Err(RunError::Timeout),
    }
}

/// Sends `SIGKILL` to a whole process group. On non-Unix platforms this is a
/// no-op: the child is not put in its own group there, so signalling the group
/// would target the bot's own group.
fn kill_process_group(pgid: u32) {
    #[cfg(unix)]
    {
        if let Ok(pgid) = i32::try_from(pgid)
            && pgid > 1
        {
            // SAFETY: `kill(2)` takes no pointers and has no other preconditions;
            // the PID comes from the `Child` we just spawned in its own group,
            // so `-pgid` addresses that group only. Errors (already dead) are
            // intentionally ignored.
            unsafe {
                libc::kill(-pgid, libc::SIGKILL);
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = pgid;
    }
}

/// Kills a child's process group when dropped unless disarmed.
struct GroupKillGuard {
    pgid: u32,
    armed: bool,
}

impl GroupKillGuard {
    fn new(pgid: u32) -> Self {
        Self { pgid, armed: true }
    }

    /// The leader exited normally; descendants (if any) already released the
    /// pipes, so no group kill is needed.
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for GroupKillGuard {
    fn drop(&mut self) {
        if self.armed {
            kill_process_group(self.pgid);
        }
    }
}

/// A process-unique counter backing per-invocation temp directories.
static TMP_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

/// A per-invocation `TMPDIR` directory, removed when dropped. PyInstaller
/// extracts its bundle to `_MEI*` inside `TMPDIR`; a killed run leaves that
/// directory behind in the shared temp root, so each run gets its own
/// subdirectory that is always removed.
struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn create() -> std::io::Result<Self> {
        let seq = TMP_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir()
            .join(YTDLP_TMP_DIR_NAME)
            .join(format!("run-{}-{seq}", std::process::id()));
        std::fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        // Best effort: the process may still be exiting after a group kill.
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// A downloaded media track on disk, decoded by FFmpeg and removed when
/// dropped. The file lives in the dedicated [`media_dir`] unless it is a
/// cached track ([`MediaFile::cached`]), which lives in the media cache and
/// outlives the playback (so the next play is a cache hit).
pub struct MediaFile {
    path: PathBuf,
    /// Whether dropping this handle removes the file. `true` for a temp
    /// download, `false` for a file in the media cache. An atomic because the
    /// shared [`ChunkedStream`] promotes its temp file to the cache from a
    /// `&self` method.
    delete_on_drop: AtomicBool,
}

impl MediaFile {
    /// The path of the downloaded media file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Wraps a file in the media cache: dropping the handle leaves the file
    /// in place so the next prepare can reuse it.
    pub(crate) fn cached(path: PathBuf) -> Self {
        Self {
            path,
            delete_on_drop: AtomicBool::new(false),
        }
    }

    /// Stops this handle from deleting its file on drop. Called after the
    /// temp file has been moved into the cache: the path no longer names a
    /// temp file, and the cache owns it.
    fn disarm(&self) {
        self.delete_on_drop.store(false, Ordering::Relaxed);
    }

    /// Builds a `MediaFile` around an existing path, for unit tests that need
    /// a file owned by the playback state without a network fetch.
    #[cfg(test)]
    pub(crate) fn for_test(path: PathBuf) -> Self {
        Self {
            path,
            delete_on_drop: AtomicBool::new(true),
        }
    }

    /// Creates a uniquely named temp file and its open write handle.
    ///
    /// The OS error goes to the log only: the returned message reaches the
    /// guild channel (via `voice/session.rs`), so it must not carry a
    /// filesystem path or an errno detail. Same policy as the write/flush
    /// failures in [`YtdlpResolver::open_audio_stream`].
    async fn create(video_id: &str) -> Result<(Self, File)> {
        let dir = media_dir();
        tokio::fs::create_dir_all(&dir).await.map_err(|err| {
            warn!(dir = %dir.display(), error = %err, "Failed to create the media temp directory");
            exn::Exn::new(AppError::Media(MediaError::TempFile(
                TempFileError::Directory,
            )))
        })?;
        let path = unique_media_path(video_id);
        let handle = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await
            .map_err(|err| {
                warn!(path = %path.display(), error = %err, "Failed to create the media temp file");
                exn::Exn::new(AppError::Media(MediaError::TempFile(TempFileError::Create)))
            })?;
        Ok((
            Self {
                path,
                delete_on_drop: AtomicBool::new(true),
            },
            handle,
        ))
    }
}

impl Drop for MediaFile {
    fn drop(&mut self) {
        if self.delete_on_drop.load(Ordering::Relaxed) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Where a playing track's compressed media comes from: a complete temp or
/// cached file, or a chunked download that is fetched while it plays.
///
/// A [`MediaFile`] is a complete, seekable body (the File path: a cache hit, a
/// short track downloaded up front, or a full download); FFmpeg reads it
/// directly with `-i <path>`. A [`ChunkedStream`] owns a temp file that is
/// still being appended to: FFmpeg reads it through `-i pipe:0` with a feeder
/// task that pulls chunks with bounded `Range` requests. Cache pinning and
/// cache-entry invalidation apply only to the File variant (a stream is a
/// per-play temp file that is never a cache entry).
pub enum MediaSource {
    /// A complete body on disk (temp file or cache entry).
    File(MediaFile),
    /// A long body fetched in chunks while it is decoded.
    Stream(Arc<ChunkedStream>),
}

impl MediaSource {
    /// The temp or cached file backing this source. For a stream this is the
    /// temp file the chunks are appended to.
    #[must_use]
    pub fn path(&self) -> &Path {
        match self {
            Self::File(media) => media.path(),
            Self::Stream(stream) => stream.path(),
        }
    }

    /// Whether this source is a chunked stream (a temp file still being
    /// filled) rather than a complete file.
    #[must_use]
    pub fn is_stream(&self) -> bool {
        matches!(self, Self::Stream(_))
    }
}

/// A long track's compressed media, downloaded in bounded `Range` chunks and
/// appended to a temp file while FFmpeg decodes what has arrived.
///
/// The first chunk is fetched by [`YtdlpResolver::open_audio_stream`] (so the
/// prepare wait is one chunk, not the whole body) and handed to
/// [`Self::next_chunk`] as a buffered piece. Each later call requests the next
/// chunk starting at the bytes already on disk (`Range: bytes=<written>-<end>`),
/// appends it to the temp file and returns it for the feeder to write to
/// FFmpeg's stdin. Backpressure is the stdin pipe: a chunk is only fetched
/// when the previous one has been accepted by FFmpeg, so at most one chunk is
/// buffered in memory and the stream stays ahead of realtime as long as chunks
/// arrive faster than they play.
///
/// An expired URL (`403`/`410` mid-track: the `expire=` in the googlevideo URL
/// is outlived by a long track) re-runs `yt-dlp` once and resumes from
/// `Range: bytes=<written>-`, so a long track is not cut short by the URL's
/// lifetime. Any failure is reported as an error for the caller to treat as an
/// interruption (retry once), not as a track failure.
///
/// The struct is shared (`Arc`) between the guild's playback state (which owns
/// it, so dropping the track deletes the temp file) and the pump's feeder
/// task, hence interior mutability (`Atomics` and short-lived std mutexes; no
/// lock is held across an await).
pub struct ChunkedStream {
    /// The video id the URL was resolved for (for re-resolving an expired URL
    /// and the cache key).
    video_id: String,
    /// The resolver that fetched the first chunk: its client and cache are
    /// reused for the remaining chunks and the final cache promotion.
    resolver: YtdlpResolver,
    /// The current signed stream URL (replaced in place when it expires).
    url: Mutex<Url>,
    /// The body's total size once known (from `Content-Range`); `None` until a
    /// response announces one.
    total: Mutex<Option<u64>>,
    /// How many bytes of the body are on disk in the temp file (the start of
    /// the next `Range` request).
    written: AtomicU64,
    /// The first chunk, already on disk and delivered to FFmpeg by the first
    /// [`Self::next_chunk`] call.
    first: Mutex<Option<Vec<u8>>>,
    /// Whether the stream reached its last byte (no more chunks).
    finished: AtomicBool,
    /// Whether the temp file was promoted into the cache.
    promoted: AtomicBool,
    /// The temp file the chunks are appended to; deleted on drop unless it was
    /// promoted into the cache.
    media: MediaFile,
    /// The byte backstop (`MEDIA_MAX_DOWNLOAD_BYTES`; `0` disables it),
    /// applied to the cumulative bytes written.
    max_download_bytes: u64,
}

impl ChunkedStream {
    /// The temp file the chunks are appended to.
    #[must_use]
    pub fn path(&self) -> &Path {
        self.media.path()
    }

    /// How many bytes of the body have been written to the temp file.
    #[must_use]
    pub fn written(&self) -> u64 {
        self.written.load(Ordering::Relaxed)
    }

    /// The body's total size, once a `Content-Range` announced it.
    #[must_use]
    pub fn total(&self) -> Option<u64> {
        *self
            .total
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The next chunk of the compressed body, or `None` once the whole body
    /// has been delivered. Each returned chunk has already been appended to
    /// the temp file, so `written` advances with the returned bytes.
    pub async fn next_chunk(&self) -> Result<Option<Vec<u8>>> {
        // The first chunk was fetched (and written) by `open_audio_stream`.
        if let Some(first) = self
            .first
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            return Ok(Some(first));
        }
        if self.finished.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let start = self.written.load(Ordering::Relaxed);
        if let Some(total) = self.total()
            && start >= total
        {
            self.finish().await;
            return Ok(None);
        }
        let bytes = self.fetch_chunk(start).await?;
        if bytes.is_empty() {
            self.finish().await;
            return Ok(None);
        }
        let mut handle = OpenOptions::new()
            .append(true)
            .open(self.media.path())
            .await
            .map_err(|err| {
                warn!(
                    video_id = %self.video_id,
                    written = start,
                    error = %err,
                    "Failed to open the media temp file for the next chunk"
                );
                exn::Exn::new(AppError::Media(MediaError::TempFile(TempFileError::Write)))
            })?;
        handle.write_all(&bytes).await.map_err(|err| {
            warn!(
                video_id = %self.video_id,
                written = start,
                error = %err,
                "Failed to write the next media chunk to the temp file"
            );
            exn::Exn::new(AppError::Media(MediaError::TempFile(TempFileError::Write)))
        })?;
        let written = start.saturating_add(bytes.len() as u64);
        self.written.store(written, Ordering::Relaxed);
        // Without a known total the end is a short chunk: the server answered
        // the final `Range` with fewer bytes than were asked for (or none).
        let at_end = match self.total() {
            Some(total) => written >= total,
            None => (bytes.len() as u64) < chunk_len(start, None),
        };
        if at_end {
            self.finish().await;
        }
        Ok(Some(bytes))
    }

    /// Marks the stream finished and promotes the temp file into the cache
    /// when the whole body arrived. A stream that ended early (or was skipped
    /// or disconnected) keeps its temp file only until the `Arc` drops, which
    /// deletes it: a partial body must never be cached, since a cache hit is
    /// returned as a complete file.
    async fn finish(&self) {
        self.finished.store(true, Ordering::Relaxed);
        let Some(total) = self.total() else {
            return;
        };
        if self.written() != total {
            return;
        }
        if self.promoted.swap(true, Ordering::Relaxed) {
            return;
        }
        let Some(dest) = self.resolver.cache.path_for(&self.video_id) else {
            return;
        };
        let cache = self.resolver.cache.clone();
        let temp = self.media.path().to_path_buf();
        let task =
            tokio::task::spawn_blocking(move || cache.insert(&temp, &dest).then(|| cache.evict()));
        let evicted = match task.await {
            Ok(Some(evicted)) => evicted,
            // `None` means the insert failed, so the temp file stays a temp
            // file (dropped with the stream). A join error means the blocking
            // task panicked and there is nothing to promote: log it rather than
            // re-raising it into a feeder whose response has already been sent,
            // unlike `cache_or_temp` on a live prepare's await path.
            Ok(None) => return,
            Err(err) => {
                warn!(
                    video_id = %self.video_id,
                    ?err,
                    "The cache write for a streamed track did not complete"
                );
                return;
            }
        };
        // The temp file was moved into the cache: disarm its drop guard so
        // dropping the stream never removes the cached copy.
        self.media.disarm();
        info!(
            video_id = %self.video_id,
            bytes = total,
            evicted,
            "Streamed the whole track and moved it into the media cache"
        );
    }

    /// Fetches the chunk starting at `start`, returning its bytes (at most
    /// [`STREAM_CHUNK_BYTES`]). A `403`/`410` re-resolves the stream URL once
    /// and resumes from `start`; other failures return an error so the feeder
    /// reports an interruption.
    async fn fetch_chunk(&self, start: u64) -> Result<Vec<u8>> {
        let total = self.total();
        let want = chunk_len(start, total);
        let mut attempt: u32 = 1;
        let mut refreshed = false;
        loop {
            let url = self
                .url
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            let response = self
                .resolver
                .client
                .get(url)
                .header(header::RANGE, chunk_range_header(start, total))
                .send()
                .await
                .map_err(|err| {
                    let err = err.without_url();
                    let described = describe_error(&err);
                    warn!(
                        video_id = %self.video_id,
                        start,
                        error = %described,
                        "The media chunk request failed"
                    );
                    exn::Exn::new(AppError::Media(MediaError::Network(described)))
                })?;
            let status = response.status();
            if is_expired_url_status(status) {
                if !refreshed {
                    // The URL's `expire=` passed mid-track: re-resolve and
                    // resume from the byte already on disk.
                    refreshed = true;
                    let fresh = self.resolver.resolve_audio_url(&self.video_id).await?;
                    *self
                        .url
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()) = fresh;
                    info!(
                        video_id = %self.video_id,
                        start,
                        status = status.as_u16(),
                        "The media stream URL expired mid-track; re-resolved and resuming"
                    );
                    continue;
                }
                if attempt < STREAM_ATTEMPTS {
                    let delay = retry_delay(attempt);
                    info!(
                        video_id = %self.video_id,
                        start,
                        attempt,
                        delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                        "The media chunk was rejected while the signed URL settles; retrying"
                    );
                    tokio::time::sleep(delay).await;
                    attempt += 1;
                    continue;
                }
            }
            if !is_success_status(status) {
                warn!(
                    video_id = %self.video_id,
                    start,
                    status = status.as_u16(),
                    attempt,
                    "The media chunk request returned an error status"
                );
                return Err(exn::Exn::new(AppError::Media(MediaError::HttpStatus {
                    status: status.as_u16(),
                    attempts: attempt,
                })));
            }
            if status != StatusCode::PARTIAL_CONTENT {
                // Mid-stream, a `200` means the server ignored the range and
                // is sending the body from byte 0 again: its bytes cannot be
                // appended at `start`.
                warn!(
                    video_id = %self.video_id,
                    start,
                    status = status.as_u16(),
                    "The media chunk request was answered with the whole body; cannot resume mid-stream"
                );
                return Err(exn::Exn::new(AppError::Media(MediaError::DownloadFailed)));
            }
            // A chunk that announces a total updates the stream's total (the
            // first response's Content-Range may have carried only `*`).
            if let Some(announced) = response_total(status, response.headers()) {
                *self
                    .total
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(announced);
            }
            let mut bytes = Vec::with_capacity(usize::try_from(want).unwrap_or(0));
            let mut body = response;
            while (bytes.len() as u64) < want {
                match body.chunk().await {
                    Ok(Some(chunk)) => {
                        let take = chunk
                            .len()
                            .min(usize::try_from(want - bytes.len() as u64).unwrap_or(0));
                        if exceeds_download_limit(
                            start,
                            (bytes.len() + take) as u64,
                            self.max_download_bytes,
                        ) {
                            warn!(
                                video_id = %self.video_id,
                                start,
                                max_bytes = self.max_download_bytes,
                                "The streamed media crossed the byte backstop"
                            );
                            return Err(exn::Exn::new(AppError::Media(
                                MediaError::DownloadTooLarge {
                                    mib: limit_mib(self.max_download_bytes),
                                },
                            )));
                        }
                        bytes.extend_from_slice(&chunk[..take]);
                        if take < chunk.len() {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(err) => {
                        let err = err.without_url();
                        warn!(
                            video_id = %self.video_id,
                            start,
                            error = %describe_error(&err),
                            "The media chunk download failed partway through"
                        );
                        return Err(exn::Exn::new(AppError::Media(MediaError::DownloadFailed)));
                    }
                }
            }
            return Ok(bytes);
        }
    }
}

/// Whether a body of `total` bytes takes the chunked Stream path rather than
/// the full-download File path.
///
/// Only a `206 Partial Content` can be resumed from a byte offset, so a `200`
/// (a server that ignores `Range`) always takes the File path: its body is
/// drained in one go. A `206` streams when its body is known to be longer than
/// [`STREAM_THRESHOLD_BYTES`] or when its total is unknown (the response only
/// carried `*`, so the length cannot be judged up front).
fn should_stream(status: StatusCode, total: Option<u64>) -> bool {
    if status != StatusCode::PARTIAL_CONTENT {
        return false;
    }
    total.is_none_or(|total| total > STREAM_THRESHOLD_BYTES)
}

/// How many bytes to request in the next chunk starting at `start`. Clamped to
/// the body's remaining bytes when the total is known so the final request
/// never asks past the end.
fn chunk_len(start: u64, total: Option<u64>) -> u64 {
    match total {
        Some(total) => STREAM_CHUNK_BYTES.min(total.saturating_sub(start)),
        None => STREAM_CHUNK_BYTES,
    }
}

/// The bounded `Range` header for the chunk starting at `start`: at most
/// [`STREAM_CHUNK_BYTES`] bytes, clamped to the last byte when the total is
/// known.
fn chunk_range_header(start: u64, total: Option<u64>) -> String {
    let end = match total {
        Some(total) => start
            .saturating_add(STREAM_CHUNK_BYTES - 1)
            .min(total.saturating_sub(1)),
        None => start.saturating_add(STREAM_CHUNK_BYTES - 1),
    };
    format!("bytes={start}-{end}")
}

/// Whether a chunk/stream response says the signed URL expired: googlevideo
/// answers `403` for a settled-but-expired URL and `410 Gone` for one whose
/// `expire=` has passed.
fn is_expired_url_status(status: StatusCode) -> bool {
    status == StatusCode::FORBIDDEN || status == StatusCode::GONE
}

/// The full body size announced by a media response, when known.
///
/// A `206 Partial Content` carries the body's total in `Content-Range: bytes
/// a-b/total`; a `*` total, a malformed header, or a `200 OK` (which carries
/// no total at all) is unknown.
fn response_total(status: StatusCode, headers: &HeaderMap) -> Option<u64> {
    if status != StatusCode::PARTIAL_CONTENT {
        return None;
    }
    headers
        .get(header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok().and_then(content_range_total))
        .and_then(|total| known_length(Some(total)))
}

/// Writes `chunk` to the temp file `handle`, enforcing the cumulative byte
/// backstop and counting the bytes into `written`.
async fn write_chunk_checked(
    handle: &mut File,
    video_id: &str,
    written: &mut u64,
    chunk: &[u8],
    max_download_bytes: u64,
) -> Result<()> {
    if exceeds_download_limit(*written, chunk.len() as u64, max_download_bytes) {
        warn!(
            video_id = %video_id,
            written = *written,
            max_bytes = max_download_bytes,
            "The media download crossed the byte backstop; discarding the partial file"
        );
        return Err(exn::Exn::new(AppError::Media(
            MediaError::DownloadTooLarge {
                mib: limit_mib(max_download_bytes),
            },
        )));
    }
    *written += chunk.len() as u64;
    handle.write_all(chunk).await.map_err(|err| {
        warn!(video_id = %video_id, written = *written, error = %err, "Failed to write the media temp file");
        exn::Exn::new(AppError::Media(MediaError::TempFile(TempFileError::Write)))
    })
}

/// Drains `response`'s body into the temp file `handle`, counting the bytes
/// into `written` and enforcing the cumulative byte backstop.
async fn drain_into_file(
    mut response: reqwest::Response,
    handle: &mut File,
    video_id: &str,
    written: &mut u64,
    max_download_bytes: u64,
) -> Result<()> {
    loop {
        let chunk = match response.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => return Ok(()),
            Err(err) => {
                // Dropping the caller's `media` deletes the partial temp file.
                let err = err.without_url();
                warn!(
                    video_id = %video_id,
                    written = *written,
                    error = %describe_error(&err),
                    "The media download failed partway through; discarding the partial file"
                );
                return Err(exn::Exn::new(AppError::Media(MediaError::DownloadFailed)));
            }
        };
        write_chunk_checked(handle, video_id, written, &chunk, max_download_bytes).await?;
    }
}

/// Reads at most `want` bytes of `response`'s body into memory, enforcing the
/// byte backstop (`written_so_far` is what the temp file already holds). Used
/// for the first chunk of a streamed body, which is needed in memory both to
/// write to the temp file and to hand to FFmpeg's feeder.
async fn read_bounded_body(
    mut response: reqwest::Response,
    want: u64,
    video_id: &str,
    written_so_far: u64,
    max_download_bytes: u64,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(usize::try_from(want).unwrap_or(0));
    while (bytes.len() as u64) < want {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let take = chunk
                    .len()
                    .min(usize::try_from(want - bytes.len() as u64).unwrap_or(0));
                if exceeds_download_limit(
                    written_so_far,
                    (bytes.len() + take) as u64,
                    max_download_bytes,
                ) {
                    warn!(
                        video_id = %video_id,
                        written = written_so_far,
                        max_bytes = max_download_bytes,
                        "The streamed media crossed the byte backstop"
                    );
                    return Err(exn::Exn::new(AppError::Media(
                        MediaError::DownloadTooLarge {
                            mib: limit_mib(max_download_bytes),
                        },
                    )));
                }
                bytes.extend_from_slice(&chunk[..take]);
                if take < chunk.len() {
                    break;
                }
            }
            Ok(None) => break,
            Err(err) => {
                let err = err.without_url();
                warn!(
                    video_id = %video_id,
                    written = written_so_far,
                    error = %describe_error(&err),
                    "The media chunk download failed partway through"
                );
                return Err(exn::Exn::new(AppError::Media(MediaError::DownloadFailed)));
            }
        }
    }
    Ok(bytes)
}

/// A process-unique counter backing temp file names.
static MEDIA_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// The dedicated directory downloaded media temp files live in: a
/// subdirectory of [`std::env::temp_dir`], so [`sweep_stale_media_files`] can
/// clean up leftovers without touching unrelated temp files.
fn media_dir() -> PathBuf {
    std::env::temp_dir().join(MEDIA_DIR_NAME)
}

/// Builds a unique temp file path under [`media_dir`]. The video id is
/// included (sanitised by the caller's validation) for debuggability, and the
/// pid plus a counter make concurrent tracks distinct.
fn unique_media_path(video_id: &str) -> PathBuf {
    let id = video_id
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || *ch == '-' || *ch == '_')
        .take(64)
        .collect::<String>();
    let seq = MEDIA_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    media_dir().join(format!(
        "{MEDIA_FILE_PREFIX}{}-{id}-{seq}{MEDIA_FILE_SUFFIX}",
        std::process::id()
    ))
}

/// Removes media temp files left behind by a process that died without
/// running [`MediaFile`]'s drop (SIGKILL, OOM, crash).
///
/// Only `piebot-media-*.bin` files directly inside [`media_dir`] that are
/// older than [`STALE_MEDIA_AGE`] (one hour) are removed. A live download is
/// owned by its [`MediaFile`] and deleted when decoding ends, and one fetch is
/// bounded far below an hour, so an hour-old file can only be a leftover.
/// Missing directories and unreadable entries are ignored. Returns the number
/// of files removed.
pub fn sweep_stale_media_files() -> usize {
    sweep_stale_media_files_in(&media_dir(), STALE_MEDIA_AGE, SystemTime::now())
}

/// The testable core of [`sweep_stale_media_files`]: `now` and `max_age` are
/// passed in so the age cut-off can be exercised without changing mtimes.
fn sweep_stale_media_files_in(dir: &Path, max_age: Duration, now: SystemTime) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut removed = 0;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !name.starts_with(MEDIA_FILE_PREFIX) || !name.ends_with(MEDIA_FILE_SUFFIX) {
            continue;
        }
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        let Ok(modified) = metadata.modified() else {
            continue;
        };
        let stale = now.duration_since(modified).is_ok_and(|age| age > max_age);
        if stale && std::fs::remove_file(entry.path()).is_ok() {
            removed += 1;
        }
    }
    removed
}

/// The outcome of one self-update attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
struct UpdateOutcome {
    /// A short human-readable status line for logging.
    status: String,
    /// Whether the binary was replaced (a newer release was installed).
    updated: bool,
    /// Whether the run failed (permissions, network, timeout).
    failed: bool,
}

/// Runs the yt-dlp self-updater (`<path> --ignore-config -U`) with a timeout
/// and logs the outcome.
///
/// Returns `Some(status)` with a short line on success — `"is up to date
/// (...)"` or `"updated to ..."` — and `None` when the update failed (missing
/// binary, timeout, network error, or exit code 100). Exit `100` is yt-dlp's
/// "update failed" code and usually means the binary's directory is not
/// writable (e.g. a read-only mount), which is logged clearly.
///
/// `-U` replaces the standalone binary in place when a newer release exists
/// and exits `0` when already up to date (no rewrite, ~1 s). Because the bot
/// spawns a fresh yt-dlp process per resolve, an update takes effect on the
/// next resolve without restarting the bot. The call is idempotent and cheap
/// when up to date, so it can be called at startup, periodically via
/// [`spawn_update_task`], and once after a non-zero yt-dlp exit before a
/// resolve retry. It never panics.
pub async fn try_self_update(path: &str) -> Option<String> {
    let args: Vec<String> = YTDLP_UPDATE_ARGS
        .iter()
        .map(|arg| (*arg).to_string())
        .collect();
    let outcome = match run_bounded(Path::new(path), &args, SELF_UPDATE_TIMEOUT).await {
        Ok(output) => classify_update_output(
            output.status.success(),
            output.status.code(),
            &output.stdout,
            &output.stderr,
        ),
        Err(RunError::Timeout) => UpdateOutcome {
            status: format!(
                "yt-dlp self-update timed out after {} seconds",
                SELF_UPDATE_TIMEOUT.as_secs()
            ),
            updated: false,
            failed: true,
        },
        Err(RunError::Io(err)) => {
            // The OS error (and its source chain) goes to the log only; the
            // status line is a short summary, not a flattened error.
            warn!(
                binary = path,
                error = %describe_error(&err),
                "yt-dlp self-update could not run"
            );
            UpdateOutcome {
                status: "yt-dlp self-update could not run".to_string(),
                updated: false,
                failed: true,
            }
        }
    };
    if outcome.failed {
        warn!(binary = path, status = %outcome.status, "yt-dlp self-update failed");
    } else if outcome.updated {
        info!(
            binary = path,
            status = %outcome.status,
            "yt-dlp self-update installed a new binary; the next resolve uses it"
        );
    } else {
        info!(
            binary = path,
            status = %outcome.status,
            "yt-dlp self-update: already up to date"
        );
    }
    (!outcome.failed).then_some(outcome.status)
}

/// Runs [`try_self_update`] every `interval` forever so a long-running bot
/// picks up yt-dlp releases without a restart. Spawn it with
/// [`spawn_update_task`]. Never panics; a zero interval is ignored.
pub async fn update_loop(path: String, interval: Duration) {
    if interval.is_zero() {
        warn!("yt-dlp update loop interval is zero; not scheduling updates");
        return;
    }
    loop {
        tokio::time::sleep(interval).await;
        let _ = try_self_update(&path).await;
    }
}

/// Spawns [`update_loop`] as a detached background task. The first check runs
/// after `interval`; call [`try_self_update`] directly at startup if an
/// immediate check is wanted.
#[must_use]
pub fn spawn_update_task(path: String, interval: Duration) -> tokio::task::JoinHandle<()> {
    tokio::spawn(update_loop(path, interval))
}

/// Classifies a finished `yt-dlp -U` run. Kept pure so the exit-code and
/// output handling can be tested without running yt-dlp.
fn classify_update_output(
    success: bool,
    code: Option<i32>,
    stdout: &[u8],
    stderr: &[u8],
) -> UpdateOutcome {
    let stdout = String::from_utf8_lossy(stdout);
    let stderr = String::from_utf8_lossy(stderr);
    if success {
        for line in stdout.lines().chain(stderr.lines()) {
            if let Some(label) = line.trim().strip_prefix("Updated yt-dlp to ") {
                return UpdateOutcome {
                    status: format!("updated to {}", label.trim()),
                    updated: true,
                    failed: false,
                };
            }
        }
        for line in stdout.lines().chain(stderr.lines()) {
            let line = line.trim();
            if let Some(pos) = line.find("is up to date")
                && pos > 0
            {
                return UpdateOutcome {
                    status: line[pos..].to_string(),
                    updated: false,
                    failed: false,
                };
            }
        }
        return UpdateOutcome {
            status: "up to date".to_string(),
            updated: false,
            failed: false,
        };
    }
    let combined = format!("{stdout}\n{stderr}");
    let status = if code == Some(100) {
        if combined
            .to_ascii_lowercase()
            .contains("insufficient permissions")
        {
            "yt-dlp update failed: insufficient permissions to write the binary directory (is it read-only?)"
                .to_string()
        } else {
            "yt-dlp update failed (exit code 100)".to_string()
        }
    } else {
        format!("yt-dlp update failed ({})", exit_code_label(code))
    };
    UpdateOutcome {
        status,
        updated: false,
        failed: true,
    }
}

/// Whether a failed resolve's stderr looks like an extractor/YouTube change
/// (the failure a yt-dlp update can fix) rather than a missing, private, or
/// unsupported video.
///
/// A stale yt-dlp usually fails with a signature/player/extractor error or a
/// failed YouTube API call. A video that is simply unavailable, private,
/// removed, or age-restricted is not retried: updating would not help and the
/// extra `-U` run would only delay the error.
fn extractor_failure(stderr: &str) -> bool {
    let stderr = stderr.to_ascii_lowercase();
    let update_fixable = [
        "signature solving failed",
        "player response",
        "unable to extract",
        "nsig extraction failed",
        "failed to extract any player",
        "failed to extract",
        "youtube api",
        "extractor",
        "unable to download api page",
    ];
    let not_fixable = [
        "video unavailable",
        "private video",
        "video is private",
        "has been removed",
        "this video is not available",
        "members-only",
        "age-restricted",
        "confirm your age",
        "unsupported url",
        "is not a valid url",
        "incomplete youtube id",
    ];
    update_fixable.iter().any(|needle| stderr.contains(needle))
        && !not_fixable.iter().any(|needle| stderr.contains(needle))
}

/// Renders a process exit code for a short status message.
fn exit_code_label(code: Option<i32>) -> String {
    match code {
        Some(code) => format!("exit code {code}"),
        None => "terminated by a signal".to_string(),
    }
}

/// The redirect policy for the media client: follow a redirect only when the
/// target still passes [`stream_url_violation`] (https, no credentials, no
/// non-standard port, `googlevideo.com` or a subdomain) and the chain is at
/// most [`MAX_REDIRECTS`] hops. Anything else fails the request instead of
/// silently following the first hop's `Location` wherever it points.
fn redirect_policy() -> Policy {
    Policy::custom(
        |attempt| match redirect_decision(attempt.url(), attempt.previous().len()) {
            RedirectDecision::Follow => attempt.follow(),
            RedirectDecision::Reject(reason) => attempt.error(reason),
        },
    )
}

/// What the media client should do with a redirect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RedirectDecision {
    Follow,
    Reject(&'static str),
}

/// The redirect decision for `next` after `previous` hops have been followed.
/// `previous` counts the initial request as its first entry, matching
/// reqwest's own `Policy::limited` accounting.
fn redirect_decision(next: &Url, previous: usize) -> RedirectDecision {
    if previous > MAX_REDIRECTS {
        return RedirectDecision::Reject("too many redirects");
    }
    if stream_url_violation(next).is_some() {
        return RedirectDecision::Reject("redirect target is not an allowed googlevideo https URL");
    }
    RedirectDecision::Follow
}

/// Whether a media GET status counts as success. `206 Partial Content` is the
/// expected answer to the `Range: bytes=0-` request; `200 OK` is accepted too
/// so a server that ignores the range still works.
fn is_success_status(status: StatusCode) -> bool {
    status == StatusCode::PARTIAL_CONTENT || status == StatusCode::OK
}

/// Parses the total size from a `Content-Range` header value of the form
/// `bytes <start>-<end>/<total>` (the unit is case-insensitive, as in RFC 9110).
/// Returns `None` for an unknown total (`*`) or any value that does not fit
/// that shape: a bare `"x/5"`, a missing `bytes ` prefix, non-numeric bounds,
/// an inverted range, a range whose end is not below the total, or a total
/// that does not parse.
fn content_range_total(value: &str) -> Option<u64> {
    let trimmed = value.trim();
    let (unit, rest) = trimmed.split_once(char::is_whitespace)?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (range, total) = rest.trim().split_once('/')?;
    let (start, end) = range.trim().split_once('-')?;
    let start: u64 = start.trim().parse().ok()?;
    let end: u64 = end.trim().parse().ok()?;
    let total: u64 = total.trim().parse().ok()?;
    if end < start || end >= total {
        return None;
    }
    Some(total)
}

/// Filters a declared length down to a plausible one, mapping sentinel values
/// (`i64::MAX`, googlevideo's "unknown" marker) to `None`.
fn known_length(expected_len: Option<u64>) -> Option<u64> {
    expected_len.filter(|&len| len < UNKNOWN_LENGTH_THRESHOLD)
}

/// Whether a download wrote fewer bytes than the announced full size. An
/// unknown length (`None`) can never be judged truncated.
fn is_truncated_download(expected_len: Option<u64>, written: u64) -> bool {
    expected_len.is_some_and(|expected| written < expected)
}

/// A `Content-Length` at or above this is an "unknown length" sentinel rather
/// than a real body size.
const UNKNOWN_LENGTH_THRESHOLD: u64 = 1 << 40;

/// Whether a media GET response should be retried: only `403`, which is what
/// the edge returns for a fresh `n=`-signed URL that has not settled yet.
fn is_retryable_status(status: StatusCode) -> bool {
    status == StatusCode::FORBIDDEN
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

/// Delay before retry number `attempt` (1-based), from [`STREAM_RETRY_DELAYS`];
/// attempts past the table repeat its last entry.
fn retry_delay(attempt: u32) -> Duration {
    let index = usize::try_from(attempt.saturating_sub(1)).unwrap_or(usize::MAX);
    STREAM_RETRY_DELAYS
        .get(index)
        .or_else(|| STREAM_RETRY_DELAYS.last())
        .copied()
        .unwrap_or_default()
}

/// Seconds since the unix epoch, or `0` when the system clock is before it.
fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// Whether the stream URL carries an `n=` signature parameter (diagnostic).
fn has_n_param(url: &Url) -> bool {
    url.query_pairs().any(|(key, _)| key == "n")
}

/// Whether `video_id` is a plausible YouTube video id. YouTube ids are 11
/// base64url characters; the check is slightly permissive (up to 64 chars)
/// but rejects whitespace, `&`, `?`, `/`, and anything else that would let a
/// value change the meaning of the watch URL it is placed into.
/// Whether writing `chunk_len` more bytes on top of `written` would cross
/// `max_bytes` (`0` disables the backstop). Checked before the write so the
/// temp file never grows past the cap.
pub(crate) fn exceeds_download_limit(written: u64, chunk_len: u64, max_bytes: u64) -> bool {
    max_bytes > 0 && written.saturating_add(chunk_len) > max_bytes
}

/// A byte limit rounded up to whole MiB for a user-facing message.
fn limit_mib(max_bytes: u64) -> u64 {
    max_bytes.saturating_add(1024 * 1024 - 1) / (1024 * 1024)
}

pub(crate) fn is_valid_video_id(video_id: &str) -> bool {
    !video_id.is_empty()
        && video_id.len() <= 64
        && video_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// The full yt-dlp argument list for one video: the base args, the `--print`
/// template (the value of the trailing `--print`), then the watch URL.
fn resolve_args(video_id: &str) -> Vec<String> {
    let mut args: Vec<String> = YTDLP_BASE_ARGS
        .iter()
        .map(|arg| (*arg).to_string())
        .collect();
    args.push(YTDLP_PRINT_TEMPLATE.to_string());
    args.push(format!("https://www.youtube.com/watch?v={video_id}"));
    args
}

/// What one resolve returned: the validated stream URL plus the format's
/// `available_at`, when yt-dlp reported one.
#[derive(Debug, Clone)]
struct ResolvedStream {
    /// The validated `googlevideo.com` URL to fetch.
    url: Url,
    /// When the format becomes available, as unix seconds, if yt-dlp printed a
    /// real timestamp (`NA`, empty, or an unparseable value yields `None`).
    available_at: Option<u64>,
}

/// Splits one printed line into its `format_id`, `available_at`, and URL
/// fields. The template is `format_id|available_at|url` and the URL comes
/// last, so a `|` inside the URL's query stays part of the URL field (the
/// split is bounded to the first two separators). `None` when the line does
/// not have all three fields, which lets the caller fall back to treating it
/// as a bare URL.
fn split_print_line(line: &str) -> Option<(&str, &str, &str)> {
    let mut parts = line.splitn(3, '|');
    let format_id = parts.next()?;
    let available_at = parts.next()?;
    let url = parts.next()?;
    if format_id.is_empty() || url.is_empty() {
        return None;
    }
    Some((format_id, available_at, url))
}

/// Parses yt-dlp's `--print` output into the stream URL and its
/// `available_at`.
///
/// The first non-empty line is used. It is expected to be
/// `format_id|available_at|url` (see [`YTDLP_PRINT_TEMPLATE`]); a bare URL
/// with no separators is accepted too (as a plain `-g` would print) with no
/// `available_at`. `available_at` that is not a unix timestamp (`NA`, empty,
/// negative, or non-numeric) becomes `None`.
fn parse_stream(stdout: &str) -> std::result::Result<ResolvedStream, ResolveFailure> {
    let line = stdout
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .ok_or(ResolveFailure::Empty)?;
    let (raw_url, raw_available_at) = match split_print_line(line) {
        Some((_, available_at, url)) => (url, Some(available_at)),
        None => (line, None),
    };
    let url = validate_stream_url(raw_url)?;
    Ok(ResolvedStream {
        url,
        available_at: raw_available_at.and_then(parse_available_at),
    })
}

/// Parses an `available_at` field: unix seconds as an unsigned integer, or
/// `None` for `NA`, an empty field, a non-numeric value, or a negative one.
/// A float (yt-dlp prints an integer for `available_at`, but be tolerant) is
/// truncated to whole seconds.
fn parse_available_at(raw: &str) -> Option<u64> {
    let raw = raw.trim();
    if raw.is_empty() || raw.eq_ignore_ascii_case("NA") {
        return None;
    }
    if let Ok(seconds) = raw.parse::<u64>() {
        return Some(seconds);
    }
    // Tolerate a float timestamp such as `1798772470.5`, but reject exponents
    // or NaN/infinity shapes that `parse::<f64>` would accept.
    if raw
        .bytes()
        .all(|byte| byte.is_ascii_digit() || byte == b'.')
        && let Ok(seconds) = raw.parse::<f64>()
        && seconds.is_finite()
        && seconds >= 0.0
    {
        return Some(seconds as u64);
    }
    None
}

/// How long to wait before the first stream GET for an `available_at` of
/// `available_at` unix seconds, given `now` in unix seconds.
///
/// `None` (no wait) when the timestamp is already in the past, when it is so
/// far in the future that the link is not "settling" (`> AVAILABLE_AT_MAX_WAIT`),
/// or when it is zero/absurd. Otherwise the remaining seconds plus
/// [`AVAILABLE_AT_MARGIN`].
fn available_at_wait(available_at: Option<u64>, now: u64) -> Option<Duration> {
    let available_at = available_at?;
    let remaining = available_at.checked_sub(now)?;
    if remaining == 0 {
        return None;
    }
    let wait = Duration::from_secs(remaining);
    if wait > AVAILABLE_AT_MAX_WAIT {
        return None;
    }
    Some(wait + AVAILABLE_AT_MARGIN)
}

/// Why `url` is not an acceptable media stream URL, if it is not one: it must
/// be https, carry no credentials, use the default port, and point at a
/// `googlevideo.com` host (or one of its subdomains). Anything else —
/// localhost, a private address, or a non-Google host — is rejected so the
/// fetcher (and every redirect hop) cannot be pointed at internal services.
/// Messages name the scheme/host but never the full URL, whose query carries
/// the bot's egress IP.
fn stream_url_violation(url: &Url) -> Option<String> {
    if url.scheme() != "https" {
        return Some(format!(
            "yt-dlp returned a non-https stream URL (scheme `{}`).",
            url.scheme()
        ));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Some("yt-dlp returned a stream URL with embedded credentials.".to_string());
    }
    if let Some(port) = url.port()
        && port != 443
    {
        return Some(format!(
            "yt-dlp returned a stream URL on a non-standard port ({port})."
        ));
    }
    let Some(host) = url.host_str() else {
        return Some("yt-dlp returned a stream URL without a host.".to_string());
    };
    if !is_allowed_stream_host(host) {
        let host = host.to_ascii_lowercase();
        return Some(format!(
            "yt-dlp returned a stream URL outside {STREAM_HOST} (host `{host}`)."
        ));
    }
    None
}

/// Whether `host` is `googlevideo.com` or a subdomain of it.
fn is_allowed_stream_host(host: &str) -> bool {
    let host = host.to_ascii_lowercase();
    host == STREAM_HOST || host.ends_with(STREAM_HOST_SUFFIX)
}

/// Validates a resolved stream URL; see [`stream_url_violation`].
///
/// The error text is shown to users (via [`AppError::Media`]), so a failed
/// parse is reported without the parse detail, which stays in the log. The
/// specific violation reason is logged too: it names the scheme/host, never
/// the full URL.
fn validate_stream_url(raw: &str) -> std::result::Result<Url, ResolveFailure> {
    let url = Url::parse(raw).map_err(|err| {
        warn!(error = %err, "yt-dlp returned a URL that could not be parsed");
        ResolveFailure::Unparseable
    })?;
    if let Some(reason) = stream_url_violation(&url) {
        warn!(%reason, "yt-dlp returned an unacceptable stream URL");
        return Err(ResolveFailure::Rejected);
    }
    Ok(url)
}

/// Keeps the last `max_chars` characters of `text`, so diagnostic logs carry
/// the end of a stderr/body dump without unbounded output.
fn tail(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let skip = text.chars().count() - max_chars;
    let mut cut: String = text.chars().skip(skip).collect();
    cut.insert(0, '…');
    cut
}

#[cfg(test)]
mod tests {
    use super::{
        AVAILABLE_AT_MAX_WAIT, FailureKind, MEDIA_FILE_PREFIX, MEDIA_FILE_SUFFIX, MediaError,
        MediaFile, MediaSource, RedirectDecision, STREAM_ATTEMPTS, STREAM_CHUNK_BYTES,
        STREAM_RETRY_DELAYS, STREAM_THRESHOLD_BYTES, YTDLP_BASE_ARGS, YTDLP_PRINT_TEMPLATE,
        YTDLP_UPDATE_ARGS, available_at_wait, chunk_len, chunk_range_header,
        classify_update_output, content_range_total, describe_error, exceeds_download_limit,
        exit_code_label, extractor_failure, has_n_param, is_expired_url_status,
        is_retryable_status, is_success_status, is_truncated_download, is_valid_video_id,
        known_length, limit_mib, parse_available_at, parse_stream, redirect_decision, resolve_args,
        response_total, retry_delay, should_stream, sweep_stale_media_files_in, tail,
        unique_media_path, validate_stream_url,
    };
    use reqwest::{StatusCode, Url, header::HeaderMap, header::HeaderValue};

    const SAMPLE_URL: &str =
        "https://rr3---sn-gjo-2iaz.googlevideo.com/videoplayback?expire=1&itag=140";

    #[test]
    fn args_are_literal_and_end_with_the_watch_url() {
        assert_eq!(
            YTDLP_BASE_ARGS,
            [
                "--ignore-config",
                "-q",
                "--no-warnings",
                "--no-playlist",
                "--js-runtimes",
                "deno",
                "-f",
                "bestaudio[ext=m4a]/bestaudio",
                "--print",
            ]
        );
        assert_eq!(
            YTDLP_PRINT_TEMPLATE,
            "%(format_id)s|%(available_at)s|%(url)s"
        );
        let args = resolve_args("dQw4w9WgXcQ");
        assert_eq!(
            args.last().map(String::as_str),
            Some("https://www.youtube.com/watch?v=dQw4w9WgXcQ")
        );
        assert_eq!(
            *args.last().unwrap(),
            "https://www.youtube.com/watch?v=dQw4w9WgXcQ"
        );
        assert_eq!(args[args.len() - 2], YTDLP_PRINT_TEMPLATE);
        assert_eq!(args.len(), YTDLP_BASE_ARGS.len() + 2);
        assert_eq!(&args[..YTDLP_BASE_ARGS.len()], YTDLP_BASE_ARGS);
        // `--print` takes the template as its value, so base args must end in
        // `--print` and `resolve_args` must place the template right after it.
        assert_eq!(YTDLP_BASE_ARGS.last(), Some(&"--print"));
        assert_eq!(args[YTDLP_BASE_ARGS.len()], YTDLP_PRINT_TEMPLATE);
    }

    #[test]
    fn the_update_args_ignore_config_and_update_in_place() {
        assert_eq!(YTDLP_UPDATE_ARGS, ["--ignore-config", "-U"]);
    }

    #[test]
    fn video_ids_must_be_plain_base64url() {
        assert!(is_valid_video_id("dQw4w9WgXcQ"));
        assert!(is_valid_video_id("a-b_C9"));
        assert!(!is_valid_video_id(""));
        assert!(!is_valid_video_id("abc&autoplay=1"));
        assert!(!is_valid_video_id("abc def"));
        assert!(!is_valid_video_id("../etc/passwd"));
        assert!(!is_valid_video_id(&"a".repeat(65)));
    }

    #[test]
    fn googlevideo_https_urls_are_accepted() {
        let url = validate_stream_url(SAMPLE_URL).expect("sample url should validate");
        assert_eq!(url.host_str(), Some("rr3---sn-gjo-2iaz.googlevideo.com"));
        assert!(validate_stream_url("https://googlevideo.com/x").is_ok());
    }

    #[test]
    fn non_https_or_foreign_hosts_are_rejected() {
        assert!(validate_stream_url("http://rr3---sn.googlevideo.com/x").is_err());
        assert!(validate_stream_url("https://googlevideo.com.evil.example/x").is_err());
        assert!(validate_stream_url("https://evilgooglevideo.com/x").is_err());
        assert!(validate_stream_url("https://localhost/x").is_err());
        assert!(validate_stream_url("https://127.0.0.1/x").is_err());
        assert!(validate_stream_url("not a url").is_err());
    }

    #[test]
    fn error_messages_never_include_the_full_stream_url() {
        // A rejected URL still carries the query; the message must not.
        let err = validate_stream_url("https://evil.example/videoplayback?ip=203.0.113.7")
            .expect_err("foreign host must be rejected");
        assert_eq!(err, super::ResolveFailure::Rejected);
        let message = err.to_string();
        assert!(!message.contains("203.0.113.7"), "{message}");
        assert!(!message.contains("videoplayback"), "{message}");
    }

    #[test]
    fn redirects_must_stay_on_an_allowed_https_googlevideo_host() {
        let allowed = Url::parse(SAMPLE_URL).expect("valid url");
        assert_eq!(redirect_decision(&allowed, 1), RedirectDecision::Follow);
        assert_eq!(redirect_decision(&allowed, 10), RedirectDecision::Follow);
        assert!(matches!(
            redirect_decision(&allowed, 11),
            RedirectDecision::Reject(_)
        ));
        for bad in [
            "http://rr3---sn.googlevideo.com/videoplayback",
            "https://googlevideo.com.evil.example/x",
            "https://evilgooglevideo.com/x",
            "https://localhost/x",
            "https://127.0.0.1/x",
        ] {
            let url = Url::parse(bad).expect("valid url");
            assert!(
                matches!(redirect_decision(&url, 1), RedirectDecision::Reject(_)),
                "{bad} must not be followed"
            );
        }
    }

    #[test]
    fn redirect_policy_errors_instead_of_following_a_foreign_host() {
        // `attempt.error` turns the rejection into a request error; the
        // decision itself is the testable part (see the test above), and this
        // asserts a client can be built with the policy.
        let _client = reqwest::Client::builder()
            .redirect(super::redirect_policy())
            .build()
            .expect("client builds with the custom redirect policy");
    }

    #[test]
    fn the_first_non_empty_line_is_used() {
        let stdout = format!("\n  140|1798772470|{SAMPLE_URL}  \n141|1|https://second.example/x\n");
        let resolved = parse_stream(&stdout).expect("first line should be used");
        assert_eq!(resolved.url.as_str(), SAMPLE_URL);
        assert_eq!(resolved.available_at, Some(1_798_772_470));
    }

    #[test]
    fn a_bare_url_without_separators_is_still_accepted() {
        // A `-g`-style line has no fields; the URL is used with no
        // available_at (so no wait is scheduled).
        let resolved = parse_stream(SAMPLE_URL).expect("bare url should be used");
        assert_eq!(resolved.url.as_str(), SAMPLE_URL);
        assert_eq!(resolved.available_at, None);
    }

    #[test]
    fn the_url_field_may_contain_separators() {
        let url = "https://rr3---sn-gjo-2iaz.googlevideo.com/videoplayback?itag=140&x=a|b";
        let resolved = parse_stream(&format!("140|1798772470|{url}")).expect("parse");
        assert_eq!(resolved.url.as_str(), url);
        assert_eq!(resolved.available_at, Some(1_798_772_470));
    }

    #[test]
    fn an_na_available_at_yields_none() {
        let resolved = parse_stream(&format!("140|NA|{SAMPLE_URL}")).expect("parse");
        assert_eq!(resolved.url.as_str(), SAMPLE_URL);
        assert_eq!(resolved.available_at, None);
    }

    #[test]
    fn empty_output_and_bad_first_line_fail_clearly() {
        assert_eq!(parse_stream("").unwrap_err(), super::ResolveFailure::Empty);
        assert_eq!(
            parse_stream("   \n\n").unwrap_err(),
            super::ResolveFailure::Empty
        );
        assert_eq!(
            parse_stream("https://example.com/x").unwrap_err(),
            super::ResolveFailure::Rejected
        );
        assert_eq!(
            parse_stream("140|1798772470|https://example.com/x").unwrap_err(),
            super::ResolveFailure::Rejected
        );
        // A line with separators but no usable URL field is not a URL.
        assert_eq!(
            parse_stream("140|1798772470|").unwrap_err(),
            super::ResolveFailure::Unparseable
        );
    }

    #[test]
    fn available_at_parses_integers_and_rejects_sentinels() {
        assert_eq!(parse_available_at("1798772470"), Some(1_798_772_470));
        assert_eq!(parse_available_at(" 1798772470 "), Some(1_798_772_470));
        // A float is truncated to whole seconds.
        assert_eq!(parse_available_at("1798772470.9"), Some(1_798_772_470));
        assert_eq!(parse_available_at("NA"), None);
        assert_eq!(parse_available_at("na"), None);
        assert_eq!(parse_available_at(""), None);
        assert_eq!(parse_available_at("none"), None);
        assert_eq!(parse_available_at("-1"), None);
        assert_eq!(parse_available_at("1e9"), None);
        assert_eq!(parse_available_at("inf"), None);
        assert_eq!(parse_available_at("NaN"), None);
    }

    #[test]
    fn the_available_at_wait_skips_past_and_capped_values() {
        let now = 1_798_772_470;
        // Known and a few seconds out: wait the remaining seconds plus the
        // margin.
        assert_eq!(
            available_at_wait(Some(now + 5), now),
            Some(std::time::Duration::from_millis(5250))
        );
        // In the past or exactly now: no wait.
        assert_eq!(available_at_wait(Some(now - 10), now), None);
        assert_eq!(available_at_wait(Some(now), now), None);
        // Unknown: no wait.
        assert_eq!(available_at_wait(None, now), None);
        // Huge (a live premiere months out): treated as unknown, no wait.
        assert_eq!(available_at_wait(Some(now + 1_000_000), now), None);
        assert_eq!(available_at_wait(Some(u64::MAX), now), None);
        // The cap itself is inclusive; one second past it is not.
        assert_eq!(
            available_at_wait(Some(now + AVAILABLE_AT_MAX_WAIT.as_secs()), now),
            Some(AVAILABLE_AT_MAX_WAIT + std::time::Duration::from_millis(250))
        );
        assert_eq!(
            available_at_wait(Some(now + AVAILABLE_AT_MAX_WAIT.as_secs() + 1), now),
            None
        );
    }

    #[test]
    fn only_403_is_retried() {
        assert!(is_retryable_status(StatusCode::FORBIDDEN));
        assert!(!is_retryable_status(StatusCode::OK));
        assert!(!is_retryable_status(StatusCode::NOT_FOUND));
        assert!(!is_retryable_status(StatusCode::TOO_MANY_REQUESTS));
        assert!(!is_retryable_status(StatusCode::INTERNAL_SERVER_ERROR));
    }

    #[test]
    fn retry_delays_are_dense_early_and_fit_the_media_open_budget() {
        // Attempts land at 0, 1, 2, 3, 5 and 8 s after the first 403.
        assert_eq!(retry_delay(1), std::time::Duration::from_secs(1));
        assert_eq!(retry_delay(2), std::time::Duration::from_secs(1));
        assert_eq!(retry_delay(3), std::time::Duration::from_secs(1));
        assert_eq!(retry_delay(4), std::time::Duration::from_secs(2));
        assert_eq!(retry_delay(5), std::time::Duration::from_secs(3));
        assert_eq!(STREAM_ATTEMPTS, 6);
        let mut elapsed = std::time::Duration::ZERO;
        for attempt in 1..STREAM_ATTEMPTS {
            elapsed += retry_delay(attempt);
            assert_eq!(
                elapsed,
                std::time::Duration::from_secs([1, 2, 3, 5, 8][(attempt - 1) as usize])
            );
        }
        let total: std::time::Duration = (1..STREAM_ATTEMPTS).map(retry_delay).sum();
        assert_eq!(total, std::time::Duration::from_secs(8));
        assert_eq!(STREAM_RETRY_DELAYS.len() + 1, STREAM_ATTEMPTS as usize);
        // A link usable at ~5 s is fetched at 5 s, not 10.5 s.
        assert!(total < std::time::Duration::from_secs(10_500 / 1000));
        // The session layer bounds the whole open with MEDIA_OPEN_TIMEOUT (120s):
        // resolve + available_at wait + these retries must fit comfortably.
        let budget = std::time::Duration::from_secs(120);
        let worst = super::RESOLVE_TIMEOUT + AVAILABLE_AT_MAX_WAIT + total;
        assert!(worst < budget, "worst case {worst:?} exceeds {budget:?}");
    }

    #[test]
    fn n_param_is_detected_in_the_query() {
        let signed = validate_stream_url(
            "https://rr3---sn-gjo-2iaz.googlevideo.com/videoplayback?itag=140&n=abc123&expire=1",
        )
        .expect("signed url should validate");
        assert!(has_n_param(&signed));
        let unsigned = validate_stream_url(SAMPLE_URL).expect("sample url should validate");
        assert!(!has_n_param(&unsigned));
    }

    #[test]
    fn tail_keeps_the_end_of_long_text() {
        assert_eq!(tail("abcdef", 6), "abcdef");
        assert_eq!(tail("abcdef", 3), "…def");
        assert_eq!(tail("", 3), "");
    }

    #[test]
    fn a_range_response_and_a_plain_ok_are_both_success() {
        assert!(is_success_status(StatusCode::PARTIAL_CONTENT));
        assert!(is_success_status(StatusCode::OK));
        assert!(!is_success_status(StatusCode::FORBIDDEN));
        assert!(!is_success_status(StatusCode::NO_CONTENT));
    }

    #[test]
    fn content_range_total_is_parsed_from_the_header() {
        assert_eq!(
            content_range_total("bytes 0-3860218/3860219"),
            Some(3_860_219)
        );
        assert_eq!(content_range_total("bytes 0-999/1000"), Some(1_000));
        assert_eq!(content_range_total("BYTES 0-999/1000"), Some(1_000));
        assert_eq!(content_range_total("  bytes   0-999/1000  "), Some(1_000));
        // Unknown total, missing range part, wrong unit, inverted range, or a
        // range that does not fit `bytes start-end/total` are all rejected.
        assert_eq!(content_range_total("bytes 0-999/*"), None);
        assert_eq!(content_range_total("bytes 0-999"), None);
        assert_eq!(content_range_total("x/5"), None);
        assert_eq!(content_range_total("bytes=0-999/1000"), None);
        assert_eq!(content_range_total("items 0-999/1000"), None);
        assert_eq!(content_range_total("bytes 999-0/1000"), None);
        assert_eq!(content_range_total("bytes 0-1000/1000"), None);
        assert_eq!(content_range_total("bytes a-999/1000"), None);
        assert_eq!(content_range_total("bytes 0-999/abc"), None);
        assert_eq!(content_range_total(""), None);
        assert_eq!(content_range_total("garbage"), None);
    }

    #[test]
    fn response_total_comes_from_the_content_range_total_of_a_206() {
        let mut headers = HeaderMap::new();
        headers.insert(
            reqwest::header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 0-3860218/3860219"),
        );
        assert_eq!(
            response_total(StatusCode::PARTIAL_CONTENT, &headers),
            Some(3_860_219)
        );
        // A bounded chunk slice: the total is still the whole body's size.
        headers.insert(
            reqwest::header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 0-2097151/3860219"),
        );
        assert_eq!(
            response_total(StatusCode::PARTIAL_CONTENT, &headers),
            Some(3_860_219)
        );
        // An unknown total (`*`) or a malformed header is unknown, and a 200
        // carries no total at all.
        headers.insert(
            reqwest::header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 0-2097151/*"),
        );
        assert_eq!(response_total(StatusCode::PARTIAL_CONTENT, &headers), None);
        headers.insert(
            reqwest::header::CONTENT_RANGE,
            HeaderValue::from_static("5/5"),
        );
        assert_eq!(response_total(StatusCode::PARTIAL_CONTENT, &headers), None);
        headers.insert(
            reqwest::header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 0-3860218/3860219"),
        );
        assert_eq!(response_total(StatusCode::OK, &headers), None);
        assert_eq!(response_total(StatusCode::OK, &HeaderMap::new()), None);
        // The i64::MAX sentinel is treated as unknown.
        headers.insert(
            reqwest::header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 0-3860218/9223372036854775807"),
        );
        assert_eq!(response_total(StatusCode::PARTIAL_CONTENT, &headers), None);
    }

    #[test]
    fn chunk_ranges_are_bounded_and_clamped_to_the_last_byte() {
        // A bounded first chunk: at most STREAM_CHUNK_BYTES from byte 0.
        assert_eq!(chunk_range_header(0, None), "bytes=0-2097151");
        assert_eq!(chunk_range_header(0, Some(100_000_000)), "bytes=0-2097151");
        // The next chunk starts where the previous one ended.
        assert_eq!(
            chunk_range_header(STREAM_CHUNK_BYTES, Some(100_000_000)),
            "bytes=2097152-4194303"
        );
        // The final chunk is clamped to the last byte of the body.
        assert_eq!(
            chunk_range_header(STREAM_CHUNK_BYTES, Some(STREAM_CHUNK_BYTES + 10)),
            "bytes=2097152-2097161"
        );
        // Lengths track the same clamping.
        assert_eq!(chunk_len(0, None), STREAM_CHUNK_BYTES);
        assert_eq!(chunk_len(0, Some(100_000_000)), STREAM_CHUNK_BYTES);
        assert_eq!(
            chunk_len(STREAM_CHUNK_BYTES, Some(STREAM_CHUNK_BYTES + 10)),
            10
        );
        assert_eq!(chunk_len(10, Some(10)), 0);
    }

    #[test]
    fn stream_path_is_chosen_by_body_size_and_range_support() {
        // 206 over the threshold: streamed.
        assert!(should_stream(
            StatusCode::PARTIAL_CONTENT,
            Some(STREAM_THRESHOLD_BYTES + 1)
        ));
        // 206 at or under the threshold: the File path.
        assert!(!should_stream(
            StatusCode::PARTIAL_CONTENT,
            Some(STREAM_THRESHOLD_BYTES)
        ));
        assert!(!should_stream(StatusCode::PARTIAL_CONTENT, Some(1_000)));
        // 206 with an unknown total: streamed (the length cannot be judged).
        assert!(should_stream(StatusCode::PARTIAL_CONTENT, None));
        // A 200 ignores Range, so its body cannot be resumed: File path.
        assert!(!should_stream(StatusCode::OK, None));
        assert!(!should_stream(
            StatusCode::OK,
            Some(STREAM_THRESHOLD_BYTES * 10)
        ));
    }

    #[test]
    fn an_expired_signed_url_is_403_or_410() {
        assert!(is_expired_url_status(StatusCode::FORBIDDEN));
        assert!(is_expired_url_status(StatusCode::GONE));
        assert!(!is_expired_url_status(StatusCode::OK));
        assert!(!is_expired_url_status(StatusCode::PARTIAL_CONTENT));
        assert!(!is_expired_url_status(StatusCode::NOT_FOUND));
        // The init-time retry remains 403-only (see only_403_is_retried).
        assert!(!is_retryable_status(StatusCode::GONE));
    }

    #[test]
    fn media_source_file_and_stream_variants_report_their_kind_and_path() {
        let dir = std::env::temp_dir().join(format!(
            "piebot-media-source-test-{}-{}",
            std::process::id(),
            super::MEDIA_FILE_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("test dir");
        let file = MediaFile::for_test(dir.join("media.bin"));
        let path = file.path().to_path_buf();
        let source = MediaSource::File(file);
        assert!(!source.is_stream());
        assert_eq!(source.path(), path.as_path());
        // Dropping the File variant deletes its temp file.
        drop(source);
        assert!(!path.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_short_download_is_truncated_only_when_the_full_size_is_known() {
        assert!(!is_truncated_download(Some(1_000), 1_000));
        assert!(is_truncated_download(Some(1_000), 999));
        assert!(is_truncated_download(Some(1_000), 0));
        assert!(!is_truncated_download(None, 500));
    }

    #[test]
    fn sentinel_lengths_are_treated_as_unknown() {
        // googlevideo sends i64::MAX for muxed itag 18 bodies.
        assert_eq!(known_length(Some(i64::MAX as u64)), None);
        assert_eq!(known_length(Some(1_000)), Some(1_000));
    }

    #[test]
    fn unique_media_paths_are_distinct_and_sanitised() {
        let first = unique_media_path("dQw4w9WgXcQ");
        let second = unique_media_path("dQw4w9WgXcQ");
        assert_ne!(first, second);
        assert!(first.starts_with(std::env::temp_dir()));
        // Media files live in their own `piebot-media` directory.
        assert_eq!(
            first.parent().and_then(|p| p.file_name()),
            Some(std::ffi::OsStr::new("piebot-media"))
        );
        let name = first.file_name().and_then(|n| n.to_str()).unwrap_or("");
        assert!(name.starts_with(MEDIA_FILE_PREFIX) && name.ends_with(MEDIA_FILE_SUFFIX));
        let sanitised = unique_media_path("../../evil&x");
        let name = sanitised.file_name().and_then(|n| n.to_str()).unwrap_or("");
        assert!(!name.contains('/') && !name.contains('&') && !name.contains(".."));
    }

    #[test]
    fn sweep_removes_only_stale_media_files() {
        let dir = std::env::temp_dir().join(format!(
            "piebot-media-sweep-test-{}-{}",
            std::process::id(),
            super::MEDIA_FILE_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("test dir");
        let stale = dir.join("piebot-media-1-abc-0.bin");
        let fresh = dir.join("piebot-media-1-def-1.bin");
        let unrelated = dir.join("other.bin");
        for path in [&stale, &fresh, &unrelated] {
            std::fs::write(path, b"x").expect("write test file");
        }
        let max_age = super::STALE_MEDIA_AGE;
        // Fresh files: `now` is the real clock, so nothing is an hour old yet.
        let now = std::time::SystemTime::now();
        assert_eq!(sweep_stale_media_files_in(&dir, max_age, now), 0);
        assert!(stale.exists() && fresh.exists() && unrelated.exists());
        // A `now` past the cut-off makes the `piebot-media-*.bin` files stale;
        // the unrelated file in the same directory is still untouched.
        let later = now + max_age + super::STALE_MEDIA_AGE;
        assert_eq!(sweep_stale_media_files_in(&dir, max_age, later), 2);
        assert!(!stale.exists());
        assert!(!fresh.exists());
        assert!(unrelated.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sweep_on_a_missing_directory_is_a_no_op() {
        let dir = std::env::temp_dir().join("piebot-media-does-not-exist-test");
        assert_eq!(
            sweep_stale_media_files_in(&dir, super::STALE_MEDIA_AGE, std::time::SystemTime::now()),
            0
        );
    }

    #[test]
    fn update_outcomes_are_classified_from_output_and_exit_code() {
        let up_to_date = classify_update_output(
            true,
            Some(0),
            b"Latest version: nightly@2026.12.22 from yt-dlp/yt-dlp\n\
              yt-dlp is up to date (nightly@2026.12.22 from yt-dlp/yt-dlp)\n",
            b"",
        );
        assert_eq!(
            up_to_date.status,
            "is up to date (nightly@2026.12.22 from yt-dlp/yt-dlp)"
        );
        assert!(!up_to_date.updated && !up_to_date.failed);

        let updated = classify_update_output(
            true,
            Some(0),
            b"Current Build Hash: abc\nUpdating to stable@2026.12.30 ...\n\
              Updated yt-dlp to stable@2026.12.30\n",
            b"",
        );
        assert_eq!(updated.status, "updated to stable@2026.12.30");
        assert!(updated.updated && !updated.failed);

        // Exit 100 with a permission error names the read-only case.
        let perm = classify_update_output(
            false,
            Some(100),
            b"",
            b"ERROR: Insufficient permissions to write to /usr/local/bin/yt-dlp. Use --update-to ...\n",
        );
        assert!(perm.failed && !perm.updated);
        assert!(perm.status.contains("insufficient permissions"), "{perm:?}");

        let other_100 = classify_update_output(false, Some(100), b"", b"ERROR: network\n");
        assert_eq!(other_100.status, "yt-dlp update failed (exit code 100)");
        let other = classify_update_output(false, Some(2), b"", b"boom\n");
        assert_eq!(other.status, "yt-dlp update failed (exit code 2)");
    }

    #[test]
    fn extractor_failures_are_retried_but_unavailable_videos_are_not() {
        // A changed YouTube player/extractor: an update can fix it.
        assert!(extractor_failure(
            "ERROR: [youtube] dQw4w9WgXcQ: Signature solving failed: Some formats may be missing"
        ));
        assert!(extractor_failure(
            "ERROR: Unable to extract player response; please report this issue"
        ));
        assert!(extractor_failure(
            "ERROR: [youtube] dQw4w9WgXcQ: Unable to download API page: HTTP Error 403"
        ));
        // A missing/private/unsupported video: an update cannot fix it.
        assert!(!extractor_failure(
            "ERROR: [youtube] dQw4w9WgXcQ: Video unavailable"
        ));
        assert!(!extractor_failure(
            "ERROR: [youtube] dQw4w9WgXcQ: Private video. Sign in if you've been granted access"
        ));
        assert!(!extractor_failure(
            "ERROR: Unsupported URL: https://example.com/not-youtube"
        ));
        // A generic failure with no extractor signal is not retried.
        assert!(!extractor_failure(
            "ERROR: Unable to download webpage: timed out"
        ));
        assert!(!extractor_failure(""));
    }

    #[test]
    fn exit_codes_render_as_short_labels() {
        assert_eq!(exit_code_label(Some(7)), "exit code 7");
        assert_eq!(exit_code_label(None), "terminated by a signal");
    }

    #[tokio::test]
    async fn a_media_file_is_created_and_removed_on_drop() {
        let (media, _handle) = MediaFile::create("dQw4w9WgXcQ")
            .await
            .expect("temp media file should be created");
        let path = media.path().to_path_buf();
        assert!(path.exists());
        drop(media);
        assert!(!path.exists());
    }

    #[test]
    fn the_download_backstop_triggers_only_past_the_limit_and_never_at_zero() {
        let mib = 1024 * 1024;
        let limit = 2 * 1024 * mib;
        // Below, at, and one byte past the limit.
        assert!(!exceeds_download_limit(0, 1, limit));
        assert!(!exceeds_download_limit(limit, 0, limit));
        assert!(!exceeds_download_limit(limit - 1, 1, limit));
        assert!(exceeds_download_limit(limit, 1, limit));
        // A `0` limit disables the backstop entirely.
        assert!(!exceeds_download_limit(u64::MAX - 1, 10, 0));
        // A saturated add never wraps to a false negative.
        assert!(exceeds_download_limit(u64::MAX - 1, 10, limit));
        assert_eq!(limit_mib(limit), 2048);
        assert_eq!(limit_mib(1), 1);
        assert_eq!(limit_mib(1024 * 1024 + 1), 2);
    }

    #[test]
    fn a_too_large_download_is_a_track_level_failure() {
        let err = MediaError::DownloadTooLarge { mib: 2048 };
        assert_eq!(err.kind(), FailureKind::Track);
        assert_eq!(
            err.to_string(),
            "The media download exceeded the 2048 MiB download limit."
        );
    }

    #[test]
    fn a_cached_media_file_survives_drop_and_a_temp_file_does_not() {
        let dir = std::env::temp_dir().join(format!(
            "piebot-cached-media-test-{}-{}",
            std::process::id(),
            super::MEDIA_FILE_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("test dir");
        let cached_path = dir.join(format!(
            "dQw4w9WgXcQ{}",
            super::super::cache::MEDIA_CACHE_FILE_SUFFIX
        ));
        let temp_path = dir.join("temp.bin");
        std::fs::write(&cached_path, b"cached audio").expect("cached file");
        std::fs::write(&temp_path, b"temp audio").expect("temp file");

        // A cached handle leaves its file alone when dropped.
        drop(MediaFile::cached(cached_path.clone()));
        assert!(cached_path.exists(), "a cached file outlives the playback");
        // A temp handle (what `create` builds) removes its file.
        drop(MediaFile::for_test(temp_path.clone()));
        assert!(!temp_path.exists(), "a temp file is deleted on drop");
        // Disarming a temp handle (after its file moved into the cache) stops
        // the delete too.
        let disarmed = MediaFile::for_test(cached_path.clone());
        disarmed.disarm();
        drop(disarmed);
        assert!(cached_path.exists(), "an armed-off handle deletes nothing");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_timed_out_command_kills_its_whole_process_group() {
        use super::{RunError, run_bounded};
        let pid_file = std::env::temp_dir().join(format!(
            "piebot-pgid-test-{}-{}.pid",
            std::process::id(),
            super::TMP_DIR_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = std::fs::remove_file(&pid_file);
        // `sh` spawns a background `sleep` (which inherits the stdout pipe, so
        // `wait_with_output` blocks) and records its pid.
        let script = format!("sleep 30 & echo $! > '{}'; wait", pid_file.display());
        let args = vec!["-c".to_string(), script];
        let result = run_bounded(
            std::path::Path::new("sh"),
            &args,
            std::time::Duration::from_millis(500),
        )
        .await;
        assert!(matches!(result, Err(RunError::Timeout)));
        let pid: i32 = std::fs::read_to_string(&pid_file)
            .expect("the background process pid should be recorded")
            .trim()
            .parse()
            .expect("pid parses");
        let _ = std::fs::remove_file(&pid_file);
        let mut alive = true;
        for _ in 0..40 {
            // SAFETY: `kill(pid, 0)` only probes existence.
            let rc = unsafe { libc::kill(pid, 0) };
            if rc != 0 {
                alive = false;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(!alive, "the background sleep {pid} survived the group kill");
    }

    #[derive(Debug)]
    struct Cause;

    impl std::fmt::Display for Cause {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("IncompleteBody")
        }
    }

    impl std::error::Error for Cause {}

    #[derive(Debug)]
    struct Outer(Cause);

    impl std::fmt::Display for Outer {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("error decoding response body")
        }
    }

    impl std::error::Error for Outer {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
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
