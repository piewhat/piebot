//! yt-dlp-based media stream resolution.
//!
//! Lavalink (with `lavasrc`) resolves searches and playlists into YouTube
//! tracks, but the compressed media is resolved separately with the `yt-dlp`
//! binary. yt-dlp returns a direct `googlevideo.com` URL for an audio-only
//! format with a real `Content-Length` and byte-range support. Reqwest fetches
//! the whole track to a temporary file at once, and FFmpeg decodes that file.
//! This replaces the YouTube Source plugin's `/youtube/stream` proxy, which
//! could not serve SABR-only formats and cut long bodies short.
//!
//! The media GET always sends `Range: bytes=0-`: googlevideo throttles an
//! un-ranged request (`200`) to a flat trickle and resets it after a few
//! minutes, while the same URL with a range is served at full speed as `206`.
//! Fetching up front (rather than streaming the live response) also means the
//! body is never backpressured to realtime by the decoder.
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
    sync::atomic::{AtomicU64, Ordering},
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
            Self::YtdlpExit { .. } | Self::UrlInvalid { .. } | Self::ResolveFailed(_) => {
                FailureKind::Track
            }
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
/// The `Range` request header sent with the media GET. An un-ranged GET is
/// served by googlevideo as a flat ~32 KiB/s trickle that the edge resets
/// after a couple of minutes, while the same URL with `bytes=0-` is served the
/// full track at tens of MiB/s as `206 Partial Content`.
const RANGE_HEADER_VALUE: &str = "bytes=0-";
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
/// Total GET attempts for the resolved media URL. A freshly minted `n=`-signed
/// googlevideo URL is rejected by the edge with an empty `403` for a few
/// seconds; the same URL succeeds once it settles.
const STREAM_ATTEMPTS: u32 = 4;
/// Backoff before the first 403 retry; doubles per attempt (1.5s, 3s, 6s), so
/// the retry sleeps total 10.5s and stay inside the session layer's 20s
/// network timeout.
const STREAM_RETRY_BASE: Duration = Duration::from_millis(1500);
/// Dedicated directory under [`std::env::temp_dir`] for downloaded media, so
/// a startup sweep can tell stray media files apart from everything else.
const MEDIA_DIR_NAME: &str = "piebot-media";
/// Prefix and suffix of a downloaded media file name inside [`MEDIA_DIR_NAME`].
const MEDIA_FILE_PREFIX: &str = "piebot-media-";
const MEDIA_FILE_SUFFIX: &str = ".bin";
/// Media files older than this are swept at startup. A live download is
/// removed by its [`MediaFile`] when decoding ends, and one fetch is bounded
/// far below an hour (200 MiB cap, 30 s read timeout), so an hour-old file can
/// only be a leftover from a process that died without running its destructors
/// (SIGKILL, OOM).
const STALE_MEDIA_AGE: Duration = Duration::from_secs(60 * 60);
/// Parent directory for the per-invocation yt-dlp `TMPDIR`s.
const YTDLP_TMP_DIR_NAME: &str = "piebot-ytdlp";

/// Environment variable overriding the media cache directory. The cache is a
/// content cache keyed by YouTube video id: a finished download is moved here
/// and later prepares of the same track reuse it without running yt-dlp or
/// fetching the stream again (so replaying a saved playlist is free).
const MEDIA_CACHE_DIR_ENV: &str = "MEDIA_CACHE_DIR";
/// Default cache directory: a sibling of [`MEDIA_DIR_NAME`] in the temp
/// directory. Deliberately inside its own `piebot-cache` directory so
/// [`sweep_stale_media_files`] only ever touches `piebot-media-*` temp files.
const DEFAULT_MEDIA_CACHE_DIR_NAME: &str = "piebot-cache";
/// Environment variable capping the total size of cached media files.
const MEDIA_CACHE_MAX_BYTES_ENV: &str = "MEDIA_CACHE_MAX_BYTES";
/// Default cache size cap: 2 GiB. `0` disables the size-based eviction.
const DEFAULT_MEDIA_CACHE_MAX_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Environment variable setting how many days a cached track is kept.
const MEDIA_CACHE_MAX_AGE_DAYS_ENV: &str = "MEDIA_CACHE_MAX_AGE_DAYS";
/// Default cache age limit: 30 days. `0` disables the age-based eviction.
const DEFAULT_MEDIA_CACHE_MAX_AGE_DAYS: u64 = 30;
/// Suffix of a cached media file: `<cache_dir>/<video_id>.media`. The video
/// id is validated as `[A-Za-z0-9_-]{1,64}`, so the name is a safe file name
/// on every platform; there is no `.m4a` extension because FFmpeg probes the
/// container from the content itself.
const MEDIA_CACHE_FILE_SUFFIX: &str = ".media";
/// Suffix of a staging copy made inside the cache directory when a `rename`
/// out of the temp directory fails (a different filesystem: `EXDEV`). The
/// final `.media` name only ever appears via a same-directory `rename`, so an
/// existing `.media` file is always complete.
const MEDIA_CACHE_STAGING_SUFFIX: &str = ".part";
/// A cached file modified this recently is never evicted: a prepare may be
/// about to hand the file to FFmpeg (or the file was just inserted).
const MEDIA_CACHE_EVICTION_GRACE: Duration = Duration::from_secs(5 * 60);
/// A staging (`.part`) copy older than this is a leftover from a process that
/// died mid-copy and is swept by [`evict_cache_in`].
const STALE_CACHE_STAGING_AGE: Duration = STALE_MEDIA_AGE;

/// Configuration for the on-disk media cache (see [`MediaCache`]).
///
/// Read from the environment in [`MediaCache::from_env`], following the
/// `YTDLP_PATH` style: an unset, empty, or unparseable value falls back to
/// the default with a warning. The cache is keyed by YouTube video id, so the
/// stored `saved_playlist_tracks.identifier` is already the key and no
/// database change is needed.
#[derive(Debug, Clone)]
pub struct MediaCache {
    /// Directory holding `<video_id>.media` files.
    dir: PathBuf,
    /// Total size cap in bytes (`0` = no size-based eviction).
    max_bytes: u64,
    /// Age limit for cached files (`0` = no age-based eviction).
    max_age: Duration,
}

impl Default for MediaCache {
    /// The default cache configuration: `<temp_dir>/piebot-cache` with a
    /// [`DEFAULT_MEDIA_CACHE_MAX_BYTES`] cap and a
    /// [`DEFAULT_MEDIA_CACHE_MAX_AGE_DAYS`] age limit.
    fn default() -> Self {
        Self {
            dir: std::env::temp_dir().join(DEFAULT_MEDIA_CACHE_DIR_NAME),
            max_bytes: DEFAULT_MEDIA_CACHE_MAX_BYTES,
            max_age: Duration::from_secs(DEFAULT_MEDIA_CACHE_MAX_AGE_DAYS * 24 * 60 * 60),
        }
    }
}

impl MediaCache {
    /// Builds the cache configuration from the environment.
    #[must_use]
    pub fn from_env() -> Self {
        let dir = std::env::var(MEDIA_CACHE_DIR_ENV)
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join(DEFAULT_MEDIA_CACHE_DIR_NAME));
        let max_bytes = env_u64(MEDIA_CACHE_MAX_BYTES_ENV).unwrap_or(DEFAULT_MEDIA_CACHE_MAX_BYTES);
        let max_age_days =
            env_u64(MEDIA_CACHE_MAX_AGE_DAYS_ENV).unwrap_or(DEFAULT_MEDIA_CACHE_MAX_AGE_DAYS);
        Self {
            dir,
            max_bytes,
            max_age: Duration::from_secs(max_age_days.saturating_mul(24 * 60 * 60)),
        }
    }

    /// The cache path for a video id, or `None` when the id is not a valid
    /// YouTube video id (it could not have been fetched either).
    fn path_for(&self, video_id: &str) -> Option<PathBuf> {
        is_valid_video_id(video_id).then(|| {
            self.dir
                .join(format!("{video_id}{MEDIA_CACHE_FILE_SUFFIX}"))
        })
    }

    /// Looks up a complete cached file for `video_id`. A hit also refreshes
    /// the file's mtime so eviction's least-recently-used ordering reflects
    /// the last play. Missing, empty, or non-file entries are misses.
    fn probe(&self, video_id: &str) -> Option<PathBuf> {
        let path = self.path_for(video_id)?;
        let metadata = std::fs::metadata(&path).ok()?;
        if !metadata.is_file() || metadata.len() == 0 {
            return None;
        }
        // Best effort: opening read-write and setting the mtime to now works
        // for the file's owner (we created it).
        if let Ok(file) = std::fs::OpenOptions::new().write(true).open(&path) {
            let _ = file.set_modified(SystemTime::now());
        }
        Some(path)
    }

    /// Inserts a finished download at `dest` from the temp file `temp`.
    ///
    /// The common case is a `rename` (same filesystem, atomic, and the final
    /// name never exists half-written). When `temp` and the cache are on
    /// different filesystems (`EXDEV`) the file is copied to a staging name
    /// inside the cache directory and `rename`d into place, so a `.media`
    /// file still only ever appears complete. An existing non-empty `dest` is
    /// left alone (another download won the race). Returns whether `dest`
    /// holds a valid cached file afterwards.
    fn insert(&self, temp: &Path, dest: &Path) -> bool {
        if self.probe_path_is_complete(dest) {
            // Another download already cached this track; the caller's temp
            // file stays a temp file and is removed when its handle drops.
            return false;
        }
        if std::fs::create_dir_all(&self.dir).is_err() {
            warn!(dir = %self.dir.display(), "Failed to create the media cache directory");
            return false;
        }
        if std::fs::rename(temp, dest).is_err() {
            // Most likely `EXDEV` (the temp dir and the cache dir are on
            // different filesystems): copy to a staging name inside the
            // cache dir, then `rename` into place, so the `.media` name only
            // ever appears complete.
            let staging = dest.with_file_name(format!(
                "{}.{}{}",
                dest.file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or("staging"),
                std::process::id(),
                MEDIA_CACHE_STAGING_SUFFIX
            ));
            let moved =
                std::fs::copy(temp, &staging).is_ok() && std::fs::rename(&staging, dest).is_ok();
            if !moved {
                let _ = std::fs::remove_file(&staging);
                warn!(
                    path = %dest.display(),
                    "Failed to move the downloaded media into the cache; keeping the temp file"
                );
                return false;
            }
            // The copy left the temp file behind; remove it now that the
            // cache holds a complete copy.
            let _ = std::fs::remove_file(temp);
        }
        true
    }

    /// Whether `path` already holds a complete cached file.
    fn probe_path_is_complete(&self, path: &Path) -> bool {
        std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file() && metadata.len() > 0)
    }

    /// Runs eviction against the wall clock. Returns the number of files
    /// removed.
    pub fn evict(&self) -> usize {
        evict_cache_in(&self.dir, self.max_bytes, self.max_age, SystemTime::now())
    }
}

/// Parses a non-negative integer environment variable, warning on a value
/// that does not parse and returning `None` (the caller uses its default).
fn env_u64(name: &str) -> Option<u64> {
    let raw = std::env::var(name).ok()?;
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    match raw.parse::<u64>() {
        Ok(value) => Some(value),
        Err(_) => {
            warn!(
                var = name,
                value = raw,
                "Ignoring an invalid media cache setting; using the default"
            );
            None
        }
    }
}

/// Evicts cached media from `dir` at time `now`: files older than `max_age`
/// are removed, then while the total size exceeds `max_bytes` the
/// oldest-by-mtime files are removed (an LRU-ish order, kept current because
/// a cache hit refreshes the mtime). Files modified within
/// [`MEDIA_CACHE_EVICTION_GRACE`] are never evicted (a live prepare may be
/// about to open one, or it was just inserted). Stale `.part` staging copies
/// older than [`STALE_CACHE_STAGING_AGE`] are cleaned up too but do not count
/// toward the size total. A `max_age` of zero, a `max_bytes` of zero, or a
/// missing directory makes the corresponding pass a no-op; unreadable entries
/// are skipped. Returns the number of files removed.
fn evict_cache_in(dir: &Path, max_bytes: u64, max_age: Duration, now: SystemTime) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    struct Entry {
        path: PathBuf,
        len: u64,
        modified: SystemTime,
    }
    let mut files: Vec<Entry> = Vec::new();
    let mut removed = 0;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        let Ok(modified) = metadata.modified() else {
            continue;
        };
        let age = now.duration_since(modified).unwrap_or(Duration::ZERO);
        if name.ends_with(MEDIA_CACHE_STAGING_SUFFIX) {
            if age > STALE_CACHE_STAGING_AGE && std::fs::remove_file(entry.path()).is_ok() {
                removed += 1;
            }
            continue;
        }
        if !name.ends_with(MEDIA_CACHE_FILE_SUFFIX) {
            continue;
        }
        if max_age > Duration::ZERO
            && age > max_age
            && age > MEDIA_CACHE_EVICTION_GRACE
            && std::fs::remove_file(entry.path()).is_ok()
        {
            removed += 1;
            continue;
        }
        files.push(Entry {
            path: entry.path(),
            len: metadata.len(),
            modified,
        });
    }
    // Size pass: oldest first, skipping files still inside the grace window.
    let mut total: u64 = files.iter().map(|entry| entry.len).sum();
    if max_bytes > 0 && total > max_bytes {
        files.sort_by_key(|entry| entry.modified);
        for entry in &files {
            if total <= max_bytes {
                break;
            }
            let age = now.duration_since(entry.modified).unwrap_or(Duration::ZERO);
            if age < MEDIA_CACHE_EVICTION_GRACE {
                continue;
            }
            if std::fs::remove_file(&entry.path).is_ok() {
                total = total.saturating_sub(entry.len);
                removed += 1;
            }
        }
    }
    removed
}

/// Evicts the media cache configured by the environment (startup eviction
/// from `main`). Returns the number of files removed.
pub fn evict_media_cache() -> usize {
    MediaCache::from_env().evict()
}

/// Literal yt-dlp arguments used for every resolution. `--ignore-config`
/// stops a user/global yt-dlp config from changing behaviour; `--js-runtimes
/// deno` names the JS runtime yt-dlp needs to solve YouTube's player
/// challenges (deno is the default-enabled runtime, but naming it keeps the
/// requirement explicit). The watch URL is appended as the final argument.
const YTDLP_BASE_ARGS: [&str; 9] = [
    "--ignore-config",
    "-q",
    "--no-warnings",
    "--no-playlist",
    "--js-runtimes",
    "deno",
    "-f",
    "bestaudio[ext=m4a]/bestaudio",
    "-g",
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
}

impl YtdlpResolver {
    /// Builds a resolver from the environment: `YTDLP_PATH` when set and
    /// non-empty, otherwise `yt-dlp` from `PATH`. The media cache is
    /// configured from `MEDIA_CACHE_DIR`, `MEDIA_CACHE_MAX_BYTES`, and
    /// `MEDIA_CACHE_MAX_AGE_DAYS` (see [`MediaCache::from_env`]).
    pub fn from_env() -> Result<Self> {
        let path = std::env::var(YTDLP_PATH_ENV)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_YTDLP_PATH.to_string());
        Ok(Self::new(path)?.with_cache(MediaCache::from_env()))
    }

    /// Replaces the cache configuration (used by [`Self::from_env`] and by
    /// tests that need an isolated cache directory).
    #[must_use]
    pub fn with_cache(mut self, cache: MediaCache) -> Self {
        self.cache = cache;
        self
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
        })
    }

    /// The yt-dlp binary this resolver runs.
    #[must_use]
    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// Resolves the direct audio-only stream URL for a YouTube video id.
    pub async fn resolve_audio_url(&self, video_id: &str) -> Result<Url> {
        let stdout = self.run(video_id).await?;
        parse_stream_url(&stdout)
            .map_err(|err| exn::Exn::new(AppError::Media(MediaError::ResolveFailed(err))))
    }

    /// Resolves the stream URL for `video_id` and fetches the whole compressed
    /// track to a temporary file, returning it for FFmpeg to decode.
    ///
    /// The GET always carries `Range: bytes=0-` so googlevideo serves the body
    /// at full speed instead of throttling an un-ranged `200` to a trickle.
    /// Both `206 Partial Content` and `200 OK` are accepted as success. A body
    /// that ends early (fewer bytes than the announced length, a read error
    /// partway through, or a write error) is a fetch failure, not a track: the
    /// partial temp file is deleted and an error is returned so the caller
    /// re-resolves and re-fetches instead of playing a truncated file.
    /// The media cache is checked first: a complete cached file for the video
    /// id is returned as a non-deleting [`MediaFile`] without running yt-dlp
    /// or fetching anything. Every successful fetch is moved into the cache,
    /// so a second play of the same track is free.
    ///
    /// The returned [`MediaFile`] deletes its temporary file when dropped
    /// unless it is a cached file (which outlives the playback).
    pub async fn open_audio_stream(&self, video_id: &str) -> Result<MediaFile> {
        if let Some(media) = self.cached_media(video_id) {
            info!(
                video_id = %video_id,
                "Reusing the cached media file; skipping yt-dlp and the download"
            );
            return Ok(media);
        }
        let url = self.resolve_audio_url(video_id).await?;
        info!(
            video_id = %video_id,
            host = url.host_str().unwrap_or("<missing>"),
            "Resolved the media stream URL with yt-dlp"
        );
        let mut attempt: u32 = 1;
        let response = loop {
            let response = self
                .client
                .get(url.clone())
                .header(header::RANGE, RANGE_HEADER_VALUE)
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
            break response;
        };
        let status = response.status();
        if !is_success_status(status) {
            let body = response.text().await.unwrap_or_default();
            warn!(
                video_id = %video_id,
                status = status.as_u16(),
                attempt,
                has_n_param = has_n_param(&url),
                body_tail = %tail(&body, BODY_TAIL_CHARS),
                "The resolved media stream returned an error status"
            );
            return Err(exn::Exn::new(AppError::Media(MediaError::HttpStatus {
                status: status.as_u16(),
                attempts: attempt,
            })));
        }

        let expected_len = expected_body_len(status, response.headers(), response.content_length());

        let (media, mut handle) = MediaFile::create(video_id).await?;
        let mut body = response;
        let mut written: u64 = 0;
        loop {
            let chunk = match body.chunk().await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => break,
                Err(err) => {
                    // Dropping `media` below deletes the partial temp file.
                    let err = err.without_url();
                    warn!(
                        video_id = %video_id,
                        written,
                        error = %describe_error(&err),
                        "The media download failed partway through; discarding the partial file"
                    );
                    return Err(exn::Exn::new(AppError::Media(MediaError::DownloadFailed)));
                }
            };
            written += chunk.len() as u64;
            handle.write_all(&chunk).await.map_err(|err| {
                warn!(video_id = %video_id, written, error = %err, "Failed to write the media temp file");
                exn::Exn::new(AppError::Media(MediaError::TempFile(TempFileError::Write)))
            })?;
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
        if is_truncated_download(expected_len, written) {
            warn!(
                video_id = %video_id,
                written,
                expected = ?expected_len,
                "The media download ended early; discarding the truncated file"
            );
            return Err(exn::Exn::new(AppError::Media(
                MediaError::DownloadTruncated,
            )));
        }
        info!(
            video_id = %video_id,
            bytes = written,
            expected_len,
            "Fetched the media stream to a temp file"
        );
        Ok(self.cache_or_temp(media, video_id))
    }

    /// A non-deleting [`MediaFile`] for a complete cached file of `video_id`,
    /// or `None` when the cache has nothing usable (a miss, an empty file, or
    /// a read error). A hit refreshes the file's mtime so eviction keeps the
    /// most recently played tracks.
    fn cached_media(&self, video_id: &str) -> Option<MediaFile> {
        let path = self.cache.probe(video_id)?;
        Some(MediaFile::cached(path))
    }

    /// Moves a finished download into the cache, returning a non-deleting
    /// [`MediaFile`] for the cached copy. On any cache write failure the
    /// original temp file is returned unchanged (it still plays, and is
    /// deleted when dropped).
    fn cache_or_temp(&self, mut media: MediaFile, video_id: &str) -> MediaFile {
        // The cache path is only built for a valid video id, which a download
        // that reached this point already had.
        let Some(dest) = self.cache.path_for(video_id) else {
            return media;
        };
        if !self.cache.insert(media.path(), &dest) {
            return media;
        }
        // The temp file was renamed (or copied) into the cache: disarm its
        // drop guard so dropping the returned handle never removes a file in
        // the cache. `probe` refreshes the mtime (a fresh insert is already
        // inside the eviction grace window).
        media.disarm();
        let cached = self.cache.probe(video_id).unwrap_or(dest);
        let evicted = self.cache.evict();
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
    /// download, `false` for a file in the media cache.
    delete_on_drop: bool,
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
            delete_on_drop: false,
        }
    }

    /// Stops this handle from deleting its file on drop. Called after the
    /// temp file has been moved into the cache: the path no longer names a
    /// temp file, and the cache owns it.
    fn disarm(&mut self) {
        self.delete_on_drop = false;
    }

    /// Builds a `MediaFile` around an existing path, for unit tests that need
    /// a file owned by the playback state without a network fetch.
    #[cfg(test)]
    pub(crate) fn for_test(path: PathBuf) -> Self {
        Self {
            path,
            delete_on_drop: true,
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
                delete_on_drop: true,
            },
            handle,
        ))
    }
}

impl Drop for MediaFile {
    fn drop(&mut self) {
        if self.delete_on_drop {
            let _ = std::fs::remove_file(&self.path);
        }
    }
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

/// The full body size announced by a successful media response.
///
/// With `Range: bytes=0-` googlevideo answers `206` with `Content-Range:
/// bytes 0-<last>/<total>`. reqwest's `content_length()` (hyper's body size
/// hint) is the length of the body actually delivered, which for a `206` is
/// only the requested slice — so the `Content-Range` total is preferred
/// there, and a short slice is still detected as a truncation. A `200` has no
/// `Content-Range` and uses `content_length()`. Sentinel/absurd sizes are
/// filtered out with [`known_length`].
fn expected_body_len(
    status: StatusCode,
    headers: &HeaderMap,
    content_length: Option<u64>,
) -> Option<u64> {
    let range_total = headers
        .get(header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok().and_then(content_range_total));
    let announced = match status {
        StatusCode::PARTIAL_CONTENT => range_total.or(content_length),
        _ => content_length,
    };
    known_length(announced)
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

/// Backoff before retry number `attempt` (1-based): `STREAM_RETRY_BASE`
/// doubled `attempt - 1` times.
fn retry_delay(attempt: u32) -> Duration {
    STREAM_RETRY_BASE.saturating_mul(1u32 << attempt.saturating_sub(1).min(16))
}

/// Whether the stream URL carries an `n=` signature parameter (diagnostic).
fn has_n_param(url: &Url) -> bool {
    url.query_pairs().any(|(key, _)| key == "n")
}

/// Whether `video_id` is a plausible YouTube video id. YouTube ids are 11
/// base64url characters; the check is slightly permissive (up to 64 chars)
/// but rejects whitespace, `&`, `?`, `/`, and anything else that would let a
/// value change the meaning of the watch URL it is placed into.
fn is_valid_video_id(video_id: &str) -> bool {
    !video_id.is_empty()
        && video_id.len() <= 64
        && video_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// The full yt-dlp argument list for one video.
fn resolve_args(video_id: &str) -> Vec<String> {
    let mut args: Vec<String> = YTDLP_BASE_ARGS
        .iter()
        .map(|arg| (*arg).to_string())
        .collect();
    args.push(format!("https://www.youtube.com/watch?v={video_id}"));
    args
}

/// Extracts and validates the stream URL from yt-dlp's `-g` stdout. The
/// first non-empty line is used; some yt-dlp versions print more than one
/// URL when the selected format is split, and the audio URL comes first.
fn parse_stream_url(stdout: &str) -> std::result::Result<Url, ResolveFailure> {
    let line = stdout
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .ok_or(ResolveFailure::Empty)?;
    validate_stream_url(line)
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
        MEDIA_CACHE_FILE_SUFFIX, MEDIA_CACHE_STAGING_SUFFIX, MEDIA_FILE_PREFIX, MEDIA_FILE_SUFFIX,
        MediaCache, MediaFile, RedirectDecision, STREAM_ATTEMPTS, STREAM_RETRY_BASE,
        YTDLP_BASE_ARGS, YTDLP_UPDATE_ARGS, classify_update_output, content_range_total,
        describe_error, evict_cache_in, exit_code_label, expected_body_len, extractor_failure,
        has_n_param, is_retryable_status, is_success_status, is_truncated_download,
        is_valid_video_id, known_length, parse_stream_url, redirect_decision, resolve_args,
        retry_delay, sweep_stale_media_files_in, tail, unique_media_path, validate_stream_url,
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
                "-g",
            ]
        );
        let args = resolve_args("dQw4w9WgXcQ");
        assert_eq!(
            args.last().map(String::as_str),
            Some("https://www.youtube.com/watch?v=dQw4w9WgXcQ")
        );
        assert_eq!(args.len(), YTDLP_BASE_ARGS.len() + 1);
        assert_eq!(&args[..YTDLP_BASE_ARGS.len()], YTDLP_BASE_ARGS);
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
        let stdout = format!("\n  {SAMPLE_URL}  \nhttps://second.example/x\n");
        let url = parse_stream_url(&stdout).expect("first line should be used");
        assert_eq!(url.as_str(), SAMPLE_URL);
    }

    #[test]
    fn empty_output_and_bad_first_line_fail_clearly() {
        assert_eq!(
            parse_stream_url("").unwrap_err(),
            super::ResolveFailure::Empty
        );
        assert_eq!(
            parse_stream_url("   \n\n").unwrap_err(),
            super::ResolveFailure::Empty
        );
        assert_eq!(
            parse_stream_url("https://example.com/x").unwrap_err(),
            super::ResolveFailure::Rejected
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
    fn retry_delays_double_and_fit_the_network_timeout() {
        assert_eq!(retry_delay(1), STREAM_RETRY_BASE);
        assert_eq!(retry_delay(2), STREAM_RETRY_BASE * 2);
        assert_eq!(retry_delay(3), STREAM_RETRY_BASE * 4);
        let total: std::time::Duration = (1..STREAM_ATTEMPTS).map(retry_delay).sum();
        assert_eq!(total, std::time::Duration::from_millis(10_500));
        // The session layer bounds the whole call with a 20s network timeout.
        assert!(total < std::time::Duration::from_secs(20));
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
    fn expected_length_prefers_content_range_for_a_206() {
        let mut headers = HeaderMap::new();
        headers.insert(
            reqwest::header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 0-3860218/3860219"),
        );
        // 206: the Content-Range total wins over the body size hint (which is
        // only the slice length).
        assert_eq!(
            expected_body_len(StatusCode::PARTIAL_CONTENT, &headers, Some(3_860_219)),
            Some(3_860_219)
        );
        assert_eq!(
            expected_body_len(StatusCode::PARTIAL_CONTENT, &headers, Some(1_000)),
            Some(3_860_219)
        );
        // 206 with a partial slice but a full-size Content-Range: the total is
        // still what the download must reach.
        headers.insert(
            reqwest::header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 0-999/3860219"),
        );
        assert_eq!(
            expected_body_len(StatusCode::PARTIAL_CONTENT, &headers, Some(1_000)),
            Some(3_860_219)
        );
        // 206 with a Content-Range that carries no total: fall back to the hint.
        headers.insert(
            reqwest::header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 0-999/*"),
        );
        assert_eq!(
            expected_body_len(StatusCode::PARTIAL_CONTENT, &headers, Some(1_000)),
            Some(1_000)
        );
        // A malformed Content-Range no longer yields a bogus total.
        headers.insert(
            reqwest::header::CONTENT_RANGE,
            HeaderValue::from_static("5/5"),
        );
        assert_eq!(
            expected_body_len(StatusCode::PARTIAL_CONTENT, &headers, Some(1_000)),
            Some(1_000)
        );
        // 200 ignores Content-Range and uses the body hint.
        assert_eq!(expected_body_len(StatusCode::OK, &headers, None), None);
        assert_eq!(
            expected_body_len(StatusCode::OK, &HeaderMap::new(), Some(1_234)),
            Some(1_234)
        );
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
    fn a_cached_media_file_survives_drop_and_a_temp_file_does_not() {
        let dir = std::env::temp_dir().join(format!(
            "piebot-cached-media-test-{}-{}",
            std::process::id(),
            super::MEDIA_FILE_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("test dir");
        let cached_path = dir.join(format!("dQw4w9WgXcQ{MEDIA_CACHE_FILE_SUFFIX}"));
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
        let mut disarmed = MediaFile::for_test(cached_path.clone());
        disarmed.disarm();
        drop(disarmed);
        assert!(cached_path.exists(), "an armed-off handle deletes nothing");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cache_paths_are_validated_and_use_a_safe_name() {
        let cache = MediaCache {
            dir: std::env::temp_dir().join("piebot-cache-path-test"),
            ..MediaCache::default()
        };
        let path = cache.path_for("dQw4w9WgXcQ").expect("a valid id");
        assert_eq!(
            path.file_name().and_then(|n| n.to_str()),
            Some("dQw4w9WgXcQ.media")
        );
        assert_eq!(path.parent(), Some(cache.dir.as_path()));
        // Only a valid YouTube video id maps to a cache path: an invalid id
        // is never used as a file name (it could not have been downloaded
        // either).
        assert!(cache.path_for("").is_none());
        assert!(cache.path_for("../../evil").is_none());
        assert!(cache.path_for("a/b").is_none());
        assert!(cache.path_for(&"x".repeat(65)).is_none());
        // The cache lives in its own directory, never `piebot-media`, so the
        // temp-file sweep cannot touch it.
        assert_ne!(
            cache.dir.file_name().and_then(|n| n.to_str()),
            Some(super::MEDIA_DIR_NAME)
        );
    }

    #[test]
    fn a_cache_hit_requires_a_non_empty_file() {
        let dir = std::env::temp_dir().join(format!(
            "piebot-cache-hit-test-{}-{}",
            std::process::id(),
            super::MEDIA_FILE_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("test dir");
        let cache = MediaCache {
            dir: dir.clone(),
            ..MediaCache::default()
        };
        // No file yet: a miss, and `probe` does not create anything.
        assert!(cache.probe("dQw4w9WgXcQ").is_none());
        // An empty file is not a usable track: a miss.
        let path = cache.path_for("dQw4w9WgXcQ").expect("valid id");
        std::fs::write(&path, b"").expect("empty file");
        assert!(cache.probe("dQw4w9WgXcQ").is_none());
        // A non-empty file is a hit, and probing refreshes its mtime.
        std::fs::write(&path, b"audio").expect("cached file");
        assert_eq!(cache.probe("dQw4w9WgXcQ"), Some(path.clone()));
        assert!(path.exists(), "probing never removes the cached file");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cache_insert_moves_a_temp_file_into_place() {
        let dir = std::env::temp_dir().join(format!(
            "piebot-cache-insert-test-{}-{}",
            std::process::id(),
            super::MEDIA_FILE_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let cache = MediaCache {
            dir: dir.join("cache"),
            ..MediaCache::default()
        };
        std::fs::create_dir_all(&cache.dir).expect("cache dir");
        let temp = dir.join("temp.bin");
        std::fs::write(&temp, b"downloaded audio").expect("temp file");
        let dest = cache.path_for("dQw4w9WgXcQ").expect("valid id");

        assert!(cache.insert(&temp, &dest));
        assert!(dest.exists(), "the file is now in the cache");
        assert!(!temp.exists(), "the temp file moved away");
        assert_eq!(
            std::fs::read(&dest).expect("cached content"),
            b"downloaded audio"
        );
        assert_eq!(cache.probe("dQw4w9WgXcQ"), Some(dest.clone()));

        // A second insert for the same id keeps the existing cached file and
        // reports `false`, so the caller keeps its temp handle.
        let temp2 = dir.join("temp2.bin");
        std::fs::write(&temp2, b"different bytes").expect("second temp file");
        assert!(!cache.insert(&temp2, &dest));
        assert!(
            temp2.exists(),
            "the losing temp file is left for its handle"
        );
        assert_eq!(
            std::fs::read(&dest).expect("cached content"),
            b"downloaded audio"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn eviction_removes_old_files_then_oldest_over_the_size_cap() {
        let dir = std::env::temp_dir().join(format!(
            "piebot-cache-evict-test-{}-{}",
            std::process::id(),
            super::MEDIA_FILE_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("test dir");
        let now = std::time::SystemTime::now();
        let ages = [
            ("oldest", std::time::Duration::from_secs(20 * 24 * 60 * 60)),
            ("older", std::time::Duration::from_secs(10 * 24 * 60 * 60)),
            ("newer", std::time::Duration::from_secs(2 * 24 * 60 * 60)),
        ];
        let mut paths = Vec::new();
        for (name, age) in ages {
            let path = dir.join(format!("{name}{MEDIA_CACHE_FILE_SUFFIX}"));
            std::fs::write(&path, vec![0u8; 100]).expect("cache file");
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .expect("open cache file");
            file.set_modified(now - age).expect("set mtime");
            paths.push(path);
        }
        // A file modified 1 second ago must never be evicted by the grace
        // window, and an unrelated file is never touched.
        let fresh = dir.join(format!("fresh{MEDIA_CACHE_FILE_SUFFIX}"));
        std::fs::write(&fresh, vec![0u8; 100]).expect("fresh file");
        let unrelated = dir.join("notes.txt");
        std::fs::write(&unrelated, b"keep me").expect("unrelated file");
        let stale_part = dir.join(format!("x{MEDIA_CACHE_STAGING_SUFFIX}"));
        std::fs::write(&stale_part, b"partial").expect("staging file");
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&stale_part)
            .expect("open staging file");
        file.set_modified(now - std::time::Duration::from_secs(2 * 60 * 60))
            .expect("set mtime");

        // Age pass: only the 20-day file is older than a 15-day limit.
        let removed = evict_cache_in(
            &dir,
            0,
            std::time::Duration::from_secs(15 * 24 * 60 * 60),
            now,
        );
        assert_eq!(removed, 2, "the old .media file and the stale .part file");
        assert!(!paths[0].exists());
        assert!(paths[1].exists() && paths[2].exists() && fresh.exists());
        assert!(unrelated.exists(), "unrelated files are never touched");

        // Size pass: 300 bytes of .media files remain (older, newer, fresh)
        // against a 150-byte cap, oldest first; the fresh file is skipped by
        // the grace window so only the other two go.
        let removed = evict_cache_in(&dir, 150, std::time::Duration::ZERO, now);
        assert_eq!(removed, 2);
        assert!(!paths[1].exists(), "the older file is evicted");
        assert!(!paths[2].exists(), "the newer file is evicted next");
        assert!(fresh.exists(), "a file inside the grace window stays");
        assert!(unrelated.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn eviction_on_a_missing_directory_is_a_no_op() {
        let dir = std::env::temp_dir().join("piebot-cache-does-not-exist-test");
        assert_eq!(
            evict_cache_in(
                &dir,
                super::DEFAULT_MEDIA_CACHE_MAX_BYTES,
                MediaCache::default().max_age,
                std::time::SystemTime::now()
            ),
            0
        );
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
