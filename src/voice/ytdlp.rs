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
//! bounded by [`RESOLVE_TIMEOUT`], and killed if the task is dropped.

use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use reqwest::{
    Client, StatusCode, Url,
    header::{self, HeaderMap},
};
use tokio::{
    fs::{File, OpenOptions},
    io::AsyncWriteExt,
    process::Command,
};
use tracing::info;

use crate::error::{AppError, Result};

/// Maximum time one yt-dlp invocation may take before it is killed.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(20);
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
/// Maximum size one fetched track may have. Audio-only itag 140 is roughly
/// 1 MB per minute, so 200 MB covers many hours; anything larger is rejected
/// before it can fill the disk.
const MEDIA_SIZE_CAP: u64 = 200 * 1024 * 1024;
/// Environment variable overriding the yt-dlp binary location.
const YTDLP_PATH_ENV: &str = "YTDLP_PATH";
/// Default binary name, resolved through `PATH`.
const DEFAULT_YTDLP_PATH: &str = "yt-dlp";
/// Host that served googlevideo media URLs are allowed to use, plus the
/// suffix covering its numbered/CDN subdomains (`rr3---sn-....googlevideo.com`).
const STREAM_HOST: &str = "googlevideo.com";
const STREAM_HOST_SUFFIX: &str = ".googlevideo.com";
/// How much yt-dlp stderr to include in an error message.
const STDERR_TAIL_CHARS: usize = 400;
/// How much of a non-success response body to include in an error message.
const BODY_TAIL_CHARS: usize = 240;
/// Total GET attempts for the resolved media URL. A freshly minted `n=`-signed
/// googlevideo URL is rejected by the edge with an empty `403` for a few
/// seconds; the same URL succeeds once it settles.
const STREAM_ATTEMPTS: u32 = 4;
/// Backoff before the first 403 retry; doubles per attempt (1.5s, 3s, 6s), so
/// the retry sleeps total 10.5s and stay inside the session layer's 20s
/// network timeout.
const STREAM_RETRY_BASE: Duration = Duration::from_millis(1500);

/// Literal yt-dlp arguments used for every resolution. `--js-runtimes deno`
/// names the JS runtime yt-dlp needs to solve YouTube's player challenges;
/// deno is the default-enabled runtime but naming it keeps the requirement
/// explicit. The watch URL is appended as the final argument.
const YTDLP_BASE_ARGS: [&str; 8] = [
    "-q",
    "--no-warnings",
    "--no-playlist",
    "--js-runtimes",
    "deno",
    "-f",
    "bestaudio[ext=m4a]/bestaudio",
    "-g",
];

/// Resolves audio stream URLs through yt-dlp and opens them with Reqwest.
#[derive(Clone)]
pub struct YtdlpResolver {
    /// The yt-dlp binary (name on `PATH` or an explicit path).
    path: PathBuf,
    /// Streaming HTTP client for the googlevideo URL.
    client: Client,
}

impl YtdlpResolver {
    /// Builds a resolver from the environment: `YTDLP_PATH` when set and
    /// non-empty, otherwise `yt-dlp` from `PATH`.
    pub fn from_env() -> Result<Self> {
        let path = std::env::var(YTDLP_PATH_ENV)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_YTDLP_PATH.to_string());
        Self::new(path)
    }

    /// Builds a resolver for a specific yt-dlp binary.
    pub fn new(path: impl Into<PathBuf>) -> Result<Self> {
        let client = Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(READ_TIMEOUT)
            // Deliberately no total timeout: a media response lives for the
            // duration of the track.
            .build()
            .map_err(|err| exn::Exn::new(AppError::Http(err)))?;
        Ok(Self {
            path: path.into(),
            client,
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
        parse_stream_url(&stdout).map_err(|msg| exn::Exn::new(AppError::internal(msg)))
    }

    /// Resolves the stream URL for `video_id` and fetches the whole compressed
    /// track to a temporary file, returning it for FFmpeg to decode.
    ///
    /// The GET always carries `Range: bytes=0-` so googlevideo serves the body
    /// at full speed instead of throttling an un-ranged `200` to a trickle.
    /// Both `206 Partial Content` and `200 OK` are accepted as success. A body
    /// that ends early (fewer bytes than the announced length, or a read error
    /// partway through) is still handed to the decoder with the announced
    /// length recorded on the [`MediaFile`], whose feeder then reports the
    /// stream as interrupted so the caller can retry the track once.
    /// The returned [`MediaFile`] deletes its temporary file when dropped.
    pub async fn open_audio_stream(&self, video_id: &str) -> Result<MediaFile> {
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
                .map_err(|err| exn::Exn::new(AppError::Http(err)))?;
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
            return Err(exn::Exn::new(AppError::internal(format!(
                "The resolved media stream returned {status} after {attempt} attempt(s) (n-signed URL: {}): {}",
                has_n_param(&url),
                tail(&body, BODY_TAIL_CHARS)
            ))));
        }

        let expected_len = expected_body_len(status, response.headers(), response.content_length());
        if let Some(expected) = expected_len
            && let Some(reason) = size_cap_reason(expected)
        {
            return Err(exn::Exn::new(AppError::internal(reason)));
        }

        let (mut media, mut handle) = MediaFile::create(video_id).await?;
        let mut body = response;
        let mut written: u64 = 0;
        let mut interrupted: Option<String> = None;
        loop {
            let chunk = match body.chunk().await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => break,
                Err(err) => {
                    interrupted = Some(format!(
                        "The media download for `{video_id}` failed after {written} bytes: {}",
                        describe_error(&err)
                    ));
                    break;
                }
            };
            written += chunk.len() as u64;
            if let Some(reason) = size_cap_reason(written) {
                return Err(exn::Exn::new(AppError::internal(reason)));
            }
            handle.write_all(&chunk).await.map_err(|err| {
                exn::Exn::new(AppError::internal(format!(
                    "Failed to write the media temp file: {err}"
                )))
            })?;
        }
        handle.flush().await.map_err(|err| {
            exn::Exn::new(AppError::internal(format!(
                "Failed to flush the media temp file: {err}"
            )))
        })?;
        // A body that ended before the announced length is a short read, not a
        // finished track. Hand the file to the decoder with the announced
        // length so its feeder reports an interruption the caller can retry.
        media.expected_len = expected_len;
        media.interrupted = interrupted;
        info!(
            video_id = %video_id,
            bytes = written,
            "Fetched the media stream to a temp file"
        );
        Ok(media)
    }

    /// Runs yt-dlp for `video_id` and returns its stdout.
    async fn run(&self, video_id: &str) -> Result<String> {
        if !is_valid_video_id(video_id) {
            return Err(exn::Exn::new(AppError::internal(format!(
                "The YouTube track has an invalid video identifier `{}`.",
                tail(video_id, 64)
            ))));
        }

        let args = resolve_args(video_id);
        let command = Command::new(&self.path)
            .args(&args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .output();
        let output = tokio::time::timeout(RESOLVE_TIMEOUT, command)
            .await
            .map_err(|_| {
                exn::Exn::new(AppError::internal(format!(
                    "yt-dlp timed out after {} seconds resolving video `{video_id}`",
                    RESOLVE_TIMEOUT.as_secs()
                )))
            })?
            .map_err(|err| {
                let hint = if err.kind() == std::io::ErrorKind::NotFound {
                    "is it installed and on PATH, or is YTDLP_PATH set?"
                } else {
                    "check that the binary is executable"
                };
                exn::Exn::new(AppError::internal(format!(
                    "Failed to run yt-dlp (`{}`): {err} ({hint})",
                    self.path.display()
                )))
            })?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(exn::Exn::new(AppError::internal(format!(
                "yt-dlp exited with {} resolving video `{video_id}`: {}",
                output.status,
                tail(stderr.trim(), STDERR_TAIL_CHARS)
            ))));
        }

        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }
}

/// A downloaded media track on disk, decoded by FFmpeg and removed when
/// dropped. The file is written in [`std::env::temp_dir`] under a unique name.
pub struct MediaFile {
    path: PathBuf,
    /// Declared body size from the response (`Content-Length`, or the total
    /// from a `206` `Content-Range`), when plausible. `None` when unknown.
    expected_len: Option<u64>,
    /// Set when reading the body failed partway through, so the decoder's
    /// feeder reports the same interruption the live response used to.
    interrupted: Option<String>,
}

impl MediaFile {
    /// The path of the downloaded media file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The declared full body size, when the response announced a plausible
    /// one. Used by the decoder to detect a file shorter than declared.
    #[must_use]
    pub fn expected_len(&self) -> Option<u64> {
        self.expected_len
    }

    /// Takes the download failure recorded while reading the body, if any.
    pub fn take_interrupted(&mut self) -> Option<String> {
        self.interrupted.take()
    }

    /// Creates a uniquely named temp file and its open write handle.
    async fn create(video_id: &str) -> Result<(Self, File)> {
        let path = unique_media_path(video_id);
        let handle = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await
            .map_err(|err| {
                exn::Exn::new(AppError::internal(format!(
                    "Failed to create the media temp file `{}`: {err}",
                    path.display()
                )))
            })?;
        Ok((
            Self {
                path,
                expected_len: None,
                interrupted: None,
            },
            handle,
        ))
    }
}

impl Drop for MediaFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// A process-unique counter backing temp file names.
static MEDIA_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Builds a unique temp file path under [`std::env::temp_dir`]. The video id
/// is included (sanitised by the caller's validation) for debuggability, and
/// the pid plus a counter make concurrent tracks distinct.
fn unique_media_path(video_id: &str) -> PathBuf {
    let id = video_id
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || *ch == '-' || *ch == '_')
        .take(64)
        .collect::<String>();
    let seq = MEDIA_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "piebot-media-{}-{id}-{seq}.bin",
        std::process::id()
    ))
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
/// `bytes <start>-<end>/<total>`. Returns `None` for an unknown total (`*`)
/// or any value that does not fit that shape.
fn content_range_total(value: &str) -> Option<u64> {
    let (_, total) = value.trim().rsplit_once('/')?;
    total.trim().parse::<u64>().ok()
}

/// Filters a declared length down to a plausible one, mapping sentinel values
/// (`i64::MAX`, googlevideo's "unknown" marker) to `None`.
fn known_length(expected_len: Option<u64>) -> Option<u64> {
    expected_len.filter(|&len| len < UNKNOWN_LENGTH_THRESHOLD)
}

/// A `Content-Length` at or above this is an "unknown length" sentinel rather
/// than a real body size.
const UNKNOWN_LENGTH_THRESHOLD: u64 = 1 << 40;

/// Reports a body that grows past the size cap.
fn size_cap_reason(bytes: u64) -> Option<String> {
    if bytes > MEDIA_SIZE_CAP {
        return Some(format!(
            "The media stream exceeded the {} MiB size cap ({bytes} bytes); refusing to fetch it",
            MEDIA_SIZE_CAP / (1024 * 1024)
        ));
    }
    None
}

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
fn parse_stream_url(stdout: &str) -> std::result::Result<Url, String> {
    let line = stdout
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .ok_or_else(|| "yt-dlp returned no stream URL.".to_string())?;
    validate_stream_url(line)
}

/// Validates a resolved stream URL: it must be https, carry no credentials,
/// and point at a `googlevideo.com` host (or one of its subdomains). Anything
/// else — localhost, a private address, or a non-Google host — is rejected so
/// the fetcher cannot be pointed at internal services.
fn validate_stream_url(raw: &str) -> std::result::Result<Url, String> {
    let url = Url::parse(raw).map_err(|err| format!("yt-dlp returned an invalid URL: {err}"))?;
    if url.scheme() != "https" {
        return Err(format!(
            "yt-dlp returned a non-https stream URL (scheme `{}`).",
            url.scheme()
        ));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("yt-dlp returned a stream URL with embedded credentials.".to_string());
    }
    if let Some(port) = url.port()
        && port != 443
    {
        return Err(format!(
            "yt-dlp returned a stream URL on a non-standard port ({port})."
        ));
    }
    let host = url
        .host_str()
        .ok_or_else(|| "yt-dlp returned a stream URL without a host.".to_string())?;
    let host = host.to_ascii_lowercase();
    if host != STREAM_HOST && !host.ends_with(STREAM_HOST_SUFFIX) {
        return Err(format!(
            "yt-dlp returned a stream URL outside {STREAM_HOST} (host `{host}`)."
        ));
    }
    Ok(url)
}

/// Keeps the last `max_chars` characters of `text`, so error messages carry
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
        MEDIA_SIZE_CAP, MediaFile, STREAM_ATTEMPTS, STREAM_RETRY_BASE, YTDLP_BASE_ARGS,
        content_range_total, describe_error, expected_body_len, has_n_param, is_retryable_status,
        is_success_status, is_valid_video_id, known_length, parse_stream_url, resolve_args,
        retry_delay, size_cap_reason, tail, unique_media_path, validate_stream_url,
    };
    use reqwest::{StatusCode, header::HeaderMap, header::HeaderValue};

    const SAMPLE_URL: &str =
        "https://rr3---sn-gjo-2iaz.googlevideo.com/videoplayback?expire=1&itag=140";

    #[test]
    fn args_are_literal_and_end_with_the_watch_url() {
        assert_eq!(
            YTDLP_BASE_ARGS,
            [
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
        assert!(validate_stream_url("https://user:pass@rr3.googlevideo.com/x").is_err());
        assert!(validate_stream_url("https://rr3.googlevideo.com:8443/x").is_err());
        assert!(validate_stream_url("not a url").is_err());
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
            "yt-dlp returned no stream URL."
        );
        assert_eq!(
            parse_stream_url("   \n\n").unwrap_err(),
            "yt-dlp returned no stream URL."
        );
        assert!(parse_stream_url("https://example.com/x").is_err());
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
        assert_eq!(content_range_total("bytes 0-999/*"), None);
        assert_eq!(content_range_total("bytes 0-999"), None);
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
        // 200 ignores Content-Range and uses the body hint.
        assert_eq!(expected_body_len(StatusCode::OK, &headers, None), None);
        assert_eq!(
            expected_body_len(StatusCode::OK, &HeaderMap::new(), Some(1_234)),
            Some(1_234)
        );
    }

    #[test]
    fn sentinel_lengths_are_treated_as_unknown() {
        // googlevideo sends i64::MAX for muxed itag 18 bodies.
        assert_eq!(known_length(Some(i64::MAX as u64)), None);
        assert_eq!(known_length(Some(1_000)), Some(1_000));
    }

    #[test]
    fn size_cap_reports_only_over_the_limit() {
        assert_eq!(size_cap_reason(MEDIA_SIZE_CAP), None);
        assert!(size_cap_reason(MEDIA_SIZE_CAP + 1).is_some());
    }

    #[test]
    fn unique_media_paths_are_distinct_and_sanitised() {
        let first = unique_media_path("dQw4w9WgXcQ");
        let second = unique_media_path("dQw4w9WgXcQ");
        assert_ne!(first, second);
        assert!(first.starts_with(std::env::temp_dir()));
        let sanitised = unique_media_path("../../evil&x");
        let name = sanitised.file_name().and_then(|n| n.to_str()).unwrap_or("");
        assert!(!name.contains('/') && !name.contains('&') && !name.contains(".."));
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
