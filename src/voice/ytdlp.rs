//! yt-dlp-based media stream resolution.
//!
//! Lavalink (with `lavasrc`) resolves searches and playlists into YouTube
//! tracks, but the compressed media is resolved separately with the `yt-dlp`
//! binary. yt-dlp returns a direct `googlevideo.com` URL for an audio-only
//! format with a real `Content-Length` and byte-range support, which Reqwest
//! fetches and FFmpeg decodes. This replaces the YouTube Source plugin's
//! `/youtube/stream` proxy, which could not serve SABR-only formats and cut
//! long bodies short.
//!
//! The binary is run with a literal argument list (never through a shell),
//! bounded by [`RESOLVE_TIMEOUT`], and killed if the task is dropped.

use std::{path::PathBuf, process::Stdio, time::Duration};

use reqwest::{Client, StatusCode, Url};
use tokio::process::Command;
use tracing::info;

use crate::error::{AppError, Result};

/// Maximum time one yt-dlp invocation may take before it is killed.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(20);
/// Maximum time to establish the googlevideo HTTP connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum silence allowed between body reads. The read timeout applies per
/// read, not to the whole response, so a long track still streams for its
/// full duration; a stalled upstream fails fast so playback can retry.
const READ_TIMEOUT: Duration = Duration::from_secs(30);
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

    /// Resolves the stream URL for `video_id` and opens it, returning the
    /// compressed media response for FFmpeg to decode.
    pub async fn open_audio_stream(&self, video_id: &str) -> Result<reqwest::Response> {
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
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(exn::Exn::new(AppError::internal(format!(
                "The resolved media stream returned {status} after {attempt} attempt(s) (n-signed URL: {}): {}",
                has_n_param(&url),
                tail(&body, BODY_TAIL_CHARS)
            ))));
        }
        Ok(response)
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

/// Whether a media GET response should be retried: only `403`, which is what
/// the edge returns for a fresh `n=`-signed URL that has not settled yet.
fn is_retryable_status(status: StatusCode) -> bool {
    status == StatusCode::FORBIDDEN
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
        STREAM_ATTEMPTS, STREAM_RETRY_BASE, YTDLP_BASE_ARGS, has_n_param, is_retryable_status,
        is_valid_video_id, parse_stream_url, resolve_args, retry_delay, tail, validate_stream_url,
    };
    use reqwest::StatusCode;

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
}
