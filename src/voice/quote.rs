//! Quote clips: the local mp3 files `!quote` plays.
//!
//! A quote row's `quote.url` column is the source of truth for what the quote
//! *is*, and it always names a **bare filename** inside the quotes directory
//! (`QUOTES_DIR`, default `<temp_dir>/piebot-quotes`): the legacy rows look
//! like `PEARINQUOTES.mp3`, and `!add quote` downloads the clip into that
//! directory and stores the filename it chose (see [`download_clip`]).
//!
//! The filename is validated in [`is_safe_file_name`] so a stored value can
//! never escape the quotes directory. Nothing is fetched at play time: a value
//! that is not a bare filename (an `http(s)` URL included) is
//! [`ClipError::Unusable`].
//!
//! The quotes directory is resolved once in [`QuotesDir::from_env`] and follows
//! the same style as [`crate::voice::cache::MediaCache::from_env`]: an unset or
//! empty `QUOTES_DIR` falls back to the default.

use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use reqwest::{Client, header};
use tracing::warn;

/// Environment variable overriding the quotes directory.
const QUOTES_DIR_ENV: &str = "QUOTES_DIR";
/// Default quotes directory: inside its own `piebot-quotes` directory in the
/// temp directory, so the media temp-file sweep never touches the clips.
const DEFAULT_QUOTES_DIR_NAME: &str = "piebot-quotes";
/// How long to establish the HTTP connection when downloading a clip.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum silence allowed between body reads while downloading a clip. Short
/// clips are one or two MB, so a stalled upstream fails fast.
const READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Byte backstop for one downloaded clip: 32 MiB, far beyond any quote clip.
const MAX_CLIP_BYTES: u64 = 32 * 1024 * 1024;
/// Maximum number of redirects a clip download may follow.
const MAX_REDIRECTS: usize = 10;
/// The audio-ish extensions a downloaded clip keeps, in preference order: when
/// the URL's path ends in one of these the stored filename keeps it, otherwise
/// the clip is stored as `.mp3`.
const AUDIO_EXTENSIONS: [&str; 6] = ["mp3", "ogg", "wav", "m4a", "opus", "flac"];
/// The extension a downloaded clip gets when the URL path announces no known
/// audio-ish one.
const DEFAULT_CLIP_EXTENSION: &str = "mp3";

/// The directory quote clips live in, resolved from `QUOTES_DIR`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotesDir {
    /// The directory holding the operator's mp3 clips.
    dir: PathBuf,
}

impl Default for QuotesDir {
    /// The default quotes directory: `<temp_dir>/piebot-quotes`.
    fn default() -> Self {
        Self {
            dir: std::env::temp_dir().join(DEFAULT_QUOTES_DIR_NAME),
        }
    }
}

impl QuotesDir {
    /// Resolves the quotes directory from the environment, falling back to the
    /// default when `QUOTES_DIR` is unset or empty.
    #[must_use]
    pub fn from_env() -> Self {
        let dir = std::env::var(QUOTES_DIR_ENV)
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join(DEFAULT_QUOTES_DIR_NAME));
        Self { dir }
    }

    /// A quotes directory rooted at an explicit path (used by tests that need
    /// an isolated directory).
    #[must_use]
    #[cfg(test)]
    fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// The quotes directory itself.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.dir
    }
}

/// Why a quote has no playable clip.
///
/// The [`Display`](std::fmt::Display) text is the user-facing one-line reason,
/// safe to post in a guild channel: it carries no filesystem path and no URL.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClipError {
    /// The stored `quote.url` is not a bare filename: no clip can be resolved
    /// from it.
    #[error("quote `{name}` has no playable clip")]
    Unusable { name: String },
    /// The clip file does not exist (the operator has not placed the mp3 in
    /// `QUOTES_DIR` yet).
    #[error("quote clip `{name}` is not in the quotes directory")]
    Missing { name: String },
    /// The clip file could not be read.
    #[error("quote clip `{name}` could not be read")]
    Unreadable { name: String },
    /// The download failed.
    #[error("quote clip `{name}` could not be downloaded")]
    FetchFailed { name: String },
    /// The downloaded clip is larger than [`MAX_CLIP_BYTES`].
    #[error("quote clip `{name}` is too large to download")]
    TooLarge { name: String },
}

/// Whether `name` is a bare filename that stays inside the quotes directory.
#[must_use]
fn is_safe_file_name(name: &str) -> bool {
    if name.is_empty() || name.starts_with('.') {
        return false;
    }
    if name.contains('/') || name.contains('\\') || name.contains("..") {
        return false;
    }
    Path::new(name).file_name().and_then(|f| f.to_str()) == Some(name)
}

/// Resolves `name`'s stored `url` to a clip file, validating the bare filename
/// and checking that the file actually exists in the quotes directory.
///
/// # Errors
///
/// Returns [`ClipError::Unusable`] when the stored value is not a bare
/// filename (an `http(s)` URL included), [`ClipError::Missing`] when the file
/// is not in the quotes directory, and [`ClipError::Unreadable`] when it is
/// not a non-empty regular file.
pub fn resolve(quotes: &QuotesDir, name: &str, url: &str) -> Result<PathBuf, ClipError> {
    if !is_safe_file_name(url) {
        return Err(ClipError::Unusable {
            name: name.to_string(),
        });
    }
    let path = quotes.path().join(url);
    match std::fs::metadata(&path) {
        Ok(metadata) if metadata.is_file() && metadata.len() > 0 => Ok(path),
        Ok(_) => {
            warn!(
                name,
                path = %path.display(),
                "The quote clip is not a readable non-empty file"
            );
            Err(ClipError::Unreadable {
                name: name.to_string(),
            })
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Err(ClipError::Missing {
            name: name.to_string(),
        }),
        Err(err) => {
            warn!(name, path = %path.display(), error = %err, "Failed to read the quote clip");
            Err(ClipError::Unreadable {
                name: name.to_string(),
            })
        }
    }
}

/// The filename [`download_clip`] stores a clip under, decided from the quote
/// `name` and the URL's path.
///
/// The rule: the quote `name` is sanitized to a single safe path component —
/// every character outside `[A-Za-z0-9._-]` becomes `-`, runs of `.` collapse
/// to one, a trailing known audio extension is dropped, and leading/trailing
/// `.` and `-` are trimmed (an empty result becomes `quote`). The extension is
/// taken from the URL's path when it ends in a short audio-ish one (`mp3`,
/// `ogg`, `wav`, `m4a`, `opus`, `flac`) and is otherwise `mp3`.
///
/// Pure: the naming decision is unit-testable without touching the network.
#[must_use]
fn clip_file_name(name: &str, url: &str) -> String {
    let mut base = String::with_capacity(name.len());
    for ch in name.chars() {
        let ch = if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
            ch
        } else {
            '-'
        };
        if ch == '.' && base.ends_with('.') {
            continue;
        }
        base.push(ch);
    }
    let base = base.trim_matches(|ch| ch == '.' || ch == '-').to_string();
    let base = strip_audio_extension(&base);
    let base = if base.is_empty() {
        "quote".to_string()
    } else {
        base
    };
    format!("{base}.{}", clip_extension(url))
}

/// `name` with a trailing known audio extension (`.mp3`, `.ogg`, ...) removed,
/// so `!add quote pie.mp3` with an attached `pie.mp3` does not store
/// `pie.mp3.mp3`.
#[must_use]
fn strip_audio_extension(name: &str) -> String {
    match name.rsplit_once('.') {
        Some((stem, ext)) if AUDIO_EXTENSIONS.contains(&ext.to_ascii_lowercase().as_str()) => {
            stem.to_string()
        }
        _ => name.to_string(),
    }
}

/// The extension a clip downloaded from `url` is stored with: the URL path's
/// own extension when it is a short audio-ish one, otherwise `mp3`.
#[must_use]
fn clip_extension(url: &str) -> &'static str {
    let path = reqwest::Url::parse(url)
        .map_or_else(|_| url.to_string(), |parsed| parsed.path().to_string());
    let ext = Path::new(&path)
        .extension()
        .and_then(|ext| ext.to_str())
        .map(str::to_ascii_lowercase);
    AUDIO_EXTENSIONS
        .into_iter()
        .find(|known| Some(*known) == ext.as_deref())
        .unwrap_or(DEFAULT_CLIP_EXTENSION)
}

/// Downloads `url` into `dir` and returns the **filename** it was stored under
/// (see [`clip_file_name`] for the naming rule).
///
/// The download is bounded: [`CONNECT_TIMEOUT`] / [`READ_TIMEOUT`] on the HTTP
/// client, [`MAX_CLIP_BYTES`] on the body (checked against the announced
/// `Content-Length` first and on every chunk), and [`MAX_REDIRECTS`] hops. The
/// body is written to a `.tmp-<pid>-<nanos>` staging file in `dir` and renamed
/// into place, so a stored clip is always complete; the staging file is
/// removed on any failure. A non-2xx response or an empty body is a failure.
///
/// # Errors
///
/// Returns [`ClipError::TooLarge`] when the clip crosses the byte backstop and
/// [`ClipError::FetchFailed`] for any other network or filesystem failure.
pub async fn download_clip(url: &str, dir: &Path, name: &str) -> Result<String, ClipError> {
    let failed = || ClipError::FetchFailed {
        name: name.to_string(),
    };
    let client = Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(READ_TIMEOUT)
        .redirect(reqwest::redirect::Policy::limited(MAX_REDIRECTS))
        .build()
        .map_err(|err| {
            warn!(%err, "Failed to build the clip download client");
            failed()
        })?;
    let response = client.get(url).send().await.map_err(|err| {
        warn!(%err, name, "Failed to download the quote clip");
        failed()
    })?;
    if !response.status().is_success() {
        warn!(status = %response.status(), name, "The quote clip download was not a success");
        return Err(failed());
    }
    if response
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
        .is_some_and(|len| len > MAX_CLIP_BYTES)
    {
        warn!(
            name,
            max_bytes = MAX_CLIP_BYTES,
            "The quote clip is too large"
        );
        return Err(ClipError::TooLarge {
            name: name.to_string(),
        });
    }
    tokio::fs::create_dir_all(dir).await.map_err(|err| {
        warn!(dir = %dir.display(), error = %err, "Failed to create the quotes directory");
        failed()
    })?;
    let staging = dir.join(format!(
        ".tmp-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_nanos())
    ));
    // Unique per download: the directory is shared by every server, and two
    // quotes may sanitize to the same name.
    let filename = unique_file_name(&clip_file_name(name, url));
    let dest = dir.join(&filename);
    if let Err(err) = write_bounded(response, &staging, name).await {
        let _ = tokio::fs::remove_file(&staging).await;
        return Err(err);
    }
    if let Err(err) = tokio::fs::rename(&staging, &dest).await {
        warn!(path = %dest.display(), error = %err, "Failed to store the downloaded quote clip");
        let _ = tokio::fs::remove_file(&staging).await;
        return Err(failed());
    }
    Ok(filename)
}

/// Streams `response`'s body into `staging`, enforcing [`MAX_CLIP_BYTES`] on
/// every chunk so an unannounced oversized body is cut off too. An empty body
/// is a failure, and the staging file is left for the caller to remove.
async fn write_bounded(
    mut response: reqwest::Response,
    staging: &Path,
    name: &str,
) -> Result<(), ClipError> {
    let mut file = tokio::fs::File::create(staging).await.map_err(|err| {
        warn!(path = %staging.display(), error = %err, "Failed to create the quote clip staging file");
        ClipError::FetchFailed {
            name: name.to_string(),
        }
    })?;
    let mut written: u64 = 0;
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                if written + chunk.len() as u64 > MAX_CLIP_BYTES {
                    warn!(
                        name,
                        max_bytes = MAX_CLIP_BYTES,
                        "The quote clip crossed the byte backstop"
                    );
                    return Err(ClipError::TooLarge {
                        name: name.to_string(),
                    });
                }
                tokio::io::AsyncWriteExt::write_all(&mut file, &chunk)
                    .await
                    .map_err(|err| {
                        warn!(path = %staging.display(), error = %err, "Failed to write the quote clip");
                        ClipError::FetchFailed {
                            name: name.to_string(),
                        }
                    })?;
                written += chunk.len() as u64;
            }
            Ok(None) => break,
            Err(err) => {
                warn!(name, %err, "The quote clip download failed partway through");
                return Err(ClipError::FetchFailed {
                    name: name.to_string(),
                });
            }
        }
    }
    if written == 0 {
        warn!(name, "The quote clip download returned an empty body");
        return Err(ClipError::FetchFailed {
            name: name.to_string(),
        });
    }
    tokio::io::AsyncWriteExt::flush(&mut file)
        .await
        .map_err(|err| {
            warn!(path = %staging.display(), error = %err, "Failed to flush the quote clip");
            ClipError::FetchFailed {
                name: name.to_string(),
            }
        })
}

/// `pie.mp3` becomes `pie-<nanos>.mp3`.
fn unique_file_name(file_name: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    match file_name.rsplit_once('.') {
        Some((stem, ext)) => format!("{stem}-{nanos}.{ext}"),
        None => format!("{file_name}-{nanos}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fresh temp directory for one test.
    fn test_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "piebot-quote-test-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_nanos())
        ));
        std::fs::create_dir_all(&dir).expect("test dir");
        dir
    }

    #[test]
    fn bare_file_names_are_accepted() {
        for name in ["PEARINQUOTES.mp3", "pie.mp3", "clip-1.mp3", "A.mp3"] {
            assert!(is_safe_file_name(name), "{name} should be accepted");
        }
    }

    #[test]
    fn path_traversal_and_relative_names_are_rejected() {
        // No path separators, no parent segments, no hidden names.
        for name in [
            "",
            ".",
            "..",
            "../secret.mp3",
            "..mp3",
            "/etc/passwd",
            "sub/pie.mp3",
            "sub\\pie.mp3",
            ".hidden.mp3",
            "a/../b.mp3",
            "pie.mp3/",
        ] {
            assert!(!is_safe_file_name(name), "{name} must be rejected");
        }
        // A `.mp3` name whose leading dot makes it hidden is refused too.
        assert!(!is_safe_file_name(".mp3"));
    }

    #[test]
    fn resolve_finds_a_clip_in_the_quotes_directory() {
        let dir = test_dir("resolve");
        std::fs::write(dir.join("pie.mp3"), b"not real audio").expect("clip");
        let quotes = QuotesDir::new(&dir);
        let resolved = resolve(&quotes, "pie", "pie.mp3").expect("resolved");
        assert_eq!(resolved, dir.join("pie.mp3"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolve_reports_a_missing_clip() {
        let dir = test_dir("missing");
        let quotes = QuotesDir::new(&dir);
        assert_eq!(
            resolve(&quotes, "pie", "pie.mp3"),
            Err(ClipError::Missing {
                name: "pie".to_string()
            })
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolve_reports_an_unreadable_or_empty_clip() {
        let dir = test_dir("empty");
        std::fs::write(dir.join("pie.mp3"), b"").expect("empty clip");
        let quotes = QuotesDir::new(&dir);
        assert_eq!(
            resolve(&quotes, "pie", "pie.mp3"),
            Err(ClipError::Unreadable {
                name: "pie".to_string()
            })
        );
        // A directory named like the clip is not a clip either.
        std::fs::create_dir_all(dir.join("folder.mp3")).expect("dir");
        assert_eq!(
            resolve(&quotes, "folder", "folder.mp3"),
            Err(ClipError::Unreadable {
                name: "folder".to_string()
            })
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolve_rejects_an_http_url_and_traversal() {
        let dir = test_dir("url");
        let quotes = QuotesDir::new(&dir);
        // A URL is not a clip source at play time: nothing is fetched.
        assert_eq!(
            resolve(&quotes, "pie", "https://cdn.example/pie.mp3"),
            Err(ClipError::Unusable {
                name: "pie".to_string()
            })
        );
        assert_eq!(
            resolve(&quotes, "pie", "http://cdn.example/pie.mp3"),
            Err(ClipError::Unusable {
                name: "pie".to_string()
            })
        );
        assert_eq!(
            resolve(&quotes, "pie", "../pie.mp3"),
            Err(ClipError::Unusable {
                name: "pie".to_string()
            })
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_clip_file_name_sanitizes_the_quote_name() {
        // Spaces and odd characters become dashes, and the result is a safe
        // single path component.
        assert_eq!(clip_file_name("pie", "https://cdn.example/x"), "pie.mp3");
        assert_eq!(
            clip_file_name("my clip!", "https://cdn.example/x"),
            "my-clip.mp3"
        );
        assert_eq!(
            clip_file_name("../../etc/passwd", "https://cdn.example/x"),
            "etc-passwd.mp3"
        );
        assert_eq!(clip_file_name("a..b", "https://cdn.example/x"), "a.b.mp3");
        // A name that sanitizes away entirely still yields a usable clip name.
        assert_eq!(clip_file_name("///", "https://cdn.example/x"), "quote.mp3");
        // The sanitized result never escapes the quotes directory.
        for name in ["../evil", ".hidden", "a/b", "a\\b"] {
            assert!(
                is_safe_file_name(&clip_file_name(name, "https://cdn.example/x")),
                "{name} must sanitize to a safe filename"
            );
        }
    }

    #[test]
    fn a_clip_file_name_takes_a_known_extension_from_the_url() {
        for (url, expected) in [
            ("https://cdn.example/a.mp3", "pie.mp3"),
            ("https://cdn.example/a.ogg?token=1", "pie.ogg"),
            ("https://cdn.example/a.WAV", "pie.wav"),
            ("https://cdn.example/a.m4a", "pie.m4a"),
            ("https://cdn.example/a.opus", "pie.opus"),
            ("https://cdn.example/a.flac", "pie.flac"),
        ] {
            assert_eq!(clip_file_name("pie", url), expected, "{url}");
        }
        // Anything else — no extension, an unknown one, a text/html page — is
        // stored as mp3.
        for url in [
            "https://cdn.example/clip",
            "https://cdn.example/a.txt",
            "https://cdn.example/a.mp3.exe",
            "https://cdn.example/",
        ] {
            assert_eq!(clip_file_name("pie", url), "pie.mp3", "{url}");
        }
        // A name that already carries the audio extension does not get a
        // second one.
        assert_eq!(
            clip_file_name("pie.mp3", "https://cdn.example/b.ogg"),
            "pie.ogg"
        );
    }

    #[tokio::test]
    async fn a_failed_download_reports_the_reason_and_stores_nothing() {
        let dir = test_dir("download-fail");
        // An unusable URL: the request fails before anything is written.
        let err = download_clip("not a url", &dir, "pie")
            .await
            .expect_err("the download must fail");
        assert_eq!(
            err,
            ClipError::FetchFailed {
                name: "pie".to_string()
            }
        );
        assert!(
            std::fs::read_dir(&dir).expect("read dir").next().is_none(),
            "no staging file may be left behind"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_quotes_dir_defaults_to_a_piebot_directory_in_temp() {
        let default = QuotesDir::default();
        assert_eq!(
            default.path(),
            std::env::temp_dir().join(DEFAULT_QUOTES_DIR_NAME)
        );
    }

    #[test]
    fn clip_errors_have_plain_user_facing_messages() {
        // The user-facing text never carries a filesystem path.
        let missing = ClipError::Missing {
            name: "pie".to_string(),
        };
        let message = missing.to_string();
        assert!(message.contains("pie"), "{message}");
        assert!(!message.contains('/'), "{message}");
        let unusable = ClipError::Unusable {
            name: "pie".to_string(),
        };
        assert!(unusable.to_string().contains("pie"));
    }

    #[test]
    fn stored_names_keep_the_extension_and_do_not_repeat() {
        let first = unique_file_name("pie.ogg");
        std::thread::sleep(Duration::from_millis(2));
        let second = unique_file_name("pie.ogg");
        assert_ne!(first, second);
        assert!(
            first.starts_with("pie-") && first.ends_with(".ogg"),
            "{first}"
        );
        assert!(is_safe_file_name(&first));
    }
}
