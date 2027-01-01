//! Quote clips: the local mp3 files `!quote` plays.
//!
//! A quote row's `quote.url` column is the source of truth for what the quote
//! *is*. Two shapes are supported:
//!
//! * a **bare filename** (the legacy rows look like `PEARINQUOTES.mp3`): the
//!   clip is a file the operator dropped into the quotes directory
//!   (`QUOTES_DIR`, default `<temp_dir>/piebot-quotes`). The name is validated
//!   so a stored value can never escape that directory.
//! * an **`http(s)` URL**: the clip is fetched into a bounded cache file inside
//!   the quotes directory and decoded from there. The fetch mirrors the media
//!   download in [`crate::voice::ytdlp`]: connect/read timeouts, a byte
//!   backstop, and a content-addressed cache file so a repeat play is free.
//!
//! The quotes directory is resolved once in [`QuotesDir::from_env`] and follows
//! the same style as [`crate::voice::cache::MediaCache::from_env`]: an unset or
//! empty `QUOTES_DIR` falls back to the default.

use std::{
    fmt::Write as _,
    path::{Path, PathBuf},
    time::Duration,
};

use reqwest::{Client, header};
use sha2::{Digest, Sha256};
use tracing::warn;

/// Environment variable overriding the quotes directory.
const QUOTES_DIR_ENV: &str = "QUOTES_DIR";
/// Default quotes directory: inside its own `piebot-quotes` directory in the
/// temp directory, so the media temp-file sweep never touches the clips.
const DEFAULT_QUOTES_DIR_NAME: &str = "piebot-quotes";
/// Subdirectory of the quotes directory holding fetched (URL-sourced) clips.
/// Keeping them apart means the operator's own mp3 files and the bot's
/// downloads never collide.
const QUOTES_FETCH_DIR_NAME: &str = "fetched";
/// How long to establish the HTTP connection for a URL-sourced clip.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum silence allowed between body reads while fetching a clip. Short
/// clips are one or two MB, so a stalled upstream fails fast.
const READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Byte backstop for one fetched clip: 32 MiB, far beyond any quote clip.
const MAX_CLIP_BYTES: u64 = 32 * 1024 * 1024;
/// Maximum number of redirects a clip fetch may follow.
const MAX_REDIRECTS: usize = 10;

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
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// The quotes directory itself.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.dir
    }

    /// Where a fetched (URL-sourced) clip is cached, named by the digest of its
    /// URL: two quotes pointing at the same URL share one file.
    fn fetched_path(&self, url: &str) -> PathBuf {
        self.dir
            .join(QUOTES_FETCH_DIR_NAME)
            .join(format!("{}.mp3", sha256_hex(url.as_bytes())))
    }
}

/// Where a quote's audio comes from, decided from the row's `quote.url`.
///
/// Pure: the decision is unit-testable without touching the filesystem or the
/// network.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClipRef {
    /// A bare filename inside the quotes directory (`PEARINQUOTES.mp3`).
    File(String),
    /// An `http(s)` URL to fetch and decode.
    Url(String),
}

/// Why a quote cannot be played.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClipError {
    /// The stored `quote.url` is neither a valid bare filename nor an `http(s)`
    /// URL: no clip can be resolved from it.
    #[error("quote `{name}` has no playable clip")]
    Unusable { name: String },
    /// The clip file does not exist (the operator has not placed the mp3 in
    /// `QUOTES_DIR` yet).
    #[error("quote clip `{name}` is not in the quotes directory")]
    Missing { name: String },
    /// The clip file could not be read.
    #[error("quote clip `{name}` could not be read")]
    Unreadable { name: String },
    /// The URL fetch failed.
    #[error("quote clip `{name}` could not be downloaded")]
    FetchFailed { name: String },
    /// The fetched clip is larger than [`MAX_CLIP_BYTES`].
    #[error("quote clip `{name}` is too large to download")]
    TooLarge { name: String },
}

impl ClipError {
    /// The user-facing one-line reason, safe to post in a guild channel: it
    /// carries no filesystem path and no URL.
    #[must_use]
    pub fn message(&self) -> String {
        self.to_string()
    }
}

/// Classifies a quote row's `url` column: a validated bare filename, an
/// `http(s)` URL, or `None` (nothing playable).
///
/// A filename is accepted only when it is a single path component that cannot
/// escape the quotes directory: no `/`, `\` or `..`, no leading `.`, and the
/// path's own file name must be the name itself. Credentialed URLs are
/// rejected, matching the stored-quote URL policy in [`crate::args`].
#[must_use]
pub fn classify(url: &str) -> Option<ClipRef> {
    if let Ok(parsed) = reqwest::Url::parse(url)
        && matches!(parsed.scheme(), "http" | "https")
    {
        if parsed.username().is_empty() && parsed.password().is_none() {
            return Some(ClipRef::Url(url.to_string()));
        }
        return None;
    }
    is_safe_file_name(url).then(|| ClipRef::File(url.to_string()))
}

/// Whether `name` is a bare filename that stays inside the quotes directory.
#[must_use]
pub fn is_safe_file_name(name: &str) -> bool {
    if name.is_empty() || name.starts_with('.') {
        return false;
    }
    if name.contains('/') || name.contains('\\') || name.contains("..") {
        return false;
    }
    Path::new(name).file_name().and_then(|f| f.to_str()) == Some(name)
}

/// The clip's resolved source: a file path to hand to FFmpeg, or the URL still
/// to fetch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedClip {
    /// A file on disk, ready to decode.
    Path(PathBuf),
    /// An `http(s)` URL still to fetch (see [`QuotesDir::fetch`]).
    Url(String),
}

/// Resolves `name`'s stored `url` to a concrete clip source, validating the
/// bare filename and checking that the file actually exists.
///
/// For a URL the clip is not downloaded yet (that is an async step, done by
/// [`QuotesDir::fetch`] so a second play of the same URL reuses the file).
///
/// # Errors
///
/// Returns the [`ClipError`] describing why the quote has no playable clip.
pub fn resolve(quotes: &QuotesDir, name: &str, url: &str) -> Result<ResolvedClip, ClipError> {
    match classify(url) {
        None => Err(ClipError::Unusable {
            name: name.to_string(),
        }),
        Some(ClipRef::Url(url)) => Ok(ResolvedClip::Url(url)),
        Some(ClipRef::File(file_name)) => {
            let path = quotes.path().join(&file_name);
            match std::fs::metadata(&path) {
                Ok(metadata) if metadata.is_file() && metadata.len() > 0 => {
                    Ok(ResolvedClip::Path(path))
                }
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
    }
}

impl QuotesDir {
    /// Fetches `url` into the quotes fetch cache and returns the path of the
    /// cached file. A previously fetched copy for the same URL is reused, so a
    /// repeat play costs nothing.
    ///
    /// The fetch is bounded: [`CONNECT_TIMEOUT`] / [`READ_TIMEOUT`] on the HTTP
    /// client, [`MAX_CLIP_BYTES`] on the body (checked against the announced
    /// `Content-Length` first and on every chunk), and [`MAX_REDIRECTS`] hops.
    /// The body is written to a staging file and renamed into place, so a
    /// cached entry is always complete.
    ///
    /// # Errors
    ///
    /// Returns [`ClipError::TooLarge`] when the clip crosses the byte backstop
    /// and [`ClipError::FetchFailed`] for any other network or filesystem
    /// failure.
    pub async fn fetch(&self, name: &str, url: &str) -> Result<PathBuf, ClipError> {
        let dest = self.fetched_path(url);
        if let Ok(metadata) = std::fs::metadata(&dest)
            && metadata.is_file()
            && metadata.len() > 0
        {
            return Ok(dest);
        }
        let client = Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(READ_TIMEOUT)
            .redirect(reqwest::redirect::Policy::limited(MAX_REDIRECTS))
            .build()
            .map_err(|err| {
                warn!(%err, "Failed to build the clip fetch client");
                ClipError::FetchFailed {
                    name: name.to_string(),
                }
            })?;
        let response = client.get(url).send().await.map_err(|err| {
            warn!(%err, name, "Failed to fetch the quote clip");
            ClipError::FetchFailed {
                name: name.to_string(),
            }
        })?;
        if !response.status().is_success() {
            warn!(status = %response.status(), name, "The quote clip fetch was not a success");
            return Err(ClipError::FetchFailed {
                name: name.to_string(),
            });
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
        let bytes = read_bounded(response, name).await?;
        if bytes.is_empty() {
            warn!(name, "The quote clip fetch returned an empty body");
            return Err(ClipError::FetchFailed {
                name: name.to_string(),
            });
        }
        let dir = self.dir.join(QUOTES_FETCH_DIR_NAME);
        tokio::fs::create_dir_all(&dir).await.map_err(|err| {
            warn!(dir = %dir.display(), error = %err, "Failed to create the quotes fetch directory");
            ClipError::FetchFailed {
                name: name.to_string(),
            }
        })?;
        let staging = dir.join(format!(
            ".tmp-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_nanos())
        ));
        if let Err(err) = tokio::fs::write(&staging, &bytes).await {
            warn!(path = %staging.display(), error = %err, "Failed to write the fetched quote clip");
            let _ = tokio::fs::remove_file(&staging).await;
            return Err(ClipError::FetchFailed {
                name: name.to_string(),
            });
        }
        if let Err(err) = tokio::fs::rename(&staging, &dest).await {
            warn!(path = %dest.display(), error = %err, "Failed to store the fetched quote clip");
            let _ = tokio::fs::remove_file(&staging).await;
            return Err(ClipError::FetchFailed {
                name: name.to_string(),
            });
        }
        Ok(dest)
    }
}

/// Reads `response`'s body into memory, enforcing [`MAX_CLIP_BYTES`] on every
/// chunk so an unannounced oversized body is cut off too.
async fn read_bounded(mut response: reqwest::Response, name: &str) -> Result<Vec<u8>, ClipError> {
    let mut bytes: Vec<u8> = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                if bytes.len() as u64 + chunk.len() as u64 > MAX_CLIP_BYTES {
                    warn!(
                        name,
                        max_bytes = MAX_CLIP_BYTES,
                        "The quote clip crossed the byte backstop"
                    );
                    return Err(ClipError::TooLarge {
                        name: name.to_string(),
                    });
                }
                bytes.extend_from_slice(&chunk);
            }
            Ok(None) => return Ok(bytes),
            Err(err) => {
                warn!(name, %err, "The quote clip download failed partway through");
                return Err(ClipError::FetchFailed {
                    name: name.to_string(),
                });
            }
        }
    }
}

/// The lowercase hex SHA-256 digest of `bytes`, used to name a fetched clip.
fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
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
            assert_eq!(
                classify(name),
                Some(ClipRef::File(name.to_string())),
                "{name} should classify as a file"
            );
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
            // A rejected name has no playable clip at all.
            assert_eq!(classify(name), None, "{name} must not classify");
        }
        // A `.mp3` name whose leading dot makes it hidden is refused too.
        assert!(!is_safe_file_name(".mp3"));
    }

    #[test]
    fn http_urls_are_accepted_but_credentialed_ones_are_not() {
        assert_eq!(
            classify("https://cdn.example/pie.mp3"),
            Some(ClipRef::Url("https://cdn.example/pie.mp3".to_string()))
        );
        assert_eq!(
            classify("http://cdn.example/pie.mp3"),
            Some(ClipRef::Url("http://cdn.example/pie.mp3".to_string()))
        );
        // Credentials in a stored quote URL are never accepted (same policy as
        // `!add quote`).
        assert_eq!(classify("https://user:pw@cdn.example/pie.mp3"), None);
        assert_eq!(classify("https://user@cdn.example/pie.mp3"), None);
        // A non-http scheme is not a filename either (it has no separator, so
        // the filename check would otherwise let it through).
        assert_eq!(classify("ftp://cdn.example/pie.mp3"), None);
    }

    #[test]
    fn resolve_finds_a_clip_in_the_quotes_directory() {
        let dir = test_dir("resolve");
        std::fs::write(dir.join("pie.mp3"), b"not real audio").expect("clip");
        let quotes = QuotesDir::new(&dir);
        let resolved = resolve(&quotes, "pie", "pie.mp3").expect("resolved");
        assert_eq!(resolved, ResolvedClip::Path(dir.join("pie.mp3")));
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
    fn resolve_leaves_a_url_for_the_fetch_step() {
        let dir = test_dir("url");
        let quotes = QuotesDir::new(&dir);
        assert_eq!(
            resolve(&quotes, "pie", "https://cdn.example/pie.mp3"),
            Ok(ResolvedClip::Url("https://cdn.example/pie.mp3".to_string()))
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
    fn the_fetch_cache_path_is_keyed_by_the_url() {
        let quotes = QuotesDir::new("/tmp/piebot-quotes-test");
        let a = quotes.fetched_path("https://cdn.example/a.mp3");
        let b = quotes.fetched_path("https://cdn.example/b.mp3");
        assert_ne!(a, b);
        // Deterministic: the same URL always lands on the same file.
        assert_eq!(a, quotes.fetched_path("https://cdn.example/a.mp3"));
        assert!(a.starts_with(quotes.path().join(QUOTES_FETCH_DIR_NAME)));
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
        let message = missing.message();
        assert!(message.contains("pie"), "{message}");
        assert!(!message.contains('/'), "{message}");
        let unusable = ClipError::Unusable {
            name: "pie".to_string(),
        };
        assert!(unusable.message().contains("pie"));
    }
}
