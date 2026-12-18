//! A minimal REST client for a NodeLink music server.
//!
//! NodeLink is a Lavalink-compatible server; this client uses only its
//! stateless REST surface, which keeps the dependency graph free of
//! websocket/TLS surprises:
//!
//! - `GET /v4/loadtracks?identifier=<id>` resolves a search query or URL
//!   into encoded track objects (the response is decoded in
//!   [`crate::voice::queue`]).
//! - `GET /v4/loadstream?format=raw&encodedTrack=<id>` streams the track's
//!   raw PCM: 48 kHz, stereo, 16-bit little-endian (verified against
//!   NodeLink's `loadStream.ts`: `PCM_SAMPLE_RATE = 48000`,
//!   `PCM_CHANNELS = 2`, `PCM_BITS_PER_SAMPLE = 16`; the response header is
//!   `audio/l16;rate=48000;channels=2`).
//!
//! `loadstream` is fully stateless — it needs no WebSocket session — so
//! playback and track-end detection (stream EOF) never touch the player
//! endpoints. Authentication is the plain `Authorization: <password>`
//! header (NodeLink also accepts `Bearer <password>`; the bare form works
//! on every version we target).
//!
//! # Server configuration note
//!
//! `loadstream` is disabled by default: the server must set
//! `enableLoadStreamEndpoint: true` (NodeLink ≥ 4 / Lavalink v4 config) or
//! the endpoint 404s. See `.env.example`.

use std::time::Duration;

use reqwest::Client;

use crate::error::{AppError, Result};

/// How long a JSON API call (loadtracks) may take before we give up.
const JSON_TIMEOUT: Duration = Duration::from_secs(30);
/// How long to wait for the stream connection itself (the stream body is
/// unbounded — it lasts as long as the track).
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

/// A client for one NodeLink server.
///
/// Cloning is cheap: the underlying `reqwest::Client` is shareable.
#[derive(Clone)]
pub struct NodeLinkClient {
    /// Client for JSON API calls, with a total timeout.
    json: Client,
    /// Client for the raw PCM stream, with no total timeout (the stream
    /// lives as long as the track; only connection setup is bounded).
    stream: Client,
    /// The server base URL, without a trailing slash (e.g.
    /// `http://localhost:2333`).
    base_url: String,
    /// The server password, sent as the bare `Authorization` header.
    password: String,
}

impl NodeLinkClient {
    /// Creates a client for the server at `base_url`, authenticating with
    /// `password`.
    #[must_use]
    pub fn new(base_url: String, password: String) -> Self {
        let json = Client::builder()
            .timeout(JSON_TIMEOUT)
            .build()
            .unwrap_or_else(|_| Client::new());
        let stream = Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .build()
            .unwrap_or_else(|_| Client::new());
        Self {
            json,
            stream,
            base_url: base_url.trim_end_matches('/').to_string(),
            password,
        }
    }

    /// Resolves an identifier (a `source:query` search string or a media
    /// URL) into NodeLink's raw `loadtracks` response JSON, which
    /// [`crate::voice::queue::decode_load_result`] decodes.
    pub async fn load_tracks(&self, identifier: &str) -> Result<serde_json::Value> {
        let url = format!("{}/v4/loadtracks", self.base_url);
        let response = self
            .json
            .get(&url)
            .header("Authorization", &self.password)
            .query(&[("identifier", identifier)])
            .send()
            .await
            .map_err(|err| exn::Exn::new(AppError::Http(err)))?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(exn::Exn::new(AppError::internal(format!(
                "The music server returned {status} for loadtracks: {}",
                truncate(&body, 200)
            ))));
        }

        response.json().await.map_err(|err| {
            exn::Exn::new(AppError::internal(format!(
                "Invalid loadtracks response: {err}"
            )))
        })
    }

    /// Opens the raw PCM stream for an encoded track. The returned response
    /// body is a byte stream of s16le stereo 48 kHz samples; the caller
    /// consumes it incrementally.
    pub async fn load_stream(&self, encoded_track: &str) -> Result<reqwest::Response> {
        let url = format!("{}/v4/loadstream", self.base_url);
        let response = self
            .stream
            .get(&url)
            .header("Authorization", &self.password)
            .query(&[("format", "raw"), ("encodedTrack", encoded_track)])
            .send()
            .await
            .map_err(|err| exn::Exn::new(AppError::Http(err)))?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(exn::Exn::new(AppError::internal(format!(
                "The music server returned {status} for loadstream (is \n\
                 enableLoadStreamEndpoint set?): {}",
                truncate(&body, 200)
            ))));
        }

        Ok(response)
    }
}

/// Normalizes a user query into a NodeLink identifier: media URLs pass
/// through untouched; anything else becomes a `ytsearch:` query.
#[must_use]
pub fn normalize_identifier(query: &str) -> String {
    let query = query.trim();
    if query.starts_with("http://") || query.starts_with("https://") {
        query.to_string()
    } else {
        format!("ytsearch:{query}")
    }
}

/// Truncates a string for error messages, appending an ellipsis when cut.
fn truncate(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut cut: String = text.chars().take(max_chars).collect();
    cut.push('…');
    cut
}

#[cfg(test)]
mod tests {
    use super::normalize_identifier;

    #[test]
    fn urls_pass_through() {
        assert_eq!(
            normalize_identifier("https://www.youtube.com/watch?v=abc"),
            "https://www.youtube.com/watch?v=abc"
        );
        assert_eq!(
            normalize_identifier("http://example.com/a.mp3"),
            "http://example.com/a.mp3"
        );
    }

    #[test]
    fn queries_get_the_search_prefix() {
        assert_eq!(
            normalize_identifier("never gonna give you up"),
            "ytsearch:never gonna give you up"
        );
    }

    #[test]
    fn whitespace_is_trimmed() {
        assert_eq!(normalize_identifier("  daft punk  "), "ytsearch:daft punk");
    }
}
