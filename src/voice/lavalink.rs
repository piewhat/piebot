//! Typed Lavalink v4 track resolution plus YouTube Source media streaming.
//!
//! `lavalink-rs` owns the Lavalink node connection and typed REST models.
//! The YouTube Source plugin's `/youtube/stream/{videoId}` route is fetched
//! separately with Reqwest because `lavalink-rs::Http::raw_request` returns
//! text, not a streaming binary response. FFmpeg decodes that response into
//! the PCM format consumed by LiveKit.

use std::time::Duration;

use lavalink_rs::{
    client::LavalinkClient as LavalinkRsClient,
    model::{UserId as LavalinkUserId, client::NodeDistributionStrategy, events::Events},
    node::NodeBuilder,
};
use reqwest::{Client, StatusCode, Url};
use tracing::{info, warn};

use crate::error::{AppError, Result};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum silence allowed between body reads. A stalled upstream connection
/// would otherwise hold the decoder open until FFmpeg's own inactivity timeout;
/// failing fast lets playback retry the track instead of hanging.
const READ_TIMEOUT: Duration = Duration::from_secs(30);
/// YouTube stream formats to request, in preference order: audio-only itag
/// 140 (MP4/AAC, 44.1 kHz stereo, ~128 kbps), then audio-only itag 251
/// (WebM/Opus, ~160 kbps), then the muxed itag 18 (MP4 video+audio, 360p).
/// Asking explicitly avoids the plugin's `getBestFormat()` pick, which can be
/// a much larger muxed format that downloads several times more bytes and
/// widens the window for a mid-body truncation. The second entry covers
/// plugin builds where adaptive AAC has no direct URL (SABR-only) but Opus
/// does; itag 18 is the last explicit candidate because it is often the only
/// format the plugin can hand out a direct URL for. The unadorned request is
/// kept as the final resort.
const STREAM_ITAGS: [u32; 3] = [140, 251, 18];

/// Piebot's Lavalink integration. The SDK client is retained for the
/// lifetime of its node/WebSocket task; the exposed node HTTP client performs
/// typed `loadtracks` requests. Reqwest is kept for the streamed plugin body.
#[derive(Clone)]
pub struct LavalinkClient {
    _sdk: LavalinkRsClient,
    node: std::sync::Arc<lavalink_rs::node::Node>,
    stream: Client,
    base_url: String,
    password: String,
}

impl LavalinkClient {
    /// Connects the SDK to one Lavalink v4 node and prepares the streaming
    /// HTTP client. `bot_user_id` is supplied as the Lavalink node's user ID
    /// for the WebSocket handshake; Piebot does not create Lavalink players.
    pub async fn new(base_url: String, password: String, bot_user_id: u64) -> Result<Self> {
        let parsed = Url::parse(&base_url).map_err(|err| {
            exn::Exn::new(AppError::config(format!(
                "Invalid LAVALINK_URL `{base_url}`: {err}"
            )))
        })?;

        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(exn::Exn::new(AppError::config(
                "LAVALINK_URL must use http:// or https://",
            )));
        }
        if parsed.username() != ""
            || parsed.password().is_some()
            || parsed.path() != "/"
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return Err(exn::Exn::new(AppError::config(
                "LAVALINK_URL must be an origin URL without credentials, a path, query, or fragment",
            )));
        }

        let host = parsed.host_str().ok_or_else(|| {
            exn::Exn::new(AppError::config("LAVALINK_URL does not contain a hostname"))
        })?;
        let port = parsed.port_or_known_default().ok_or_else(|| {
            exn::Exn::new(AppError::config(
                "LAVALINK_URL does not contain a valid port",
            ))
        })?;
        let hostname = if host.starts_with('[') {
            format!("{host}:{port}")
        } else if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        let is_ssl = parsed.scheme() == "https";
        // Url serialization retains IPv6 brackets and only explicit ports,
        // making it safer than rebuilding the origin from host_str().
        let base_url = parsed.as_str().trim_end_matches('/').to_string();

        let events = Events::default();
        let node_builder = NodeBuilder {
            hostname,
            is_ssl,
            events: events.clone(),
            password: password.clone(),
            user_id: LavalinkUserId(bot_user_id),
            ..Default::default()
        };
        let sdk = LavalinkRsClient::new(
            events,
            vec![node_builder],
            NodeDistributionStrategy::round_robin(),
        )
        .await;
        let node = sdk.nodes.first().cloned().ok_or_else(|| {
            exn::Exn::new(AppError::internal(
                "lavalink-rs did not create a Lavalink node",
            ))
        })?;

        let stream = Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            // The read timeout applies to each body read, not to the whole
            // response, so a long track still streams for its full duration.
            .read_timeout(READ_TIMEOUT)
            // There is deliberately no total timeout: a media response lives
            // for the duration of the track.
            .build()
            .map_err(|err| exn::Exn::new(AppError::Http(err)))?;

        Ok(Self {
            _sdk: sdk,
            node,
            stream,
            base_url,
            password,
        })
    }

    /// Resolves a search query or media URL using the typed Lavalink v4 API.
    pub async fn load_tracks(&self, identifier: &str) -> Result<lavalink_rs::model::track::Track> {
        self.node.http.load_tracks(identifier).await.map_err(|err| {
            exn::Exn::new(AppError::internal(format!(
                "Lavalink loadtracks request failed: {err}"
            )))
        })
    }

    /// Opens the compressed media stream for a YouTube video using the
    /// official YouTube Source plugin. This is not Lavalink's `/v4/loadstream`
    /// route and does not return PCM; FFmpeg performs decoding/resampling.
    ///
    /// The request asks for an explicit format via `?itag=`, trying
    /// [`STREAM_ITAGS`] in order (audio-only first, muxed itag 18 last). Older
    /// plugin builds and videos without the requested format reject it with
    /// HTTP 400; the next candidate is then tried, and if every candidate is
    /// rejected the request is repeated without the query (the plugin's own
    /// best-format pick, usually muxed).
    /// Which branch was taken is logged, because a muxed fallback plays but
    /// decodes badly and is otherwise invisible.
    pub async fn load_youtube_stream(&self, video_id: &str) -> Result<reqwest::Response> {
        if video_id.is_empty() {
            return Err(exn::Exn::new(AppError::internal(
                "The YouTube track has an empty video identifier.",
            )));
        }

        let encoded_id = urlencoding::encode(video_id);
        for itag in STREAM_ITAGS {
            let url = format!("{}/youtube/stream/{encoded_id}?itag={itag}", self.base_url);
            let response = self.send_stream_request(&url).await?;
            if response.status().is_success() {
                log_stream_selection(&response, Some(itag));
                return Ok(response);
            }

            if response.status() != StatusCode::BAD_REQUEST {
                let status = response.status();
                let body = response.text().await.unwrap_or_default();
                return Err(exn::Exn::new(AppError::internal(format!(
                    "The Lavalink YouTube stream endpoint returned {status}: {}",
                    truncate(&body, 240)
                ))));
            }

            let body = response.text().await.unwrap_or_default();
            if !is_unknown_itag(&body) {
                return Err(exn::Exn::new(AppError::internal(format!(
                    "The Lavalink YouTube stream endpoint returned 400 Bad Request: {}",
                    truncate(&body, 240)
                ))));
            }

            // The plugin has no such format for this video (or predates the
            // `itag` parameter): try the next candidate, then the default
            // format selection.
            warn!(
                video_id = %video_id,
                itag,
                body = %truncate(&body, 240),
                "Lavalink rejected the requested audio-only itag"
            );
        }

        warn!(
            video_id = %video_id,
            "Every audio-only itag was rejected; falling back to the plugin's default format, which is likely a muxed video+audio stream"
        );
        let url = format!("{}/youtube/stream/{encoded_id}", self.base_url);
        let response = self.send_stream_request(&url).await?;
        if response.status().is_success() {
            log_stream_selection(&response, None);
            return Ok(response);
        }
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        Err(exn::Exn::new(AppError::internal(format!(
            "The Lavalink YouTube stream endpoint returned {status}: {}",
            truncate(&body, 240)
        ))))
    }

    /// Sends one stream request with the node's authorization password.
    async fn send_stream_request(&self, url: &str) -> Result<reqwest::Response> {
        self.stream
            .get(url)
            .header("Authorization", &self.password)
            .send()
            .await
            .map_err(|err| exn::Exn::new(AppError::Http(err)))
    }
}

/// Normalizes a user query into a Lavalink identifier: URLs pass through;
/// plain text becomes a YouTube search request.
#[must_use]
pub fn normalize_identifier(query: &str) -> String {
    let query = query.trim();
    if query.starts_with("http://") || query.starts_with("https://") {
        query.to_string()
    } else {
        format!("ytsearch:{query}")
    }
}

/// Logs which stream format the plugin actually served. A `Content-Type` that
/// is not `audio/*` means the body is probably a muxed video+audio container,
/// which FFmpeg can decode but which tends to fail mid-track; that case is
/// logged at WARN so it shows up in a default `RUST_LOG`.
fn log_stream_selection(response: &reqwest::Response, itag: Option<u32>) {
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok());
    let content_length = response.content_length();

    if is_muxed_content_type(content_type) {
        warn!(
            itag = ?itag,
            content_type = content_type.unwrap_or("<missing>"),
            content_length,
            "Lavalink served a non-audio-only stream; a muxed video+audio body will be decoded"
        );
    } else {
        info!(
            itag = ?itag,
            content_type = content_type.unwrap_or("<missing>"),
            content_length,
            "Selected the audio-only YouTube stream"
        );
    }
}

/// Whether a stream response `Content-Type` indicates a muxed video+audio
/// container instead of an audio-only stream. A missing header is treated as
/// muxed, since the plugin's default pick is a progressive video+audio format.
fn is_muxed_content_type(content_type: Option<&str>) -> bool {
    match content_type {
        Some(value) => !value.to_ascii_lowercase().starts_with("audio/"),
        None => true,
    }
}

/// Whether a YouTube Source plugin HTTP 400 body means the requested `itag`
/// could not be used, so the caller should fall back to the plugin's default
/// format selection. The plugin answers `"No formats found with the requested
/// itag."` when no client exposes that format; matching on `itag`
/// case-insensitively keeps the check robust to exact wording. A 400 that does
/// not mention `itag` (e.g. `"This video cannot be loaded"`) is a real failure
/// and must not silently fall back.
fn is_unknown_itag(body: &str) -> bool {
    body.to_ascii_lowercase().contains("itag")
}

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
    use super::{STREAM_ITAGS, is_muxed_content_type, is_unknown_itag, normalize_identifier};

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

    #[test]
    fn stream_itags_prefer_aac_then_opus_then_muxed() {
        assert_eq!(STREAM_ITAGS, [140, 251, 18]);
    }

    #[test]
    fn audio_content_types_are_not_muxed() {
        assert!(!is_muxed_content_type(Some("audio/mp4")));
        assert!(!is_muxed_content_type(Some("Audio/WebM; charset=utf-8")));
        assert!(is_muxed_content_type(Some("video/mp4")));
        assert!(is_muxed_content_type(Some("application/octet-stream")));
        assert!(is_muxed_content_type(None));
    }

    #[test]
    fn unknown_itag_errors_trigger_the_fallback() {
        assert!(is_unknown_itag("No formats found with the requested itag."));
        assert!(is_unknown_itag("unknown query parameter 'itag'"));
        assert!(!is_unknown_itag("This video cannot be loaded"));
        assert!(!is_unknown_itag(""));
    }
}
