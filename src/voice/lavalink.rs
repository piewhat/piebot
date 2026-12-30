//! Typed Lavalink v4 track resolution.
//!
//! `lavalink-rs` owns the Lavalink node connection and typed REST models.
//! Lavalink (with `lavasrc`) resolves search queries and Spotify links into
//! YouTube tracks. Compressed media does not come from Lavalink: the
//! YouTube video id is resolved with yt-dlp instead (see [`crate::voice::ytdlp`]).

use lavalink_rs::{
    client::LavalinkClient as LavalinkRsClient,
    model::{UserId as LavalinkUserId, client::NodeDistributionStrategy, events::Events},
    node::NodeBuilder,
};
use reqwest::Url;

use crate::error::{AppError, Result};

/// Piebot's Lavalink integration. The SDK client is retained for the
/// lifetime of its node/WebSocket task; the exposed node HTTP client performs
/// typed `loadtracks` requests.
#[derive(Clone)]
pub struct LavalinkClient {
    _sdk: LavalinkRsClient,
    node: std::sync::Arc<lavalink_rs::node::Node>,
}

impl LavalinkClient {
    /// Connects the SDK to one Lavalink v4 node. `bot_user_id` is supplied as
    /// the Lavalink node's user ID for the WebSocket handshake; Piebot does
    /// not create Lavalink players.
    pub async fn new(base_url: String, password: String, bot_user_id: u64) -> Result<Self> {
        // Not `format!("{err}")`: the parse error stays a source frame, and
        // `base_url` is deliberately not echoed — a typo'd URL can embed
        // credentials (`https://user:pw@host`), which must not reach the logs
        // (see `BaseUrlError`).
        let parsed = Url::parse(&base_url).map_err(|err| {
            exn::Exn::new(err).raise(AppError::config("LAVALINK_URL is not a valid URL"))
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

        Ok(Self { _sdk: sdk, node })
    }

    /// Resolves a search query or media URL using the typed Lavalink v4 API.
    pub async fn load_tracks(&self, identifier: &str) -> Result<lavalink_rs::model::track::Track> {
        self.node.http.load_tracks(identifier).await.map_err(|err| {
            // Keep the `LavalinkError` as a child frame instead of flattening
            // it into the message; the top frame stays `Internal` so callers
            // that classify `AppError` variants (see `voice/session.rs`) keep
            // working.
            exn::Exn::new(err).raise(AppError::internal("Lavalink loadtracks request failed"))
        })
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
