//! A small Spotify Web API client: it turns a track, album or playlist link into
//! queue entries, for those links.
//!
//! Only metadata is read. Each entry is queued as an unmatched Spotify track and
//! mirrored to YouTube by [`crate::voice::resolve`] just before it plays.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use serde::Deserialize;
use serde::de::DeserializeOwned;
use tokio::sync::Mutex;

use crate::voice::queue::{MAX_TRACK_DURATION_MS, QueuedTrack, TrackSource};

const TOKEN_URL: &str = "https://accounts.spotify.com/api/token";
const API_BASE: &str = "https://api.spotify.com/v1";
/// Bound on each HTTP request.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Longest `Retry-After` worth waiting out on a 429.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(5);
/// Stop paging here; the queue holds no more than this anyway.
const MAX_ENTRIES: usize = 10_000;

/// What a Spotify link points at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpotifyLink {
    Track(String),
    Album(String),
    Playlist(String),
}

/// Parses `https://open.spotify.com/[intl-xx/]{track|album|playlist}/{id}` and
/// `spotify:{kind}:{id}`. Anything else is `None`, so it is handled by yt-dlp.
#[must_use]
pub fn parse_link(input: &str) -> Option<SpotifyLink> {
    let input = input.trim().trim_start_matches('<').trim_end_matches('>');
    let (kind, id) = if let Some(rest) = input.strip_prefix("spotify:") {
        rest.split_once(':')?
    } else {
        let rest = input
            .strip_prefix("https://open.spotify.com/")
            .or_else(|| input.strip_prefix("http://open.spotify.com/"))?;
        let path = rest.split(['?', '#']).next()?;
        let mut parts = path.split('/').filter(|part| !part.is_empty());
        let mut kind = parts.next()?;
        if kind.starts_with("intl-") {
            kind = parts.next()?;
        }
        (kind, parts.next()?)
    };
    // The id is spliced into an API path, so accept only Spotify's alphabet.
    if id.is_empty() || !id.chars().all(|c| c.is_ascii_alphanumeric()) {
        return None;
    }
    let id = id.to_string();
    match kind {
        "track" => Some(SpotifyLink::Track(id)),
        "album" => Some(SpotifyLink::Album(id)),
        "playlist" => Some(SpotifyLink::Playlist(id)),
        _ => None,
    }
}

#[derive(Debug, Deserialize)]
struct Artist {
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ExternalIds {
    isrc: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ApiTrack {
    /// `null` for local files.
    id: Option<String>,
    name: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(default)]
    artists: Vec<Artist>,
    #[serde(default)]
    duration_ms: u64,
    external_ids: Option<ExternalIds>,
}

/// One playlist row. Spotify renamed `track` to `item` in February 2026.
#[derive(Debug, Deserialize)]
struct PlaylistRow {
    item: Option<ApiTrack>,
    track: Option<ApiTrack>,
}

#[derive(Debug, Deserialize)]
struct Page<T> {
    items: Vec<T>,
    next: Option<String>,
}

/// The entries from one link.
#[derive(Debug, Default)]
pub struct SpotifyLoad {
    pub tracks: Vec<QueuedTrack>,
    pub skipped_too_long: usize,
}

impl SpotifyLoad {
    fn push(&mut self, track: ApiTrack) {
        // Podcast episodes and local files cannot be mirrored.
        if track.kind.as_deref().is_some_and(|kind| kind != "track") {
            return;
        }
        let (Some(id), Some(title)) = (track.id, track.name) else {
            return;
        };
        if track.duration_ms > MAX_TRACK_DURATION_MS {
            self.skipped_too_long += 1;
            return;
        }
        let author = track
            .artists
            .into_iter()
            .find_map(|artist| artist.name)
            .unwrap_or_else(|| "unknown".to_string());
        let isrc = track
            .external_ids
            .and_then(|ids| ids.isrc)
            .filter(|isrc| !isrc.trim().is_empty());
        self.tracks.push(QueuedTrack {
            source: TrackSource::Spotify { track_id: id, isrc },
            title,
            author,
            duration_ms: track.duration_ms,
            requester: None,
        });
    }
}

#[derive(Debug)]
struct Token {
    value: String,
    expires: Instant,
}

/// Client-credentials Spotify client; clones share one cached token.
#[derive(Debug, Clone)]
pub struct SpotifyClient {
    http: reqwest::Client,
    client_id: String,
    client_secret: String,
    token: Arc<Mutex<Option<Token>>>,
}

impl SpotifyClient {
    /// Built from `SPOTIFY_CLIENT_ID` and `SPOTIFY_CLIENT_SECRET`; `None` when
    /// either is unset, which disables Spotify links.
    #[must_use]
    pub fn from_env() -> Option<Self> {
        let var = |name| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
        let client_id = var("SPOTIFY_CLIENT_ID")?;
        let client_secret = var("SPOTIFY_CLIENT_SECRET")?;
        let http = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .ok()?;
        Some(Self {
            http,
            client_id,
            client_secret,
            token: Arc::default(),
        })
    }

    /// Reads every track behind `link`. The error is a message for chat.
    pub async fn load(&self, link: &SpotifyLink) -> Result<SpotifyLoad, String> {
        let mut load = SpotifyLoad::default();
        match link {
            SpotifyLink::Track(id) => {
                load.push(self.get(&format!("{API_BASE}/tracks/{id}")).await?);
            }
            SpotifyLink::Album(id) => {
                // Album rows carry no ISRC, so these match on title and artist.
                let mut url = format!("{API_BASE}/albums/{id}/tracks?limit=50");
                loop {
                    let page: Page<ApiTrack> = self.get(&url).await?;
                    page.items.into_iter().for_each(|track| load.push(track));
                    match next_url(page.next) {
                        Some(next) if load.tracks.len() < MAX_ENTRIES => url = next,
                        _ => break,
                    }
                }
            }
            SpotifyLink::Playlist(id) => {
                let mut url = format!("{API_BASE}/playlists/{id}/items?limit=100");
                loop {
                    let page: Page<Option<PlaylistRow>> = self.get(&url).await?;
                    for row in page.items.into_iter().flatten() {
                        if let Some(track) = row.item.or(row.track) {
                            load.push(track);
                        }
                    }
                    match next_url(page.next) {
                        Some(next) if load.tracks.len() < MAX_ENTRIES => url = next,
                        _ => break,
                    }
                }
            }
        }
        Ok(load)
    }

    /// A bearer token, fetched when there is none or it is about to expire.
    async fn token(&self) -> Result<String, String> {
        #[derive(Deserialize)]
        struct Response {
            access_token: String,
            expires_in: u64,
        }

        let mut cached = self.token.lock().await;
        if let Some(token) = cached.as_ref().filter(|t| Instant::now() < t.expires) {
            return Ok(token.value.clone());
        }
        let response = self
            .http
            .post(TOKEN_URL)
            .basic_auth(&self.client_id, Some(&self.client_secret))
            .header("content-type", "application/x-www-form-urlencoded")
            .body("grant_type=client_credentials")
            .send()
            .await
            .map_err(|err| format!("Could not reach Spotify: {}", err.without_url()))?;
        if !response.status().is_success() {
            return Err(format!(
                "Spotify rejected the bot's credentials (HTTP {}).",
                response.status().as_u16()
            ));
        }
        let body: Response = response
            .json()
            .await
            .map_err(|_| "Spotify sent an unreadable token response.".to_string())?;
        let lifetime = Duration::from_secs(body.expires_in.saturating_sub(60));
        *cached = Some(Token {
            value: body.access_token.clone(),
            expires: Instant::now() + lifetime,
        });
        Ok(body.access_token)
    }

    /// An authorized GET, retried once after an expired token or a short 429.
    async fn get<T: DeserializeOwned>(&self, url: &str) -> Result<T, String> {
        let mut retried = false;
        loop {
            let token = self.token().await?;
            let response = self
                .http
                .get(url)
                .bearer_auth(token)
                .send()
                .await
                .map_err(|err| format!("Could not reach Spotify: {}", err.without_url()))?;
            let status = response.status().as_u16();
            if status == 401 && !retried {
                *self.token.lock().await = None;
                retried = true;
                continue;
            }
            if status == 429 && !retried {
                let wait = response
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse().ok())
                    .map(Duration::from_secs);
                if let Some(wait) = wait.filter(|wait| *wait <= MAX_RETRY_AFTER) {
                    tokio::time::sleep(wait).await;
                    retried = true;
                    continue;
                }
            }
            return match status {
                200 => response
                    .json()
                    .await
                    .map_err(|_| "Spotify sent an unreadable response.".to_string()),
                401 | 403 => Err("Spotify refused access. Is the playlist public?".to_string()),
                404 => Err("Spotify has no such item. Is the playlist public?".to_string()),
                429 => Err("Spotify is rate limiting the bot; try again later.".to_string()),
                other => Err(format!("Spotify returned HTTP {other}.")),
            };
        }
    }
}

/// The next page, only if it stays on the API host: the bearer token is sent
/// to whatever this returns.
fn next_url(next: Option<String>) -> Option<String> {
    next.filter(|url| url.starts_with("https://api.spotify.com/"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_link_forms() {
        let playlist = Some(SpotifyLink::Playlist("abc123".to_string()));
        for input in [
            "https://open.spotify.com/playlist/abc123",
            "https://open.spotify.com/playlist/abc123?si=xyz",
            "<https://open.spotify.com/intl-de/playlist/abc123>",
            "spotify:playlist:abc123",
        ] {
            assert_eq!(parse_link(input), playlist, "{input}");
        }
        for input in [
            "never gonna give you up",
            "https://youtube.com/watch?v=abc",
            "https://open.spotify.com/artist/abc123",
            "spotify:track:../me",
            "https://open.spotify.com.evil.example/track/abc",
        ] {
            assert_eq!(parse_link(input), None, "{input}");
        }
    }

    #[test]
    fn playlist_rows_accept_item_or_track_and_skip_the_unplayable() {
        let page: Page<Option<PlaylistRow>> = serde_json::from_value(serde_json::json!({
            "items": [
                {"item": {"id": "a", "name": "New", "type": "track",
                          "artists": [{"name": "X"}], "duration_ms": 1000,
                          "external_ids": {"isrc": "US1"}}},
                {"track": {"id": "b", "name": "Old", "type": "track", "duration_ms": 1000}},
                {"item": {"id": "c", "name": "Podcast", "type": "episode"}},
                {"item": {"id": null, "name": "Local file", "type": "track"}},
                {"item": null},
                null
            ],
            "next": null
        }))
        .expect("decodes");
        let mut load = SpotifyLoad::default();
        for row in page.items.into_iter().flatten() {
            if let Some(track) = row.item.or(row.track) {
                load.push(track);
            }
        }
        let titles: Vec<&str> = load.tracks.iter().map(|t| t.title.as_str()).collect();
        assert_eq!(titles, ["New", "Old"]);
        assert_eq!(load.tracks[1].author, "unknown");
    }

    #[test]
    fn next_page_must_stay_on_the_api_host() {
        assert!(next_url(Some("https://api.spotify.com/v1/x".into())).is_some());
        assert!(next_url(Some("https://evil.example/x".into())).is_none());
    }
}
