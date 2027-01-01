//! Track lookup: YouTube search, videos and playlists through yt-dlp, and
//! Spotify links through [`crate::voice::spotify`].

use std::{path::PathBuf, time::Duration};

use reqwest::Url;
use serde::Deserialize;

use crate::voice::{
    queue::{DecodedTracks, MAX_TRACK_DURATION_MS, QueuedTrack, TrackSource},
    spotify::{self, SpotifyClient},
    ytdlp::dump_json,
};

/// Backstop for one yt-dlp lookup; callers apply their own, shorter bounds.
const PROCESS_TIMEOUT: Duration = Duration::from_secs(90);

/// Whether `query` is an `http(s)` URL rather than search text.
#[must_use]
pub fn is_url(query: &str) -> bool {
    let query = query.trim();
    query.starts_with("http://") || query.starts_with("https://")
}

/// Whether `query` is a link rather than search text: an `http(s)` URL or a
/// `spotify:{kind}:{id}` URI. Both are resolved in one lookup (no search), so
/// [`crate::voice::session::queries`] gives them the longer URL budget.
#[must_use]
pub fn is_link(query: &str) -> bool {
    is_url(query) || spotify::parse_link(query).is_some()
}

/// Whether `query` is a link to a **playlist** this bot can play: a YouTube
/// playlist (a `/playlist?list=…` link, or a `watch`/`youtu.be` link carrying
/// `list=`, but not the endless `RD…` mix, which plays as its one video) or a
/// Spotify playlist link or `spotify:playlist:<id>` URI.
///
/// `!playlist save` requires this so a typo or a single-track link cannot be
/// stored (and overwrite a playlist) under a name that would not play.
#[must_use]
pub fn is_playlist_url(query: &str) -> bool {
    if let Some(spotify::SpotifyLink::Playlist(_)) = spotify::parse_link(query) {
        return true;
    }
    let Some(ids) = youtube_ids(query) else {
        return false;
    };
    match (ids.video, ids.list) {
        (Some(_), Some(list)) if list.starts_with("RD") => false,
        (_, Some(_)) => true,
        _ => false,
    }
}

/// What to hand yt-dlp for one query.
#[derive(Debug, PartialEq, Eq)]
enum Target {
    Search(String),
    Video(String),
    Playlist(String),
}

impl Target {
    /// yt-dlp is only ever given a search or a URL rebuilt from a checked id,
    /// so a user cannot make it fetch an arbitrary address.
    fn argument(&self) -> String {
        match self {
            Self::Search(text) => format!("ytsearch1:{text}"),
            Self::Video(id) => format!("https://www.youtube.com/watch?v={id}"),
            Self::Playlist(id) => format!("https://www.youtube.com/playlist?list={id}"),
        }
    }
}

fn is_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// The ids an `http(s)` YouTube link carries.
#[derive(Debug, PartialEq, Eq)]
struct YouTubeIds {
    video: Option<String>,
    list: Option<String>,
}

/// Reads the video and playlist ids out of an `http(s)` YouTube link, tolerating
/// a surrounding `<...>`. `None` when the link is not a YouTube link this bot
/// understands (another host, another path, or no id at all).
fn youtube_ids(query: &str) -> Option<YouTubeIds> {
    let query = query.trim().trim_start_matches('<').trim_end_matches('>');
    if !is_url(query) {
        return None;
    }
    let url = Url::parse(query).ok()?;
    let param = |name: &str| {
        url.query_pairs()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.into_owned())
            .filter(|value| is_id(value))
    };
    let mut segments = url.path().split('/').filter(|s| !s.is_empty());
    let first = segments.next();
    let second = segments.next().filter(|s| is_id(s));
    let (video, list) = match url.host_str()? {
        "youtu.be" => (
            first.filter(|s| is_id(s)).map(str::to_string),
            param("list"),
        ),
        "youtube.com" | "www.youtube.com" | "m.youtube.com" | "music.youtube.com" => match first? {
            "watch" => (param("v"), param("list")),
            "playlist" => (None, param("list")),
            "shorts" | "live" | "embed" => (second.map(str::to_string), None),
            _ => return None,
        },
        _ => return None,
    };
    Some(YouTubeIds { video, list })
}

/// `None` for a URL that is not a YouTube video or playlist.
fn classify(query: &str) -> Option<Target> {
    let query = query.trim().trim_start_matches('<').trim_end_matches('>');
    if !is_url(query) {
        return Some(Target::Search(query.to_string()));
    }
    let ids = youtube_ids(query)?;
    match (ids.video, ids.list) {
        // A "mix" (`RD…`) is generated around one video and has no fixed end,
        // so only that video is queued.
        (Some(video), Some(list)) if list.starts_with("RD") => Some(Target::Video(video)),
        (_, Some(list)) => Some(Target::Playlist(list)),
        (Some(video), None) => Some(Target::Video(video)),
        (None, None) => None,
    }
}

/// One video as yt-dlp reports it, flat (playlist and search rows) or full.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct Video {
    pub id: Option<String>,
    pub title: Option<String>,
    /// Seconds.
    pub duration: Option<f64>,
    pub channel: Option<String>,
    pub uploader: Option<String>,
    pub live_status: Option<String>,
}

impl Video {
    #[must_use]
    pub fn is_live(&self) -> bool {
        matches!(self.live_status.as_deref(), Some("is_live" | "is_upcoming"))
    }

    /// `0` when yt-dlp does not know the length.
    #[must_use]
    pub fn duration_ms(&self) -> u64 {
        // A float-to-int `as` saturates and maps NaN to 0.
        self.duration.map_or(0, |seconds| (seconds * 1000.0) as u64)
    }

    /// Deleted and private playlist rows carry no playable video.
    fn is_gone(&self) -> bool {
        matches!(
            self.title.as_deref(),
            Some("[Deleted video]" | "[Private video]")
        )
    }
}

/// yt-dlp's `-J` output: a video, or a list whose rows are videos.
#[derive(Debug, Deserialize)]
struct Dump {
    #[serde(rename = "_type")]
    kind: Option<String>,
    entries: Option<Vec<Option<Video>>>,
    #[serde(flatten)]
    video: Video,
}

/// The tracks behind one `!play`, and the playlist's name if it was one.
pub struct Lookup {
    pub decoded: DecodedTracks,
    pub playlist: Option<String>,
}

fn decode(dump: Dump, search: bool) -> Result<Lookup, String> {
    let is_list = dump.kind.as_deref() == Some("playlist");
    let playlist = (is_list && !search)
        .then(|| dump.video.title.clone())
        .flatten();
    let videos = if is_list {
        dump.entries
            .unwrap_or_default()
            .into_iter()
            .flatten()
            .collect()
    } else {
        vec![dump.video]
    };
    let mut decoded = DecodedTracks::default();
    for video in videos {
        if video.is_gone() {
            continue;
        }
        if video.is_live() {
            decoded.skipped_live += 1;
            continue;
        }
        if video.duration_ms() > MAX_TRACK_DURATION_MS {
            decoded.skipped_too_long += 1;
            continue;
        }
        let duration_ms = video.duration_ms();
        let Some(video_id) = video.id.filter(|id| is_id(id)) else {
            continue;
        };
        decoded.entries.push(QueuedTrack {
            source: TrackSource::YouTube { video_id },
            title: video.title.unwrap_or_else(|| "Untitled".to_string()),
            author: video
                .channel
                .or(video.uploader)
                .unwrap_or_else(|| "unknown".to_string()),
            duration_ms,
            requester: None,
        });
    }
    if decoded.entries.is_empty() {
        return Err(if decoded.skipped_live > 0 {
            "Live streams cannot be played.".to_string()
        } else if decoded.skipped_too_long > 0 {
            "That is too long to play.".to_string()
        } else {
            "No results found.".to_string()
        });
    }
    Ok(Lookup { decoded, playlist })
}

/// Where tracks are looked up.
#[derive(Debug, Clone)]
pub struct Catalog {
    ytdlp: PathBuf,
    spotify: Option<SpotifyClient>,
}

impl Catalog {
    #[must_use]
    pub fn new(ytdlp: PathBuf, spotify: Option<SpotifyClient>) -> Self {
        Self { ytdlp, spotify }
    }

    async fn dump(&self, target: &Target) -> Result<Dump, String> {
        let stdout = dump_json(&self.ytdlp, &target.argument(), PROCESS_TIMEOUT).await?;
        serde_json::from_slice(&stdout).map_err(|_| "yt-dlp sent unreadable output".to_string())
    }

    /// The top search result for `text`, if there is one.
    pub async fn top_hit(&self, text: &str) -> Result<Option<Video>, String> {
        let dump = self.dump(&Target::Search(text.to_string())).await?;
        Ok(dump.entries.into_iter().flatten().flatten().next())
    }

    /// Resolves a search, a YouTube link or a Spotify link. The error is a
    /// message for chat.
    pub async fn load(&self, query: &str) -> Result<Lookup, String> {
        if let Some(link) = spotify::parse_link(query) {
            let Some(client) = &self.spotify else {
                return Err("Spotify links are not configured on this bot.".to_string());
            };
            let load = client.load(&link).await?;
            if load.tracks.is_empty() {
                return Err("No playable tracks in that Spotify link.".to_string());
            }
            return Ok(Lookup {
                decoded: DecodedTracks {
                    entries: load.tracks,
                    skipped_live: 0,
                    skipped_too_long: load.skipped_too_long,
                },
                playlist: None,
            });
        }
        let target = classify(query)
            .ok_or_else(|| "Only YouTube and Spotify links are supported.".to_string())?;
        let search = matches!(target, Target::Search(_));
        decode(self.dump(&target).await?, search)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_searches_and_youtube_links() {
        let video = Some(Target::Video("abc-_1".into()));
        for input in [
            "https://www.youtube.com/watch?v=abc-_1",
            "https://youtu.be/abc-_1?t=3",
            "https://youtube.com/shorts/abc-_1",
            "<https://music.youtube.com/watch?v=abc-_1>",
            "https://www.youtube.com/watch?v=abc-_1&list=RDabc",
        ] {
            assert_eq!(classify(input), video, "{input}");
        }
        for input in [
            "https://www.youtube.com/playlist?list=PL1",
            "https://www.youtube.com/watch?v=abc&list=PL1",
        ] {
            assert_eq!(
                classify(input),
                Some(Target::Playlist("PL1".into())),
                "{input}"
            );
        }
        assert_eq!(
            classify("daft punk"),
            Some(Target::Search("daft punk".into()))
        );
        for input in [
            "http://localhost:8080/admin",
            "https://youtube.com.evil.example/watch?v=abc",
            "https://www.youtube.com/@channel",
        ] {
            assert_eq!(classify(input), None, "{input}");
        }
    }

    #[test]
    fn only_playlist_links_count_as_playlist_urls() {
        for input in [
            "https://www.youtube.com/playlist?list=PL1",
            "https://music.youtube.com/playlist?list=PL1",
            "https://www.youtube.com/watch?v=abc&list=PL1",
            "https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M",
            "spotify:playlist:37i9dQZF1DXcBWIGoYBM5M",
            "<https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M>",
        ] {
            assert!(is_playlist_url(input), "{input}");
        }
        for input in [
            // A single video is not a playlist (an RD mix plays as its video).
            "https://www.youtube.com/watch?v=abc",
            "https://youtube.com/shorts/abc",
            "https://www.youtube.com/watch?v=abc&list=RDabc",
            "https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC",
            "spotify:track:4uLU6hMCjMI75M1A2tKUQC",
            "https://open.spotify.com/album/1DFixLWuPkv3KT3TnV35m3",
            "http://example.com/playlist?list=PL1",
            "not a url",
            "",
        ] {
            assert!(!is_playlist_url(input), "{input}");
        }
    }

    #[test]
    fn is_link_covers_spotify_uris_as_well_as_http_urls() {
        assert!(is_link("https://www.youtube.com/watch?v=abc"));
        assert!(is_link("spotify:playlist:37i9dQZF1DXcBWIGoYBM5M"));
        assert!(is_link("spotify:track:4uLU6hMCjMI75M1A2tKUQC"));
        assert!(!is_link("ytsearch:daft punk"));
        assert!(!is_link("daft punk"));
    }

    #[test]
    fn decodes_a_playlist_and_counts_what_it_drops() {
        let dump: Dump = serde_json::from_value(serde_json::json!({
            "_type": "playlist",
            "title": "Mine",
            "entries": [
                {"id": "a", "title": "One", "duration": 61.0, "channel": "C"},
                {"id": "b", "title": "[Private video]"},
                {"id": "c", "title": "Now", "live_status": "is_live"},
                null
            ]
        }))
        .expect("decodes");
        let lookup = decode(dump, false).expect("has a track");
        assert_eq!(lookup.playlist.as_deref(), Some("Mine"));
        assert_eq!(lookup.decoded.entries.len(), 1);
        assert_eq!(lookup.decoded.entries[0].duration_ms, 61_000);
        assert_eq!(lookup.decoded.skipped_live, 1);
    }

    #[test]
    fn an_empty_search_has_no_results() {
        let dump: Dump =
            serde_json::from_value(serde_json::json!({"_type": "playlist", "entries": []}))
                .expect("decodes");
        assert_eq!(
            decode(dump, true).err().as_deref(),
            Some("No results found.")
        );
    }
}
