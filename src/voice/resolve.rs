//! Resolution of Lavalink tracks that need mirroring to YouTube.
//!
//! `lavasrc`'s Spotify source reports its tracks with the `spotify` source
//! name: its mirror step (searching the configured providers, by default
//! `ytsearch:"%ISRC%"` then `ytsearch:%QUERY%`) only runs in Lavaplayer's
//! `AudioTrack.process()`, which Piebot never invokes because it does not use
//! Lavalink's player. So a Spotify single or playlist comes back from
//! `loadtracks` as Spotify tracks, and Piebot performs the mirror itself:
//! each [`SpotifyCandidate`] is searched on YouTube with lavasrc's own provider
//! recipe and the top result's video id is attached to the queued track.
//!
//! The lookups are I/O, so they live here (not in the pure decoder in
//! [`crate::voice::queue`]) and run bounded-parallel: a 100-track playlist is
//! resolved with at most [`RESOLVE_CONCURRENCY`] searches in flight, under one
//! overall [`RESOLVE_TIMEOUT`] budget. When the budget runs out, the tracks
//! that did resolve are kept and the rest are reported as unresolved rather
//! than failing the whole `!play`.

use std::{collections::HashMap, time::Duration};

use futures_util::{StreamExt, stream};
use lavalink_rs::model::track::{Track, TrackLoadData};
use tracing::{debug, warn};

use crate::voice::{
    lavalink::LavalinkClient,
    queue::{SpotifyCandidate, is_supported_source},
};

/// How many YouTube searches run at once while resolving one load result.
/// Bounded so a 100-track playlist does not open 100 requests at the node.
pub const RESOLVE_CONCURRENCY: usize = 8;

/// How long one `ytsearch:` lookup may take. Matches the `!play` lookup
/// timeout: a single stuck query falls through to the next provider query
/// instead of holding the whole resolution.
const SEARCH_TIMEOUT: Duration = Duration::from_secs(10);

/// The overall budget for resolving every candidate of one load result. A
/// 100-track playlist at ~100 ms per search and [`RESOLVE_CONCURRENCY`] in
/// flight needs ~1-3 s, so this is a generous safety net. It is chosen so the
/// worst-case `!play` still answers before the play reply wait
/// (`PLAY_REPLY_TIMEOUT`, 60 s): a pending join (10 s) + the initial Lavalink
/// lookup (10 s) + this budget (30 s) = 50 s < 60 s. When it expires, what
/// resolved so far is queued and the rest counts as unresolved.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(30);

/// The most `spotify id -> youtube id` pairs kept in the memo before it is
/// dropped wholesale. The memo is a pure latency optimization (replaying a
/// saved Spotify playlist skips the searches), so a crude reset is fine.
pub const MAX_MEMO_ENTRIES: usize = 4096;

/// The search queries for one Spotify track, in the order lavasrc's default
/// provider recipe tries them: first the quoted ISRC (dashes stripped, as
/// lavasrc does), then `title author` unless the author is `unknown`.
///
/// A track with no ISRC and no title has nothing searchable and yields no
/// query (the caller reports it as unresolved).
#[must_use]
pub fn search_queries(isrc: Option<&str>, title: &str, author: &str) -> Vec<String> {
    let mut queries = Vec::new();
    if let Some(isrc) = isrc.map(strip_isrc).filter(|isrc| !isrc.is_empty()) {
        queries.push(format!("ytsearch:\"{isrc}\""));
    }
    let title = title.trim();
    if !title.is_empty() {
        let author = author.trim();
        let query = if author.is_empty() || author.eq_ignore_ascii_case("unknown") {
            title.to_string()
        } else {
            format!("{title} {author}")
        };
        queries.push(format!("ytsearch:{query}"));
    }
    queries
}

/// Strips the dashes from an ISRC (`US-RC1-76-07839` -> `USRC17607839`),
/// matching lavasrc's mirror, which searches the undashed form.
fn strip_isrc(isrc: &str) -> String {
    isrc.chars().filter(|c| *c != '-').collect()
}

/// Picks the YouTube video id from one `loadtracks` result, as lavasrc's
/// mirror does: the top track of the result, accepted only when it is a
/// YouTube track and not a live stream (this playback path downloads a finite
/// media file). A search, a single track, and a playlist's first track are
/// all accepted; anything else is no match.
#[must_use]
pub fn pick_youtube_id(result: &Track) -> Option<String> {
    let track = match result.data.as_ref()? {
        TrackLoadData::Track(track) => track,
        TrackLoadData::Search(tracks) => tracks.first()?,
        TrackLoadData::Playlist(playlist) => playlist.tracks.first()?,
        TrackLoadData::Error(_) => return None,
    };
    if !is_supported_source(&track.info.source_name) || track.info.is_stream {
        return None;
    }
    if track.info.identifier.is_empty() {
        None
    } else {
        Some(track.info.identifier.clone())
    }
}

/// An in-memory `spotify id -> YouTube video id` memo shared by every guild
/// actor, so replaying a saved Spotify playlist (or re-running the same
/// `!play`) does not search again.
#[derive(Debug, Clone, Default)]
pub struct ResolveCache {
    entries: std::sync::Arc<dashmap::DashMap<String, String>>,
}

impl ResolveCache {
    /// An empty memo.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The memoized YouTube video id for `spotify_id`, if any.
    #[must_use]
    pub fn get(&self, spotify_id: &str) -> Option<String> {
        self.entries
            .get(spotify_id)
            .map(|entry| entry.value().clone())
    }

    /// Memoizes `spotify_id -> youtube_id`, dropping the memo wholesale once
    /// it reaches [`MAX_MEMO_ENTRIES`] so it stays bounded.
    pub fn insert(&self, spotify_id: String, youtube_id: String) {
        if self.entries.len() >= MAX_MEMO_ENTRIES {
            self.entries.clear();
        }
        self.entries.insert(spotify_id, youtube_id);
    }

    /// The number of memoized pairs (for tests).
    #[cfg(test)]
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Resolves each distinct Spotify track to a YouTube video id, bounded-parallel
/// and under one overall [`RESOLVE_TIMEOUT`] budget.
///
/// The result maps the Spotify track id to its YouTube video id; tracks that
/// did not resolve (no search hit, or the budget expired) are absent from the
/// map, and the caller reports them as unresolved. Returning a map rather than
/// tracks lets the caller rebuild the load result in its original order and
/// deduplicates repeated tracks (a playlist listing the same song twice only
/// searches once).
pub async fn resolve_spotify_ids(
    lavalink: &LavalinkClient,
    candidates: &[SpotifyCandidate],
    cache: &ResolveCache,
) -> HashMap<String, String> {
    // Distinct ids only, in first-seen order; memo hits never search.
    let mut unique: Vec<&SpotifyCandidate> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut resolved: HashMap<String, String> = HashMap::new();
    for candidate in candidates {
        if !seen.insert(candidate.identifier.as_str()) {
            continue;
        }
        if let Some(youtube_id) = cache.get(&candidate.identifier) {
            resolved.insert(candidate.identifier.clone(), youtube_id);
            continue;
        }
        unique.push(candidate);
    }
    if unique.is_empty() {
        return resolved;
    }

    let deadline = tokio::time::Instant::now() + RESOLVE_TIMEOUT;
    let mut stream = stream::iter(unique.into_iter().cloned())
        .map(|candidate| async move {
            let youtube_id = resolve_one(lavalink, &candidate, cache).await;
            (candidate.identifier, youtube_id)
        })
        .buffer_unordered(RESOLVE_CONCURRENCY);

    loop {
        match tokio::time::timeout_at(deadline, stream.next()).await {
            Ok(Some((spotify_id, Some(youtube_id)))) => {
                resolved.insert(spotify_id, youtube_id);
            }
            Ok(Some((spotify_id, None))) => {
                debug!(%spotify_id, "A Spotify track did not resolve to a YouTube track.");
            }
            Ok(None) => break,
            Err(_) => {
                warn!("Spotify resolution ran out of its budget; queueing what resolved.");
                break;
            }
        }
    }
    resolved
}

/// Resolves one candidate: the memo first, then each search query in order.
/// Returns `None` when no query produced an acceptable YouTube track.
async fn resolve_one(
    lavalink: &LavalinkClient,
    candidate: &SpotifyCandidate,
    cache: &ResolveCache,
) -> Option<String> {
    for query in search_queries(
        candidate.isrc.as_deref(),
        &candidate.title,
        &candidate.author,
    ) {
        let result = match tokio::time::timeout(SEARCH_TIMEOUT, lavalink.load_tracks(&query)).await
        {
            Ok(Ok(result)) => result,
            Ok(Err(err)) => {
                warn!(
                    spotify_id = %candidate.identifier,
                    %query,
                    "YouTube search for a Spotify track failed: {err}"
                );
                continue;
            }
            Err(_) => {
                warn!(
                    spotify_id = %candidate.identifier,
                    %query,
                    "YouTube search for a Spotify track timed out"
                );
                continue;
            }
        };
        if let Some(youtube_id) = pick_youtube_id(&result) {
            cache.insert(candidate.identifier.clone(), youtube_id.clone());
            return Some(youtube_id);
        }
        debug!(
            spotify_id = %candidate.identifier,
            %query,
            "No usable YouTube match for a Spotify search query."
        );
    }
    debug!(
        spotify_id = %candidate.identifier,
        title = %candidate.title,
        "Could not resolve a Spotify track to YouTube."
    );
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result(value: serde_json::Value) -> Track {
        serde_json::from_value(value).expect("valid Lavalink track response")
    }

    fn track_json(
        source: &str,
        identifier: &str,
        title: &str,
        is_stream: bool,
    ) -> serde_json::Value {
        serde_json::json!({
            "encoded": format!("encoded-{identifier}"),
            "info": {
                "identifier": identifier,
                "isSeekable": true,
                "author": "Artist",
                "length": 200_000,
                "isStream": is_stream,
                "position": 0,
                "title": title,
                "uri": format!("https://example.invalid/{identifier}"),
                "artworkUrl": null,
                "isrc": null,
                "sourceName": source
            },
            "pluginInfo": {},
            "userData": null
        })
    }

    fn search_result(tracks: Vec<serde_json::Value>) -> serde_json::Value {
        serde_json::json!({ "loadType": "search", "data": tracks })
    }

    #[test]
    fn queries_prefer_the_undashed_isrc_then_title_and_author() {
        assert_eq!(
            search_queries(Some("US-RC1-76-07839"), "Song", "Artist"),
            vec![
                "ytsearch:\"USRC17607839\"".to_string(),
                "ytsearch:Song Artist".to_string(),
            ]
        );
    }

    #[test]
    fn queries_skip_the_isrc_when_absent_and_the_author_when_unknown() {
        assert_eq!(
            search_queries(None, "Song", "Artist"),
            vec!["ytsearch:Song Artist".to_string()]
        );
        assert_eq!(
            search_queries(Some("USRC17607839"), "Song", "unknown"),
            vec![
                "ytsearch:\"USRC17607839\"".to_string(),
                "ytsearch:Song".to_string(),
            ]
        );
        assert_eq!(
            search_queries(Some(""), "Song", "Unknown"),
            vec!["ytsearch:Song".to_string()]
        );
    }

    #[test]
    fn queries_of_an_unsearchable_track_are_empty() {
        assert!(search_queries(None, "", "unknown").is_empty());
        assert!(search_queries(Some("-"), "  ", "").is_empty());
        assert!(search_queries(None, "", "Artist").is_empty());
    }

    #[test]
    fn queries_trim_title_and_author() {
        assert_eq!(
            search_queries(None, "  Song  ", "  Artist "),
            vec!["ytsearch:Song Artist".to_string()]
        );
    }

    #[test]
    fn pick_takes_the_top_youtube_search_hit() {
        let track = result(search_result(vec![
            track_json("youtube", "vid1", "One", false),
            track_json("youtube", "vid2", "Two", false),
        ]));
        assert_eq!(pick_youtube_id(&track), Some("vid1".to_string()));
    }

    #[test]
    fn pick_rejects_live_unknown_source_empty_and_errors() {
        let live = result(search_result(vec![track_json(
            "youtube", "live1", "LIVE", true,
        )]));
        assert_eq!(pick_youtube_id(&live), None);
        let other = result(search_result(vec![track_json(
            "soundcloud",
            "sc1",
            "Song",
            false,
        )]));
        assert_eq!(pick_youtube_id(&other), None);
        let no_hits = result(search_result(vec![]));
        assert_eq!(pick_youtube_id(&no_hits), None);
        let error = result(serde_json::json!({
            "loadType": "error",
            "data": { "message": "boom", "severity": "fault", "cause": "test" }
        }));
        assert_eq!(pick_youtube_id(&error), None);
        let empty = result(serde_json::json!({ "loadType": "empty", "data": null }));
        assert_eq!(pick_youtube_id(&empty), None);
    }

    #[test]
    fn pick_accepts_a_single_track_result() {
        let track = result(serde_json::json!({
            "loadType": "track",
            "data": track_json("youtube", "vid1", "One", false)
        }));
        assert_eq!(pick_youtube_id(&track), Some("vid1".to_string()));
    }

    #[test]
    fn pick_uses_the_first_track_of_a_playlist_result() {
        let track = result(serde_json::json!({
            "loadType": "playlist",
            "data": {
                "info": { "name": "Mix", "selectedTrack": 0 },
                "tracks": [track_json("youtube", "vid1", "One", false)],
                "pluginInfo": {}
            }
        }));
        assert_eq!(pick_youtube_id(&track), Some("vid1".to_string()));
    }

    #[test]
    fn cache_round_trips_and_is_bounded() {
        let cache = ResolveCache::new();
        assert_eq!(cache.get("sp123"), None);
        cache.insert("sp123".to_string(), "vid1".to_string());
        assert_eq!(cache.get("sp123"), Some("vid1".to_string()));
        assert_eq!(cache.len(), 1);

        for i in 0..MAX_MEMO_ENTRIES {
            cache.insert(format!("id{i}"), format!("vid{i}"));
        }
        // The wholesale reset keeps the memo bounded.
        assert!(cache.len() <= MAX_MEMO_ENTRIES);
    }
}
